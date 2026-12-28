using System.Diagnostics;
using Wallaby.Abstractions;
using Wallaby.Internal.State;
using Wallaby.TestInfrastructure;

namespace Wallaby.Tests.Integration;

/// <summary>
/// Manual backfill requests win over a running backfill's progress writes (so a mid-run request is never
/// clobbered) and wake the leader's scheduler via LISTEN/NOTIFY.
/// </summary>
[NotInParallel]
[ClassDataSource<PostgresFixture>(Shared = SharedType.PerTestSession)]
public class PostgresBackfillStoreTests(PostgresFixture pg)
{
    private static string UniqueTable(string hint) => $"public.{hint}_{Guid.NewGuid():N}";

    private static BackfillState State(string table, BackfillStatus status, string? cursorJson = null, long rows = 0)
        => new(table, status, "v1", rows, DateTimeOffset.UtcNow) { CursorJson = cursorJson };

    private static async Task StartAsync(PostgresBackfillStore store, BackfillState state)
        => (await store.TryStartAsync(
            state, await store.GetAsync(state.TableQualifiedName, CancellationToken.None), CancellationToken.None))
            .ShouldBeTrue();

    [Test]
    public async Task A_start_loses_to_a_change_made_since_the_row_was_read()
    {
        await EnsureSchemaAsync();
        var store = new PostgresBackfillStore(pg.DataSource);
        var table = UniqueTable("orders");
        Task<bool> TryStartAsync(BackfillState? expected) => store.TryStartAsync(
            State(table, BackfillStatus.InProgress), expected, CancellationToken.None);

        await store.RequestAsync(table, purge: false, CancellationToken.None);
        (await TryStartAsync(expected: null)).ShouldBeFalse();

        var read = await store.GetAsync(table, CancellationToken.None);
        await store.RequestAsync(table, purge: true, CancellationToken.None);
        (await TryStartAsync(read)).ShouldBeFalse();
        (await store.GetAsync(table, CancellationToken.None))!.Purge.ShouldBeTrue();

        read = await store.GetAsync(table, CancellationToken.None);
        await store.CancelRequestAsync(table, CancellationToken.None);
        (await TryStartAsync(read)).ShouldBeFalse();
        (await store.GetAsync(table, CancellationToken.None))!.Status.ShouldBe(BackfillStatus.Cancelled);

        (await TryStartAsync(await store.GetAsync(table, CancellationToken.None))).ShouldBeTrue();
    }

    [Test]
    public async Task Target_versions_round_trip()
    {
        await EnsureSchemaAsync();
        var store = new PostgresBackfillStore(pg.DataSource);
        var table = UniqueTable("orders");
        var versions = new Dictionary<string, string?> { ["search/a"] = "v1", ["search/b"] = null };

        await StartAsync(store, State(table, BackfillStatus.InProgress) with { TargetVersions = versions });
        (await store.GetAsync(table, CancellationToken.None))!.TargetVersions.ShouldBe(versions, ignoreOrder: true);

        await store.SetTargetsAsync(
            table, ["search/a"], new Dictionary<string, string?> { ["search/a"] = "v2" }, CancellationToken.None);
        var state = await store.GetAsync(table, CancellationToken.None);
        state!.TargetVersions!["search/a"].ShouldBe("v2");
        state.CompletedTargets.ShouldBe(["search/a"]);
    }

    [Test]
    public async Task Progress_saves_do_not_overwrite_a_concurrent_request()
    {
        await EnsureSchemaAsync();
        var store = new PostgresBackfillStore(pg.DataSource);
        var table = UniqueTable("orders");

        await StartAsync(store, State(table, BackfillStatus.InProgress));
        await store.RequestAsync(table, purge: false, CancellationToken.None);

        // The running backfill keeps writing progress (including its final Completed) — all no-ops now.
        await store.SaveProgressAsync(
            table, BackfillStatus.InProgress, """{"v":1}""", 42, CancellationToken.None);
        await store.SaveProgressAsync(table, BackfillStatus.Completed, null, 99, CancellationToken.None);

        var state = await store.GetAsync(table, CancellationToken.None);
        state.ShouldNotBeNull();
        state.Status.ShouldBe(BackfillStatus.Requested);
        state.CursorJson.ShouldBeNull();
        state.RowsCopied.ShouldBe(0);
    }

    [Test]
    public async Task Progress_saves_apply_while_the_run_is_unchallenged()
    {
        await EnsureSchemaAsync();
        var store = new PostgresBackfillStore(pg.DataSource);
        var table = UniqueTable("orders");

        await StartAsync(store, State(table, BackfillStatus.InProgress));
        await store.SaveProgressAsync(
            table, BackfillStatus.InProgress, """{"v":1}""", 42, CancellationToken.None);

        var state = await store.GetAsync(table, CancellationToken.None);
        state.ShouldNotBeNull();
        state.Status.ShouldBe(BackfillStatus.InProgress);
        state.CursorJson.ShouldNotBeNull();
        state.RowsCopied.ShouldBe(42);
        // Progress owns only progress: the version stamped by the fresh-run save is untouched.
        state.TransformVersion.ShouldBe("v1");

        await store.SaveProgressAsync(table, BackfillStatus.Completed, null, 99, CancellationToken.None);
        var completed = await store.GetAsync(table, CancellationToken.None);
        completed!.Status.ShouldBe(BackfillStatus.Completed);
        completed.TransformVersion.ShouldBe("v1");
    }

    [Test]
    public async Task A_request_preserves_the_stamped_transform_version()
    {
        await EnsureSchemaAsync();
        var store = new PostgresBackfillStore(pg.DataSource);
        var table = UniqueTable("orders");

        await StartAsync(store, State(table, BackfillStatus.Completed));

        await store.RequestAsync(table, purge: false, CancellationToken.None);

        var state = await store.GetAsync(table, CancellationToken.None);
        state.ShouldNotBeNull();
        state.Status.ShouldBe(BackfillStatus.Requested);
        state.TransformVersion.ShouldBe("v1");
        state.CursorJson.ShouldBeNull();
        state.RowsCopied.ShouldBe(0);
    }

    [Test]
    public async Task Requesting_a_backfill_wakes_a_subscriber()
    {
        await EnsureSchemaAsync();
        var store = new PostgresBackfillStore(pg.DataSource);

        await using var subscription = store.Subscribe();
        // Prime the subscription so it is LISTENing before the request — otherwise the NOTIFY is missed.
        await subscription.WaitAsync(TimeSpan.FromMilliseconds(100), CancellationToken.None);

        await store.RequestAsync(UniqueTable("orders"), purge: false, CancellationToken.None);

        var stopwatch = Stopwatch.StartNew();
        await subscription.WaitAsync(TimeSpan.FromSeconds(30), CancellationToken.None);
        stopwatch.Stop();

        // Woken by the NOTIFY, not the 30s fallback poll.
        stopwatch.Elapsed.ShouldBeLessThan(TimeSpan.FromSeconds(5));
    }

    [Test]
    public async Task Purge_mark_is_sticky_until_a_fresh_run_clears_it()
    {
        await EnsureSchemaAsync();
        var store = new PostgresBackfillStore(pg.DataSource);
        var table = UniqueTable("orders");

        await store.RequestAsync(table, purge: true, CancellationToken.None);
        (await store.GetAsync(table, CancellationToken.None))!.Purge.ShouldBeTrue();

        // A racing plain request must not clear the pending purge.
        await store.RequestAsync(table, purge: false, CancellationToken.None);
        (await store.GetAsync(table, CancellationToken.None))!.Purge.ShouldBeTrue();

        // The scheduler's fresh-run transition clears it (Purge defaults false).
        await StartAsync(store, State(table, BackfillStatus.InProgress));
        (await store.GetAsync(table, CancellationToken.None))!.Purge.ShouldBeFalse();
    }

    [Test]
    public async Task A_failure_backs_off_with_attempts_and_a_recorded_error()
    {
        await EnsureSchemaAsync();
        var store = new PostgresBackfillStore(pg.DataSource);
        var table = UniqueTable("orders");

        await StartAsync(store, State(table, BackfillStatus.InProgress));

        var first = await store.FailAsync(table, "IOException: boom", CancellationToken.None);
        var second = await store.FailAsync(table, "IOException: boom again", CancellationToken.None);

        first.ShouldBeGreaterThan(DateTimeOffset.UtcNow);
        second.ShouldBeGreaterThan(first); // the delay grows per attempt

        var state = await store.GetAsync(table, CancellationToken.None);
        state.ShouldNotBeNull();
        state.Attempts.ShouldBe(2);
        state.LastError.ShouldBe("IOException: boom again");
        state.NextAttemptAt.ShouldBe(second);

        // Progress owns only progress: the failure ledger is untouched by a running save.
        await store.SaveProgressAsync(table, BackfillStatus.InProgress, null, 5, CancellationToken.None);
        (await store.GetAsync(table, CancellationToken.None))!.Attempts.ShouldBe(2);

        await store.ClearFailureAsync(table, CancellationToken.None);
        var cleared = await store.GetAsync(table, CancellationToken.None);
        cleared!.Attempts.ShouldBe(0);
        cleared.LastError.ShouldBeNull();
    }

    [Test]
    public async Task A_fresh_run_save_resets_the_failure_ledger()
    {
        await EnsureSchemaAsync();
        var store = new PostgresBackfillStore(pg.DataSource);
        var table = UniqueTable("orders");

        await StartAsync(store, State(table, BackfillStatus.InProgress));
        await store.FailAsync(table, "IOException: boom", CancellationToken.None);

        await StartAsync(store, State(table, BackfillStatus.InProgress));

        var state = await store.GetAsync(table, CancellationToken.None);
        state.ShouldNotBeNull();
        state.Attempts.ShouldBe(0);
        state.LastError.ShouldBeNull();
        state.NextAttemptAt.ShouldNotBeNull();
        state.NextAttemptAt.Value.ShouldBeLessThanOrEqualTo(DateTimeOffset.UtcNow.AddSeconds(5));
    }

    [Test]
    public async Task List_requested_excludes_a_backed_off_row()
    {
        await EnsureSchemaAsync();
        var store = new PostgresBackfillStore(pg.DataSource);
        var table = UniqueTable("orders");

        await store.RequestAsync(table, purge: false, CancellationToken.None);
        (await store.ListRequestedAsync(CancellationToken.None)).ShouldContain(table);

        await store.FailAsync(table, "IOException: boom", CancellationToken.None);
        (await store.ListRequestedAsync(CancellationToken.None)).ShouldNotContain(table);

        // Withdraw the request so the row stops counting as pending work.
        await store.CancelRequestAsync(table, CancellationToken.None);
    }

    [Test]
    public async Task Max_attempts_tracks_pending_rows_only()
    {
        await EnsureSchemaAsync();
        var store = new PostgresBackfillStore(pg.DataSource);
        var table = UniqueTable("orders");

        await store.RequestAsync(table, purge: false, CancellationToken.None);
        // 5 attempts outranks anything another test in this class leaves behind.
        for (var i = 0; i < 5; i++)
        {
            await store.FailAsync(table, "IOException: boom", CancellationToken.None);
        }

        (await store.MaxAttemptsAsync(CancellationToken.None)).ShouldBe(5);

        // A cancelled row keeps its history but no longer represents pending work.
        (await store.CancelRequestAsync(table, CancellationToken.None)).ShouldBeTrue();
        (await store.GetAsync(table, CancellationToken.None))!.Attempts.ShouldBe(5);
        (await store.MaxAttemptsAsync(CancellationToken.None)).ShouldBeLessThan(5);
    }

    [Test]
    public async Task List_requested_returns_requested_rows_only()
    {
        await EnsureSchemaAsync();
        var store = new PostgresBackfillStore(pg.DataSource);
        var requested = UniqueTable("a");
        var inProgress = UniqueTable("b");

        await store.RequestAsync(requested, purge: false, CancellationToken.None);
        await StartAsync(store, State(inProgress, BackfillStatus.InProgress));

        // The shared database may hold requests from other tests, so assert membership, not equality.
        var listed = await store.ListRequestedAsync(CancellationToken.None);

        listed.ShouldContain(requested);
        listed.ShouldNotContain(inProgress);
    }

    [Test]
    public async Task Cancel_withdraws_a_queued_request_and_clears_its_purge_mark()
    {
        await EnsureSchemaAsync();
        var store = new PostgresBackfillStore(pg.DataSource);
        var table = UniqueTable("orders");

        await store.RequestAsync(table, purge: true, CancellationToken.None);

        (await store.CancelRequestAsync(table, CancellationToken.None)).ShouldBeTrue();

        var state = await store.GetAsync(table, CancellationToken.None);
        state.ShouldNotBeNull();
        state.Status.ShouldBe(BackfillStatus.Cancelled);
        state.Purge.ShouldBeFalse();
    }

    [Test]
    public async Task Cancel_does_not_touch_a_running_or_absent_table()
    {
        await EnsureSchemaAsync();
        var store = new PostgresBackfillStore(pg.DataSource);
        var running = UniqueTable("orders");

        await StartAsync(store, State(running, BackfillStatus.InProgress));

        (await store.CancelRequestAsync(running, CancellationToken.None)).ShouldBeFalse();
        (await store.GetAsync(running, CancellationToken.None))!.Status.ShouldBe(BackfillStatus.InProgress);

        (await store.CancelRequestAsync(UniqueTable("absent"), CancellationToken.None)).ShouldBeFalse();
    }

    [Test]
    public async Task A_new_request_overrides_a_cancelled_row()
    {
        await EnsureSchemaAsync();
        var store = new PostgresBackfillStore(pg.DataSource);
        var table = UniqueTable("orders");

        await store.RequestAsync(table, purge: false, CancellationToken.None);
        await store.CancelRequestAsync(table, CancellationToken.None);
        await store.RequestAsync(table, purge: false, CancellationToken.None);

        (await store.GetAsync(table, CancellationToken.None))!.Status.ShouldBe(BackfillStatus.Requested);
    }

    [Test]
    public async Task A_fresh_run_records_its_estimate_and_start_and_progress_keeps_them()
    {
        await EnsureSchemaAsync();
        var store = new PostgresBackfillStore(pg.DataSource);
        var table = UniqueTable("estimated");
        var before = DateTimeOffset.UtcNow.AddSeconds(-1);

        await StartAsync(store, State(table, BackfillStatus.InProgress) with { EstimatedRows = 1_000 });
        await store.SaveProgressAsync(table, BackfillStatus.InProgress, """{"v":1}""", 250, CancellationToken.None);

        var state = (await store.GetAsync(table, CancellationToken.None)).ShouldNotBeNull();
        state.EstimatedRows.ShouldBe(1_000);
        state.StartedAt.ShouldNotBeNull().ShouldBeGreaterThan(before);
        state.RowsCopied.ShouldBe(250);
        (await store.ListAsync(CancellationToken.None)).Single(s => s.TableQualifiedName == table).EstimatedRows.ShouldBe(1_000);

        // A later fresh run replaces both.
        await Task.Delay(20);
        await StartAsync(store, State(table, BackfillStatus.InProgress) with { EstimatedRows = null });
        var restarted = (await store.GetAsync(table, CancellationToken.None)).ShouldNotBeNull();
        restarted.EstimatedRows.ShouldBeNull();
        restarted.StartedAt.ShouldNotBeNull().ShouldBeGreaterThan(state.StartedAt.Value);
    }

    private async Task EnsureSchemaAsync()
    {
        await using var conn = await pg.DataSource.OpenConnectionAsync();
        await new StateSchemaBootstrapper().EnsureAsync(conn, CancellationToken.None);
    }
}
