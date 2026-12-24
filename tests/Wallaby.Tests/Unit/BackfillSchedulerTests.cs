using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Logging.Testing;
using Npgsql;
using Wallaby.Abstractions;
using Wallaby.Diagnostics;
using Wallaby.Internal.Backfill;
using Wallaby.Internal.State;
using Wallaby.Model;

namespace Wallaby.Tests.Unit;

public class BackfillSchedulerTests
{
    private static readonly BackfillSchedulerOptions Defaults = new();

    private static BackfillState State(BackfillStatus status, string? version, bool purge = false) =>
        new("public.products", status, version, RowsCopied: 0, DateTimeOffset.UtcNow, purge);

    private static BackfillDecision Decide(
        BackfillState? state, string? declaredVersion, BackfillSchedulerOptions? options = null,
        bool purgeOnVersionChange = false)
        => BackfillScheduler.Decide(state, declaredVersion, purgeOnVersionChange, options ?? Defaults);

    [Test]
    public void New_table_is_fresh_when_auto_enabled()
    {
        Decide(state: null, declaredVersion: "v1").ShouldBe(new BackfillDecision(BackfillAction.Fresh, Purge: false));
    }

    [Test]
    public void New_table_is_skipped_when_auto_disabled()
    {
        var options = new BackfillSchedulerOptions { AutoBackfillNewTables = false };
        Decide(state: null, declaredVersion: "v1", options).Action.ShouldBe(BackfillAction.Skip);
    }

    [Test]
    public void Requested_is_fresh()
    {
        Decide(State(BackfillStatus.Requested, "v1"), "v1")
            .ShouldBe(new BackfillDecision(BackfillAction.Fresh, Purge: false));
    }

    [Test]
    public void Requested_with_purge_mark_is_fresh_with_purge()
    {
        Decide(State(BackfillStatus.Requested, "v1", purge: true), "v1")
            .ShouldBe(new BackfillDecision(BackfillAction.Fresh, Purge: true));
    }

    [Test]
    public void In_progress_resumes()
    {
        Decide(State(BackfillStatus.InProgress, "v1"), "v1")
            .ShouldBe(new BackfillDecision(BackfillAction.Resume, Purge: false));
    }

    [Test]
    public void In_progress_never_purges_even_when_marked()
    {
        // Re-purging a resumed run would delete the chunks it already delivered.
        Decide(State(BackfillStatus.InProgress, "v1", purge: true), "v1")
            .ShouldBe(new BackfillDecision(BackfillAction.Resume, Purge: false));
    }

    [Test]
    public void In_progress_at_another_version_starts_over()
    {
        Decide(State(BackfillStatus.InProgress, "v1"), "v2")
            .ShouldBe(new BackfillDecision(BackfillAction.Fresh, Purge: false));
        Decide(State(BackfillStatus.InProgress, "v1"), "v2", purgeOnVersionChange: true)
            .ShouldBe(new BackfillDecision(BackfillAction.Fresh, Purge: true));
        Decide(State(BackfillStatus.InProgress, "v1"), "v2", new BackfillSchedulerOptions { AutoBackfillOnVersionChange = false })
            .ShouldBe(new BackfillDecision(BackfillAction.Resume, Purge: false));
    }

    [Test]
    public void Versions_are_compared_per_destination_when_recorded()
    {
        static BackfillAction ActionFor(Dictionary<string, string?>? recorded, Dictionary<string, string?> current)
            => BackfillScheduler.Decide(
                State(BackfillStatus.Completed, "v1+v2") with { TargetVersions = recorded }, "v1+v2",
                purgeOnVersionChange: false, new BackfillSchedulerOptions(), currentTargets: null, current).Action;

        var current = new Dictionary<string, string?> { ["a"] = "v2", ["b"] = "v2", ["c"] = "v1" };

        ActionFor(new() { ["a"] = "v1", ["b"] = "v2", ["c"] = "v1" }, current).ShouldBe(BackfillAction.Fresh);
        ActionFor(new() { ["a"] = null, ["b"] = "v2", ["c"] = "v1" }, current).ShouldBe(BackfillAction.Fresh);
        ActionFor(new(current), current).ShouldBe(BackfillAction.Skip);

        // Mappings added or removed are not version changes.
        ActionFor(new() { ["b"] = "v2", ["removed"] = "v9" }, current).ShouldBe(BackfillAction.Skip);

        // Nothing recorded: the composite, equal here, decides.
        ActionFor(null, current).ShouldBe(BackfillAction.Skip);
    }

    [Test]
    public void Completed_same_version_is_skipped()
    {
        Decide(State(BackfillStatus.Completed, "v1"), "v1").Action.ShouldBe(BackfillAction.Skip);
    }

    [Test]
    public void Completed_changed_version_is_fresh()
    {
        Decide(State(BackfillStatus.Completed, "v1"), "v2")
            .ShouldBe(new BackfillDecision(BackfillAction.Fresh, Purge: false));
    }

    [Test]
    public void Completed_changed_version_purges_when_mapping_opted_in()
    {
        Decide(State(BackfillStatus.Completed, "v1"), "v2", purgeOnVersionChange: true)
            .ShouldBe(new BackfillDecision(BackfillAction.Fresh, Purge: true));
    }

    [Test]
    public void Completed_changed_version_is_skipped_when_auto_version_disabled()
    {
        var options = new BackfillSchedulerOptions { AutoBackfillOnVersionChange = false };
        Decide(State(BackfillStatus.Completed, "v1"), "v2", options, purgeOnVersionChange: true)
            .Action.ShouldBe(BackfillAction.Skip);
    }

    [Test]
    public void Cancelled_is_skipped()
    {
        Decide(State(BackfillStatus.Cancelled, "v1"), "v1").Action.ShouldBe(BackfillAction.Skip);
    }

    [Test]
    public void Cancelled_is_skipped_even_on_a_version_change()
    {
        Decide(State(BackfillStatus.Cancelled, "v1", purge: true), "v2", purgeOnVersionChange: true)
            .ShouldBe(new BackfillDecision(BackfillAction.Skip, Purge: false));
    }

    // ---- per-table failure isolation ----

    // The two tables SchedulerFor maps; ListAsync answers for exactly these.
    private static readonly string[] MappedTables = ["public.products", "public.orders", "public.customers"];

    private sealed class StubEstimator(Func<CapturedTable, long?> estimate) : IBackfillRowEstimator
    {
        public Task<long?> EstimateAsync(CapturedTable table, CancellationToken ct) => Task.FromResult(estimate(table));
    }

    [Test]
    public async Task A_fresh_run_saves_the_row_estimate()
    {
        var store = new RecordingStore(_ => null);
        var scheduler = SchedulerFor(store, out var dataSource, new StubEstimator(t => t.TableName == "products" ? 42 : null));
        await using var _ = dataSource;

        await scheduler.RunDueBackfillsAsync(CancellationToken.None);

        store.SavedStates.Single(s => s.TableQualifiedName == "public.products").EstimatedRows.ShouldBe(42);
        store.SavedStates.Single(s => s.TableQualifiedName == "public.orders").EstimatedRows.ShouldBeNull();
    }

    private sealed class RecordingStore(Func<string, BackfillState?> stateFor) : IBackfillStateStore
    {
        /// <summary>Requests, purges (appended by <see cref="PurgingSink"/>), fresh-run saves and target writes, in order.</summary>
        public List<string> Events { get; } = [];
        public Dictionary<string, string[]> Recorded { get; } = [];
        public List<string> Saved { get; } = [];
        public List<BackfillState> SavedStates { get; } = [];
        public List<string> Failed { get; } = [];
        public DateTimeOffset NextAttempt { get; } = DateTimeOffset.UtcNow.AddSeconds(5);

        /// <summary>Runs before each table starts, standing in for a request or cancellation made mid-pass.</summary>
        public Action<string, Dictionary<string, BackfillState?>>? BeforeStart { get; init; }

        private readonly Dictionary<string, BackfillState?> _rows = [];

        private BackfillState? RowOf(string t)
        {
            if (!_rows.TryGetValue(t, out var row))
            {
                _rows[t] = row = stateFor(t);
            }
            return row;
        }

        public Task<BackfillState?> GetAsync(string t, CancellationToken ct) => Task.FromResult(RowOf(t));
        public Task<bool> TryStartAsync(BackfillState state, BackfillState? expected, CancellationToken ct)
        {
            BeforeStart?.Invoke(state.TableQualifiedName, _rows);
            var row = RowOf(state.TableQualifiedName);
            if (row?.Status != expected?.Status || row?.UpdatedAt != expected?.UpdatedAt)
            {
                return Task.FromResult(false);
            }
            _rows[state.TableQualifiedName] = state;
            Saved.Add(state.TableQualifiedName);
            SavedStates.Add(state);
            Events.Add($"save {state.TableQualifiedName}");
            return Task.FromResult(true);
        }
        public Task<DateTimeOffset> FailAsync(string t, string error, CancellationToken ct)
        {
            Failed.Add(t);
            return Task.FromResult(NextAttempt);
        }

        public Task SaveProgressAsync(string t, BackfillStatus s, string? c, long r, CancellationToken ct)
            => Task.CompletedTask;
        public Task RequestAsync(string t, bool purge, CancellationToken ct)
        {
            Events.Add($"request {t} purge={purge}");
            _rows[t] = new BackfillState(
                t, BackfillStatus.Requested, "v1", RowsCopied: 0, DateTimeOffset.UtcNow, purge || RowOf(t)?.Purge == true);
            return Task.CompletedTask;
        }
        public Task<bool> CancelRequestAsync(string t, CancellationToken ct) => Task.FromResult(false);
        public Task ClearFailureAsync(string t, CancellationToken ct) => Task.CompletedTask;
        public Task<int> MaxAttemptsAsync(CancellationToken ct) => Task.FromResult(0);
        public Task<IReadOnlyList<string>> ListRequestedAsync(CancellationToken ct)
            => Task.FromResult<IReadOnlyList<string>>([]);
        public Task<IReadOnlyList<BackfillState>> ListAsync(CancellationToken ct)
            => Task.FromResult<IReadOnlyList<BackfillState>>(
                MappedTables.Select(RowOf).OfType<BackfillState>()
                    .Select(s => s with { CompletedTargets = Recorded.GetValueOrDefault(s.TableQualifiedName) })
                    .ToList());
        public Dictionary<string, IReadOnlyDictionary<string, string?>?> RecordedVersions { get; } = [];
        public Task SetTargetsAsync(
            string t, IReadOnlyCollection<string> targets, IReadOnlyDictionary<string, string?>? versions, CancellationToken ct)
        {
            RecordedVersions[t] = versions;
            Events.Add($"targets {t} [{string.Join(",", targets)}]");
            return Task.CompletedTask;
        }
        public INotifySubscription Subscribe() => new WaitSignal([], () => { });
    }

    private static CapturedTable Table(string name) => new()
    {
        EntityClrType = typeof(object),
        Schema = "public",
        TableName = name,
        Columns = [],
        PrimaryKey = [],
    };

    private static BackfillTable Mapped(string name, params SinkPurgeTarget[] targets)
        => new(Table(name), "v1", PurgeOnVersionChange: false, targets);

    private static SinkPurgeTarget Target(string sink, string? destination) => new(sink, destination, Scoped: false);

    private static BackfillScheduler SchedulerFor(
        RecordingStore store, out NpgsqlDataSource dataSource, IBackfillRowEstimator? estimator = null,
        IReadOnlyList<BackfillTable>? tables = null, IReadOnlyDictionary<string, ISink>? sinks = null,
        BackfillSchedulerOptions? options = null)
    {
        // Port 1 refuses connections, so any coordinator run fails fast.
        dataSource = NpgsqlDataSource.Create("Host=localhost;Port=1;Username=u;Password=p;Database=d;Timeout=1");
        var coordinator = new WatermarkBackfillCoordinator(dataSource, store, NullLogger.Instance);
        return new BackfillScheduler(
            tables ?? [Mapped("products"), Mapped("orders")],
            store, coordinator,
            new SinkPurgeRunner(sinks ?? new Dictionary<string, ISink>(), WallabyInstrumentation.NoOp, NullLogger.Instance),
            options ?? new BackfillSchedulerOptions(), NullLogger.Instance, new WallabyStatus(),
            estimator ?? new StubEstimator(_ => null));
    }

    /// <summary>A sink that records each purge into the store's event log, so ordering against requests is observable.</summary>
    private sealed class PurgingSink(string name, List<string> events, string? failOn = null) : ISink, ISinkPurger
    {
        public string Name => name;
        public Task<DeliveryResult> DeliverAsync(SinkBatch batch, CancellationToken ct) => Task.FromResult(DeliveryResult.Success);
        public Task PurgeAsync(SinkPurgeRequest request, CancellationToken ct)
        {
            if (request.Destination == failOn)
            {
                throw new InvalidOperationException("purge failed");
            }
            events.Add($"purge {name}/{request.Destination}");
            return Task.CompletedTask;
        }
    }

    private sealed class PlainSink(string name) : ISink
    {
        public string Name => name;
        public Task<DeliveryResult> DeliverAsync(SinkBatch batch, CancellationToken ct) => Task.FromResult(DeliveryResult.Success);
    }

    private static BackfillState Row(string table, BackfillStatus status, bool purge = false)
        => new(table, status, "v1", RowsCopied: 0, DateTimeOffset.UtcNow, purge);

    // ---- destinations ----

    private static readonly string[] Search = ["search/products"];

    [Test]
    public void A_completed_table_with_an_unrecorded_destination_is_fresh_without_a_purge()
    {
        BackfillScheduler.Decide(
                State(BackfillStatus.Completed, "v1") with { CompletedTargets = Search }, "v1",
                purgeOnVersionChange: true, Defaults, ["search/products", "search/all"])
            .ShouldBe(new BackfillDecision(BackfillAction.Fresh, Purge: false));
    }

    [Test]
    public void A_completed_table_with_no_recorded_destinations_is_skipped()
    {
        BackfillScheduler.Decide(State(BackfillStatus.Completed, "v1"), "v1", false, Defaults, Search)
            .Action.ShouldBe(BackfillAction.Skip);
    }

    [Test]
    public void An_unrecorded_destination_is_skipped_when_auto_backfill_is_off()
    {
        var options = new BackfillSchedulerOptions { AutoBackfillOnVersionChange = false };
        BackfillScheduler.Decide(
                State(BackfillStatus.Completed, "v1") with { CompletedTargets = Search }, "v1", false, options, ["search/all"])
            .Action.ShouldBe(BackfillAction.Skip);
    }

    [Test]
    public void A_run_resumed_with_a_destination_it_did_not_start_with_restarts()
    {
        var state = State(BackfillStatus.InProgress, "v1") with { RunTargets = Search };

        BackfillScheduler.Decide(state, "v1", false, Defaults, ["search/products", "search/all"])
            .ShouldBe(new BackfillDecision(BackfillAction.Fresh, Purge: false));
        BackfillScheduler.Decide(state, "v1", false, Defaults, Search).Action.ShouldBe(BackfillAction.Resume);
    }

    [Test]
    public void A_run_started_before_destinations_were_stamped_restarts()
    {
        BackfillScheduler.Decide(State(BackfillStatus.InProgress, "v1"), "v1", false, Defaults, ["search/all"])
            .ShouldBe(new BackfillDecision(BackfillAction.Fresh, Purge: false));
        BackfillScheduler.Decide(State(BackfillStatus.InProgress, "v1"), "v1", false, Defaults)
            .Action.ShouldBe(BackfillAction.Resume);
    }

    [Test]
    public void Target_keys_stay_distinct_when_names_contain_the_separator_or_the_scoped_marker()
    {
        new SinkPurgeTarget("search", "eu/products", Scoped: false).Key
            .ShouldNotBe(new SinkPurgeTarget("search/eu", "products", Scoped: false).Key);
        new SinkPurgeTarget("search", "@scoped", Scoped: false).Key
            .ShouldNotBe(new SinkPurgeTarget("search", null, Scoped: true).Key);
        new SinkPurgeTarget("search", "products", Scoped: false).Key.ShouldBe("search/products");
    }

    [Test]
    public async Task A_completed_table_with_nothing_recorded_adopts_its_destinations_without_a_backfill()
    {
        var store = new RecordingStore(t => Row(t, BackfillStatus.Completed));
        var scheduler = SchedulerFor(
            store, out var dataSource, tables: [Mapped("products", Target("search", "products"))]);
        await using var _ = dataSource;

        await scheduler.RunDueBackfillsAsync(CancellationToken.None);

        store.Events.ShouldBe(["targets public.products [search/products]"]);
    }

    [Test]
    public async Task A_destination_no_mapping_delivers_to_is_forgotten()
    {
        var store = new RecordingStore(t => Row(t, BackfillStatus.Completed));
        store.Recorded["public.products"] = ["search/products", "search/old"];
        var scheduler = SchedulerFor(
            store, out var dataSource, tables: [Mapped("products", Target("search", "products"))]);
        await using var _ = dataSource;

        await scheduler.RunDueBackfillsAsync(CancellationToken.None);

        store.Events.ShouldBe(["targets public.products [search/products]"]);
    }

    [Test]
    public async Task A_pending_destination_is_not_recorded_as_done_when_auto_backfill_is_off()
    {
        var store = new RecordingStore(t => Row(t, BackfillStatus.Completed));
        store.Recorded["public.products"] = ["search/products"];
        var scheduler = SchedulerFor(
            store, out var dataSource,
            tables: [Mapped("products", Target("search", "products"), Target("search", "all"))],
            options: new BackfillSchedulerOptions { AutoBackfillOnVersionChange = false });
        await using var _ = dataSource;

        await scheduler.RunDueBackfillsAsync(CancellationToken.None);

        store.Events.ShouldBeEmpty();
    }

    [Test]
    public async Task A_new_destination_starts_a_fresh_run_stamped_with_the_current_destinations()
    {
        var store = new RecordingStore(t => Row(t, BackfillStatus.Completed));
        store.Recorded["public.products"] = ["search/products"];
        var scheduler = SchedulerFor(
            store, out var dataSource,
            tables: [Mapped("products", Target("search", "products"), Target("search", "all"))]);
        await using var _ = dataSource;

        await scheduler.RunDueBackfillsAsync(CancellationToken.None);

        // The run itself fails (no database), so nothing is recorded as delivered.
        store.Events.ShouldBe(["save public.products"]);
        store.SavedStates.Single().RunTargets.ShouldBe(["search/products", "search/all"]);
    }

    [Test]
    public async Task A_completed_table_without_recorded_versions_adopts_them_without_a_backfill()
    {
        var store = new RecordingStore(t => Row(t, BackfillStatus.Completed));
        store.Recorded["public.products"] = ["search/products"];
        var versions = new Dictionary<string, string?> { ["search/products"] = "v1" };
        var scheduler = SchedulerFor(
            store, out var dataSource,
            tables: [Mapped("products", Target("search", "products")) with { TargetVersions = versions }]);
        await using var _ = dataSource;

        await scheduler.RunDueBackfillsAsync(CancellationToken.None);

        store.Events.ShouldBe(["targets public.products [search/products]"]);
        store.RecordedVersions["public.products"].ShouldBe(versions);
    }

    // ---- changes made while a pass runs ----

    [Test]
    public async Task A_table_cancelled_while_the_pass_runs_does_not_start()
    {
        var store = new RecordingStore(t => Row(t, BackfillStatus.Requested))
        {
            BeforeStart = (t, rows) =>
            {
                if (t == "public.products")
                {
                    rows["public.orders"] = Row("public.orders", BackfillStatus.Cancelled) with { UpdatedAt = DateTimeOffset.MaxValue };
                }
            },
        };
        var scheduler = SchedulerFor(store, out var dataSource);
        await using var _ = dataSource;

        await scheduler.RunDueBackfillsAsync(CancellationToken.None);

        store.Saved.ShouldBe(["public.products"]);
        store.Failed.ShouldBe(["public.products"]);
    }

    [Test]
    public async Task A_purge_requested_while_the_pass_runs_is_left_for_the_next_pass()
    {
        var store = new RecordingStore(t => t == "public.products" ? Row(t, BackfillStatus.Requested) : Row(t, BackfillStatus.InProgress))
        {
            BeforeStart = (t, rows) =>
            {
                if (t == "public.products")
                {
                    rows["public.orders"] = Row("public.orders", BackfillStatus.Requested, purge: true) with { UpdatedAt = DateTimeOffset.MaxValue };
                }
            },
        };
        var scheduler = SchedulerFor(store, out var dataSource);
        await using var _ = dataSource;

        var next = await scheduler.RunDueBackfillsAsync(CancellationToken.None);

        store.Failed.ShouldBe(["public.products"]);
        (await store.GetAsync("public.orders", CancellationToken.None))!.Purge.ShouldBeTrue();
        next!.Value.ShouldBeLessThanOrEqualTo(DateTimeOffset.UtcNow);
    }

    // ---- purge cascade ----

    [Test]
    public async Task A_purge_first_requests_every_other_table_on_the_destination_then_purges_once()
    {
        var store = new RecordingStore(t => t == "public.products"
            ? Row(t, BackfillStatus.Requested, purge: true)
            : Row(t, BackfillStatus.Completed));
        store.Recorded["public.orders"] = ["search/all"];
        store.Recorded["public.customers"] = ["search/customers"];
        var scheduler = SchedulerFor(
            store, out var dataSource,
            tables:
            [
                Mapped("orders", Target("search", "all")),
                Mapped("products", Target("search", "all")),
                Mapped("customers", Target("search", "customers")),
            ],
            sinks: new Dictionary<string, ISink> { ["search"] = new PurgingSink("search", store.Events) });
        await using var _ = dataSource;

        await scheduler.RunDueBackfillsAsync(CancellationToken.None);

        // The table on another destination is untouched; the sibling is queued before the purge.
        store.Events.ShouldBe(
        [
            "request public.orders purge=False",
            "purge search/all",
            "save public.orders",
            "save public.products",
        ]);
    }

    [Test]
    public async Task Two_purging_tables_on_one_destination_purge_it_once()
    {
        var store = new RecordingStore(t => Row(t, BackfillStatus.Requested, purge: true));
        var scheduler = SchedulerFor(
            store, out var dataSource,
            tables: [Mapped("products", Target("search", "all")), Mapped("orders", Target("search", "all"))],
            sinks: new Dictionary<string, ISink> { ["search"] = new PurgingSink("search", store.Events) });
        await using var _ = dataSource;

        await scheduler.RunDueBackfillsAsync(CancellationToken.None);

        store.Events.ShouldBe(["purge search/all", "save public.products", "save public.orders"]);
    }

    [Test]
    public async Task A_cancelled_table_on_a_purged_destination_is_requested_again()
    {
        var store = new RecordingStore(t => t == "public.products"
            ? Row(t, BackfillStatus.Requested, purge: true)
            : Row(t, BackfillStatus.Cancelled));
        var scheduler = SchedulerFor(
            store, out var dataSource,
            tables: [Mapped("products", Target("search", "all")), Mapped("orders", Target("search", "all"))],
            sinks: new Dictionary<string, ISink> { ["search"] = new PurgingSink("search", store.Events) });
        await using var _ = dataSource;

        await scheduler.RunDueBackfillsAsync(CancellationToken.None);

        store.Events.ShouldBe(
            ["request public.orders purge=False", "purge search/all", "save public.products", "save public.orders"]);
    }

    [Test]
    public async Task A_table_already_starting_fresh_is_not_requested_again()
    {
        var store = new RecordingStore(t => t == "public.products" ? Row(t, BackfillStatus.Requested, purge: true) : null);
        var scheduler = SchedulerFor(
            store, out var dataSource,
            tables: [Mapped("products", Target("search", "all")), Mapped("orders", Target("search", "all"))],
            sinks: new Dictionary<string, ISink> { ["search"] = new PurgingSink("search", store.Events) });
        await using var _ = dataSource;

        await scheduler.RunDueBackfillsAsync(CancellationToken.None);

        store.Events.ShouldBe(["purge search/all", "save public.products", "save public.orders"]);
    }

    [Test]
    public async Task A_sink_that_cannot_purge_cascades_nothing()
    {
        var store = new RecordingStore(t => t == "public.products"
            ? Row(t, BackfillStatus.Requested, purge: true)
            : Row(t, BackfillStatus.Completed));
        store.Recorded["public.orders"] = ["log/all"];
        var scheduler = SchedulerFor(
            store, out var dataSource,
            tables: [Mapped("products", Target("log", "all")), Mapped("orders", Target("log", "all"))],
            sinks: new Dictionary<string, ISink> { ["log"] = new PlainSink("log") });
        await using var _ = dataSource;

        await scheduler.RunDueBackfillsAsync(CancellationToken.None);

        store.Events.ShouldBe(["save public.products"]);
    }

    [Test]
    public async Task A_failed_purge_backs_its_table_off_while_the_requested_sibling_still_runs()
    {
        var store = new RecordingStore(t => t == "public.products"
            ? Row(t, BackfillStatus.Requested, purge: true)
            : Row(t, BackfillStatus.Completed));
        store.Recorded["public.orders"] = ["search/all"];
        var scheduler = SchedulerFor(
            store, out var dataSource,
            tables: [Mapped("products", Target("search", "all")), Mapped("orders", Target("search", "all"))],
            sinks: new Dictionary<string, ISink> { ["search"] = new PurgingSink("search", store.Events, failOn: "all") });
        await using var _ = dataSource;

        await scheduler.RunDueBackfillsAsync(CancellationToken.None);

        // The purging table keeps its Requested row and purge mark for the retry.
        store.Events.ShouldBe(["request public.orders purge=False", "save public.orders"]);
        store.Failed.ShouldBe(["public.products", "public.orders"]);
    }

    [Test]
    public async Task A_failing_table_backs_off_alone_and_the_pass_continues()
    {
        var store = new RecordingStore(_ => null); // both tables are new => Fresh, and both runs fail
        var scheduler = SchedulerFor(store, out var dataSource);
        await using var _ = dataSource;

        var nextRetryAt = await scheduler.RunDueBackfillsAsync(CancellationToken.None);

        // The first table's failure did not abort the pass: both ran, both recorded their own backoff.
        store.Saved.ShouldBe(["public.products", "public.orders"]);
        store.Failed.ShouldBe(["public.products", "public.orders"]);
        nextRetryAt.ShouldBe(store.NextAttempt);
    }

    [Test]
    public async Task A_table_in_backoff_on_a_purged_destination_runs_this_pass()
    {
        var store = new RecordingStore(t => t == "public.products"
            ? Row(t, BackfillStatus.Requested, purge: true)
            : new BackfillState(
                t, BackfillStatus.Requested, "v1", RowsCopied: 0, DateTimeOffset.UtcNow,
                Purge: false, Attempts: 1, NextAttemptAt: DateTimeOffset.UtcNow.AddMinutes(5), LastError: "boom"));
        var scheduler = SchedulerFor(
            store, out var dataSource,
            tables: [Mapped("products", Target("search", "all")), Mapped("orders", Target("search", "all"))],
            sinks: new Dictionary<string, ISink> { ["search"] = new PurgingSink("search", store.Events) });
        await using var _ = dataSource;

        await scheduler.RunDueBackfillsAsync(CancellationToken.None);

        store.Events.ShouldBe(
            ["request public.orders purge=False", "purge search/all", "save public.products", "save public.orders"]);
    }

    [Test]
    public async Task A_table_in_backoff_is_left_until_due()
    {
        var notBefore = DateTimeOffset.UtcNow.AddMinutes(5);
        var store = new RecordingStore(t => new BackfillState(
            t, BackfillStatus.Requested, "v1", RowsCopied: 0, DateTimeOffset.UtcNow,
            Purge: false, Attempts: 1, NextAttemptAt: notBefore, LastError: "boom"));
        var scheduler = SchedulerFor(store, out var dataSource);
        await using var _ = dataSource;

        var nextRetryAt = await scheduler.RunDueBackfillsAsync(CancellationToken.None);

        // Requested but backed off: nothing runs until the backoff expires.
        store.Saved.ShouldBeEmpty();
        store.Failed.ShouldBeEmpty();
        nextRetryAt.ShouldBe(notBefore);
    }

    // ---- request loop ----

    // Every pass sees Completed at the declared version (Skip), so the coordinator is never invoked and
    // the loop's behavior is observable purely through the store's event log.
    private sealed class LoopStore(Queue<string[]> requestedPerCheck, Action onWait) : IBackfillStateStore
    {
        public List<string> Events { get; } = [];

        public Task<BackfillState?> GetAsync(string t, CancellationToken ct)
            => Task.FromResult<BackfillState?>(Completed(t));

        private static BackfillState Completed(string t)
            => new(t, BackfillStatus.Completed, "v1", 0, DateTimeOffset.UtcNow);

        public Task<IReadOnlyList<string>> ListRequestedAsync(CancellationToken ct)
        {
            Events.Add("check");
            return Task.FromResult<IReadOnlyList<string>>(
                requestedPerCheck.Count > 0 ? requestedPerCheck.Dequeue() : []);
        }

        public Task<bool> CancelRequestAsync(string t, CancellationToken ct) => Task.FromResult(false);

        public Task SetTargetsAsync(
            string t, IReadOnlyCollection<string> targets, IReadOnlyDictionary<string, string?>? versions, CancellationToken ct)
            => Task.CompletedTask;
        public INotifySubscription Subscribe() => new WaitSignal(Events, onWait);

        public Task<bool> TryStartAsync(BackfillState state, BackfillState? expected, CancellationToken ct)
            => Task.FromResult(true);
        public Task SaveProgressAsync(string t, BackfillStatus s, string? c, long r, CancellationToken ct)
            => Task.CompletedTask;
        public Task RequestAsync(string t, bool purge, CancellationToken ct) => Task.CompletedTask;
        public Task<DateTimeOffset> FailAsync(string t, string error, CancellationToken ct)
            => Task.FromResult(DateTimeOffset.UtcNow.AddSeconds(5));
        public Task ClearFailureAsync(string t, CancellationToken ct) => Task.CompletedTask;
        public Task<int> MaxAttemptsAsync(CancellationToken ct) => Task.FromResult(0);
        public Task<IReadOnlyList<BackfillState>> ListAsync(CancellationToken ct)
        {
            Events.Add("pass");
            return Task.FromResult<IReadOnlyList<BackfillState>>([Completed("public.products")]);
        }
    }

    private sealed class WaitSignal(List<string> events, Action onWait) : INotifySubscription
    {
        public Task WaitAsync(TimeSpan fallbackTimeout, CancellationToken ct)
        {
            events.Add("wait");
            onWait();
            return Task.CompletedTask;
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private static async Task<List<string>> RunLoopAsync(
        Queue<string[]> requestedPerCheck, ILogger? logger = null, int stopAfterWaits = 1)
    {
        using var stop = new CancellationTokenSource();
        var waits = 0;
        var store = new LoopStore(requestedPerCheck, onWait: () =>
        {
            if (++waits >= stopAfterWaits)
            {
                stop.Cancel();
            }
        });
        var table = new CapturedTable
        {
            EntityClrType = typeof(object),
            Schema = "public",
            TableName = "products",
            Columns = [],
            PrimaryKey = [],
        };

        // Never opened: every pass skips, so the coordinator's data source is untouched.
        await using var dataSource = NpgsqlDataSource.Create("Host=localhost;Username=u;Password=p;Database=d");
        var coordinator = new WatermarkBackfillCoordinator(dataSource, store, NullLogger.Instance);
        var scheduler = new BackfillScheduler(
            [new BackfillTable(table, "v1", PurgeOnVersionChange: false, PurgeTargets: [])],
            store, coordinator,
            new SinkPurgeRunner(new Dictionary<string, ISink>(), WallabyInstrumentation.NoOp, NullLogger.Instance),
            new BackfillSchedulerOptions(), logger ?? NullLogger.Instance, new WallabyStatus(),
            new StubEstimator(_ => null));

        await scheduler.RunAsync(TimeSpan.FromSeconds(30), stop.Token);
        return store.Events;
    }

    [Test]
    public async Task The_loop_idles_when_nothing_is_requested()
    {
        var events = await RunLoopAsync(new Queue<string[]>());

        events.ShouldBe(["pass", "check", "wait"]);
    }

    [Test]
    public async Task A_request_observed_after_the_initial_pass_triggers_another_pass()
    {
        var events = await RunLoopAsync(new Queue<string[]>([["public.products"]]));

        events.Count(e => e == "pass").ShouldBe(2);
    }

    [Test]
    public async Task The_loop_checks_for_requests_before_waiting()
    {
        // A request that landed during the initial pass is served straight away, never stranded at a wait.
        var events = await RunLoopAsync(new Queue<string[]>([["public.products"]]));

        events.IndexOf("wait").ShouldBe(events.Count - 1);
        events.Take(events.IndexOf("wait")).ShouldBe(["pass", "check", "pass", "check"]);
    }

    [Test]
    public async Task A_request_for_an_unmapped_table_warns_once_and_triggers_no_pass()
    {
        var logger = new FakeLogger();
        // Two checks observe the same unknown name; the loop idles through the first wait.
        var events = await RunLoopAsync(
            new Queue<string[]>([["public.mistyped"], ["public.mistyped"]]), logger, stopAfterWaits: 2);

        // The unknown request never runs a scheduler pass; the initial pass is the only one.
        events.Count(e => e == "pass").ShouldBe(1);

        var warnings = logger.Collector.GetSnapshot().Where(r => r.Level == LogLevel.Warning).ToList();
        warnings.Count.ShouldBe(1);
        warnings[0].Message.ShouldContain("public.mistyped");
    }
}
