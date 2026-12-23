using System.Diagnostics;
using Microsoft.Extensions.Diagnostics.Metrics.Testing;
using Wallaby.Abstractions;
using Wallaby.Internal;
using Wallaby.Internal.Backfill;
using Wallaby.Internal.State;
using Wallaby.Model;
using Wallaby.TestInfrastructure.EntityFrameworkCore;
using Wallaby.TestInfrastructure;
using Wallaby.Testing;
using Wallaby.TestModel;

namespace Wallaby.Providers.EntityFrameworkCore.Tests.Integration;

[NotInParallel]
[ClassDataSource<TestModelPostgresFixture>(Shared = SharedType.PerTestSession)]
public class FanoutScalabilityTests(TestModelPostgresFixture pg)
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(60);

    [Test]
    public async Task Large_transaction_is_dispatched_in_bounded_batches()
    {
        await using var harness = WallabyTestHarness.ForTestModel(pg.ConnectionString);
        harness.MaxBatchSize = 5;
        var capture = harness.AddCaptureSink();
        harness.Project<Product>("capture", destination: null, p => new WallabyDocument { ["name"] = p.Name });

        using var activities = new ActivityCapture(harness.Instrumentation);

        await harness.SelfConfigureAsync();
        var categoryId = await harness.Db.AddCategoryAsync();
        var names = Enumerable.Range(0, 12).Select(i => $"p{i}").ToArray();

        await harness.StartAsync();
        try
        {
            await harness.Db.AddProductsAsync(categoryId, names); // one transaction => 12 changes
            await harness.WaitUntilAsync(
                () => capture.For("products").Select(r => r.DocumentId).Distinct().Count() >= 12, Timeout);
        }
        finally
        {
            await harness.StopAsync();
        }

        // 12 changes in one transaction with MaxBatchSize 5 => at least 3 sink.deliver batches (5 + 5 + 2).
        activities.OperationNames.Count(n => n == "sink.deliver").ShouldBeGreaterThanOrEqualTo(3);
        capture.For("products").Select(r => r.DocumentId).Distinct().Count().ShouldBe(12);
    }

    [Test]
    public async Task Repointing_a_dependent_lookup_refreshes_the_departed_primary()
    {
        await using var harness = WallabyTestHarness.ForTestModel(pg.ConnectionString);
        var capture = harness.AddCaptureSink();
        harness.Project<Category>("capture", destination: null, c => new WallabyDocument { ["name"] = c.Name });
        harness.DependsOn<Category, List<Product>>(c => c.Products);

        // Seeded before self-config: these categories can only reach the sink via the fan-out.
        var oldCat = await harness.Db.AddCategoryAsync("OldParent");
        var newCat = await harness.Db.AddCategoryAsync("NewParent");
        var productId = await harness.Db.AddProductAsync(oldCat, "roamer");

        // The departed category's id rides in the product row's old tuple only under full identity.
        await harness.Db.SetReplicaIdentityFullAsync("products");
        try
        {
            await harness.SelfConfigureAsync();
            await harness.StartAsync();
            try
            {
                await harness.Db.SetProductCategoryAsync(productId, newCat);

                // Both sides of the re-point refresh: the gaining category (new tuple) and the losing
                // one (old tuple), whose document would otherwise keep the stale membership.
                await harness.WaitUntilAsync(
                    () => capture.For("categories").Any(r => r.DocumentId == oldCat.ToString())
                          && capture.For("categories").Any(r => r.DocumentId == newCat.ToString()),
                    Timeout);
            }
            finally
            {
                await harness.StopAsync();
            }
        }
        finally
        {
            await harness.Db.SetReplicaIdentityDefaultAsync("products");
        }
    }

    [Test]
    public async Task Deleting_a_dependent_row_refreshes_its_primary_under_full_identity()
    {
        await using var harness = WallabyTestHarness.ForTestModel(pg.ConnectionString);
        var capture = harness.AddCaptureSink();
        harness.Project<Category>("capture", destination: null, c => new WallabyDocument { ["name"] = c.Name });
        harness.DependsOn<Category, List<Product>>(c => c.Products);

        // Seeded before self-config: the category can only reach the sink via the fan-out.
        var category = await harness.Db.AddCategoryAsync("Parent");
        var productId = await harness.Db.AddProductAsync(category, "leaver");

        // products.CategoryId is not a key column, so the delete carries it only under full identity.
        await harness.Db.SetReplicaIdentityFullAsync("products");
        try
        {
            await harness.SelfConfigureAsync();
            await harness.StartAsync();
            try
            {
                await harness.Db.DeleteProductAsync(productId);

                await harness.WaitUntilAsync(
                    () => capture.For("categories").Any(r => r.DocumentId == category.ToString()), Timeout);
            }
            finally
            {
                await harness.StopAsync();
            }
        }
        finally
        {
            await harness.Db.SetReplicaIdentityDefaultAsync("products");
        }
    }

    [Test]
    public async Task Multiple_dependent_changes_in_one_transaction_fan_out_each_primary_once()
    {
        await using var harness = WallabyTestHarness.ForTestModel(pg.ConnectionString);
        var capture = harness.AddCaptureSink();
        harness.Project<Product>("capture", destination: null, p => new WallabyDocument { ["name"] = p.Name });
        harness.DependsOn<Product, Category?>(p => p.Category);

        // Seed before self-config so these inserts are not streamed — only the rename below is.
        var cat1 = await harness.Db.AddCategoryAsync("Cat1");
        var cat2 = await harness.Db.AddCategoryAsync("Cat2");
        await harness.Db.AddProductAsync(cat1, "p1");
        await harness.Db.AddProductAsync(cat1, "p2");
        await harness.Db.AddProductAsync(cat2, "p3");
        await harness.Db.AddProductAsync(cat2, "p4");

        await harness.SelfConfigureAsync();

        using var synthetic = new MetricCollector<long>(harness.Instrumentation.Meter, "wallaby.dependent.synthetic");
        using var activities = new ActivityCapture(harness.Instrumentation);

        await harness.StartAsync();
        try
        {
            // Both category renames in ONE transaction => one consolidated query covering all four products.
            await harness.Db.SetCategoryNamesAsync([(cat1, "Cat1b"), (cat2, "Cat2b")]);
            await harness.WaitUntilAsync(
                () => capture.For("products").Select(r => r.DocumentId).Distinct().Count() >= 4, Timeout);
        }
        finally
        {
            await harness.StopAsync();
        }

        var productRecords = capture.For("products").ToList();
        // Each affected product is emitted exactly once (no duplicates from the consolidated fan-out).
        productRecords.Count.ShouldBe(4);
        productRecords.Select(r => r.DocumentId).Distinct().Count().ShouldBe(4);
        synthetic.GetMeasurementSnapshot().Sum(m => m.Value).ShouldBeGreaterThanOrEqualTo(4L);

        // The fan-out's route span is tagged so it is distinguishable from the live category change.
        activities.All("route").ShouldContain(a => (string?)a.GetTagItem("wallaby.source") == "fanout");
    }

    [Test]
    public async Task Transaction_with_no_dependent_change_delivers_without_fanout()
    {
        await using var harness = WallabyTestHarness.ForTestModel(pg.ConnectionString);
        var capture = harness.AddCaptureSink();
        harness.Project<Product>("capture", destination: null, p => new WallabyDocument { ["name"] = p.Name });
        harness.DependsOn<Product, Category?>(p => p.Category);

        var cat = await harness.Db.AddCategoryAsync("Cat");

        await harness.SelfConfigureAsync();
        await harness.ClearFanoutQueueAsync();

        using var synthetic = new MetricCollector<long>(harness.Instrumentation.Meter, "wallaby.dependent.synthetic");

        await harness.StartAsync();
        try
        {
            // Only the product changes — the dependent (categories) table is untouched, so no fan-out runs.
            await harness.Db.AddProductAsync(cat, "p1");
            await harness.WaitUntilAsync(() => capture.For("products").Any(), Timeout);
            (await harness.PendingFanoutJobCountAsync()).ShouldBe(0);
        }
        finally
        {
            await harness.StopAsync();
        }

        capture.For("products").Select(r => r.DocumentId).Distinct().Count().ShouldBe(1);
        synthetic.GetMeasurementSnapshot().Sum(m => m.Value).ShouldBe(0L);
    }

    [Test]
    public async Task Primary_changed_with_its_dependent_in_one_transaction_is_emitted_once()
    {
        await using var harness = WallabyTestHarness.ForTestModel(pg.ConnectionString);
        var capture = harness.AddCaptureSink();
        harness.Project<Product>("capture", destination: null, p => new WallabyDocument { ["name"] = p.Name });
        harness.DependsOn<Product, Category?>(p => p.Category);

        // Seed before self-config so these inserts are not streamed — only the combined rename below is.
        var cat = await harness.Db.AddCategoryAsync("Cat");
        var p1 = await harness.Db.AddProductAsync(cat, "p1");
        var p2 = await harness.Db.AddProductAsync(cat, "p2");

        await harness.SelfConfigureAsync();

        await harness.StartAsync();
        try
        {
            // Rename the category and p1 in the same transaction. p1 is emitted once (its live change wins,
            // and is excluded from the fan-out); p2 is emitted once via the fan-out. p1 is NOT emitted twice.
            await harness.Db.RenameCategoryAndProductAsync(cat, "Cat2", p1, "p1b");
            await harness.WaitUntilAsync(
                () => capture.For("products").Select(r => r.DocumentId).Distinct().Count() >= 2, Timeout);
        }
        finally
        {
            await harness.StopAsync();
        }

        var records = capture.For("products").ToList();
        records.Count.ShouldBe(2);
        records.Select(r => r.DocumentId).Distinct().Count().ShouldBe(2);
    }

    [Test]
    public async Task Wide_fanout_offloads_the_tail_coalesces_repeat_triggers_and_drains()
    {
        await using var harness = WallabyTestHarness.ForTestModel(pg.ConnectionString);
        harness.MaxBatchSize = 5;
        var capture = harness.AddCaptureSink();
        harness.Project<Product>("capture", destination: null, p => new WallabyDocument { ["name"] = p.Name });
        harness.DependsOn<Product, Category?>(p => p.Category);

        // Seed before self-config so the inserts are not streamed; only the renames below fan out.
        var cat = await harness.Db.AddCategoryAsync("Cat");
        await harness.Db.AddProductsAsync(cat, Enumerable.Range(0, 12).Select(i => $"p{i}").ToArray());

        await harness.SelfConfigureAsync();
        // The wallaby.fanout_queue is shared across tests in this session; isolate this test's count.
        await harness.ClearFanoutQueueAsync();

        using var synthetic = new MetricCollector<long>(harness.Instrumentation.Meter, "wallaby.dependent.synthetic");
        using var activities = new ActivityCapture(harness.Instrumentation);

        await harness.StartAsync();
        try
        {
            // First rename: inline first page (5) + offload the remaining 7 as one queued job.
            await harness.Db.SetCategoryNameAsync(cat, "Cat-a");
            await harness.WaitUntilAsync(async () => await harness.PendingFanoutJobCountAsync() == 1, Timeout);

            // Second rename of the same category coalesces onto the same (table, lookup) job.
            await harness.Db.SetCategoryNameAsync(cat, "Cat-b");
            await harness.WaitUntilAsync(() => synthetic.GetMeasurementSnapshot().Sum(m => m.Value) >= 10, Timeout);

            (await harness.PendingFanoutJobCountAsync()).ShouldBe(1);

            // The trigger transactions are acknowledged (slot advances) while the tail is still queued:
            // both renames re-emitted the same inline first page, so only 5 distinct products are delivered.
            await harness.WaitUntilAsync(() => harness.LastAcknowledgedLsn > 0, Timeout);
            capture.For("products").Select(r => r.DocumentId).Distinct().Count().ShouldBe(5);

            // Draining the offloaded job re-emits the remaining 7, completing the fan-out.
            (await harness.DrainFanoutAsync()).ShouldBe(1);
            await harness.WaitUntilAsync(
                () => capture.For("products").Select(r => r.DocumentId).Distinct().Count() >= 12, Timeout);
        }
        finally
        {
            await harness.StopAsync();
        }

        // The drained job's backfill run links back to the fan-out that enqueued it (the re-arming second
        // rename's resolve span wins the link).
        var fanoutRun = activities.All("backfill")
            .Last(a => (string?)a.GetTagItem("wallaby.backfill.kind") == "fanout");
        var link = fanoutRun.Links.ShouldHaveSingleItem();
        activities.All("dependent.resolve")
            .ShouldContain(a => a.TraceId == link.Context.TraceId && a.SpanId == link.Context.SpanId);
    }

    [Test]
    public async Task Very_wide_fanout_is_offloaded_in_bounded_chunk_jobs()
    {
        await using var harness = WallabyTestHarness.ForTestModel(pg.ConnectionString);
        harness.FanoutChunkSize = 2;
        var capture = harness.AddCaptureSink();
        harness.Project<Product>("capture", destination: null, p => new WallabyDocument { ["name"] = p.Name });
        harness.DependsOn<Product, Category?>(p => p.Category);

        // Seed before self-config so only the batch rename below streams.
        var catIds = new List<int>();
        for (var i = 0; i < 5; i++)
        {
            var id = await harness.Db.AddCategoryAsync($"C{i}");
            await harness.Db.AddProductAsync(id, $"chunk_p{i}");
            catIds.Add(id);
        }

        await harness.SelfConfigureAsync();
        await harness.ClearFanoutQueueAsync();

        await harness.StartAsync();
        try
        {
            // All five renames in ONE transaction: 5 distinct lookup keys against a chunk size of 2 are
            // offloaded as jobs of 2 + 2 + 1 while the transaction is consumed; no inline page is read.
            await harness.Db.SetCategoryNamesAsync(catIds.Select((id, i) => (id, $"C{i}b")));
            await harness.WaitUntilAsync(async () => await harness.PendingFanoutJobCountAsync() == 3, Timeout);

            // The trigger transaction acknowledges while delivery rides entirely on the queued chunks.
            await harness.WaitUntilAsync(() => harness.LastAcknowledgedLsn > 0, Timeout);
            capture.For("products").ShouldBeEmpty();

            (await harness.DrainFanoutAsync()).ShouldBe(3);
            await harness.WaitUntilAsync(
                () => capture.For("products").Select(r => r.DocumentId).Distinct().Count() >= 5, Timeout);
        }
        finally
        {
            await harness.StopAsync();
        }

        capture.For("products").Select(r => r.DocumentId).Distinct().Count().ShouldBe(5);
    }

    [Test]
    public async Task Offloaded_tail_records_carry_a_fresh_run_token_per_drain()
    {
        await using var harness = WallabyTestHarness.ForTestModel(pg.ConnectionString);
        harness.FanoutChunkSize = 1;
        var capture = harness.AddCaptureSink();
        harness.Project<Product>("capture", destination: null, p => new WallabyDocument { ["name"] = p.Name });
        harness.DependsOn<Product, Category?>(p => p.Category);

        // Seed before self-config so only the renames below stream.
        var cat = await harness.Db.AddCategoryAsync("Cat");
        var productId = await harness.Db.AddProductAsync(cat, "tail_p");

        await harness.SelfConfigureAsync();
        await harness.ClearFanoutQueueAsync();

        await harness.StartAsync();
        try
        {
            // Chunk size 1: the single affected key is offloaded as a queued job, no inline page.
            await harness.Db.SetCategoryNameAsync(cat, "Cat-a");
            await harness.WaitUntilAsync(async () => await harness.PendingFanoutJobCountAsync() == 1, Timeout);
            (await harness.DrainFanoutAsync()).ShouldBe(1);
            await harness.WaitUntilAsync(() => capture.For("products").Any(), Timeout);

            // A second trigger re-arms the same (table, lookup) job; draining it is a distinct scoped run.
            await harness.Db.SetCategoryNameAsync(cat, "Cat-b");
            await harness.WaitUntilAsync(async () => await harness.PendingFanoutJobCountAsync() == 1, Timeout);
            (await harness.DrainFanoutAsync()).ShouldBe(1);
            await harness.WaitUntilAsync(() => capture.For("products").Count() >= 2, Timeout);
        }
        finally
        {
            await harness.StopAsync();
        }

        // Tail records are backfill-sourced and carry a run token that is fresh for every run of the
        // job, so a consumer deduping on stored idempotency keys never swallows a re-run.
        var records = capture.For("products").Where(r => r.DocumentId == productId.ToString()).ToList();
        records.Count.ShouldBe(2);
        records.ShouldAllBe(r => r.Metadata.IsBackfill && r.Metadata.BackfillRunId != null);
        records[0].Metadata.BackfillRunId.ShouldNotBe(records[1].Metadata.BackfillRunId);
    }

    [Test]
    public async Task Fanout_queue_store_tracks_resume_cursor_and_coalesces()
    {
        await using (var conn = await pg.DataSource.OpenConnectionAsync())
        {
            await new StateSchemaBootstrapper().EnsureAsync(conn, CancellationToken.None);
        }
        await PgExec.ExecuteAsync(pg.DataSource, "DELETE FROM wallaby.fanout_queue", CancellationToken.None);

        var store = new PostgresFanoutQueueStore(pg.DataSource);
        var table = new CapturedTable
        {
            EntityClrType = typeof(Product),
            Schema = "public",
            TableName = "products",
            Columns = [],
            PrimaryKey = [],
        };
        var spec = new ScopedFanoutSpec(table, ["category_id"], [new object?[] { 4242 }]);

        // An enqueue under an active span persists that span's traceparent with the job.
        string? triggerId;
        using (var trigger = new Activity("trigger").Start())
        {
            triggerId = trigger.Id;
            await store.EnqueueAsync(spec, CancellationToken.None);
        }
        var due = await store.GetNextDueAsync(CancellationToken.None);
        due.ShouldNotBeNull();
        due!.Status.ShouldBe(FanoutJobStatus.Requested);
        due.Traceparent.ShouldBe(triggerId);

        // Marking in progress with a cursor makes it a resumable in-progress job.
        (await store.MarkInProgressAsync(
            due, KeysetCodec.SerializeCursor([42], ["id"]), CancellationToken.None)).ShouldBeTrue();
        var resumed = await store.GetNextDueAsync(CancellationToken.None);
        resumed!.Status.ShouldBe(FanoutJobStatus.InProgress);
        resumed.CursorJson.ShouldNotBeNull();

        // Completing it (guarded on InProgress) deletes the row.
        await store.CompleteAsync(due.TableQualified, due.LookupHash, CancellationToken.None);
        (await store.GetNextDueAsync(CancellationToken.None)).ShouldBeNull();
        (await store.ListAsync(CancellationToken.None)).ShouldBeEmpty();

        // A repeat trigger after completion enqueues a single fresh row.
        await store.EnqueueAsync(spec, CancellationToken.None);
        var rearmed = await store.GetNextDueAsync(CancellationToken.None);
        rearmed!.Status.ShouldBe(FanoutJobStatus.Requested);
        (await store.ListAsync(CancellationToken.None)).Count(j => j.LookupHash == due.LookupHash)
            .ShouldBe(1);

        // Re-arming an existing row overwrites its traceparent: the newest trigger's trace wins the link.
        using (var retrigger = new Activity("retrigger").Start())
        {
            await store.EnqueueAsync(spec, CancellationToken.None);
            (await store.GetNextDueAsync(CancellationToken.None))!.Traceparent.ShouldBe(retrigger.Id);
        }
    }

    [Test]
    public async Task A_failing_job_backs_off_and_a_fresh_trigger_resets_its_retry_state()
    {
        await using (var conn = await pg.DataSource.OpenConnectionAsync())
        {
            await new StateSchemaBootstrapper().EnsureAsync(conn, CancellationToken.None);
        }
        await PgExec.ExecuteAsync(pg.DataSource, "DELETE FROM wallaby.fanout_queue", CancellationToken.None);

        var store = new PostgresFanoutQueueStore(pg.DataSource);
        var table = new CapturedTable
        {
            EntityClrType = typeof(Product),
            Schema = "public",
            TableName = "products",
            Columns = [],
            PrimaryKey = [],
        };
        var spec = new ScopedFanoutSpec(table, ["category_id"], [new object?[] { 4242 }]);

        await store.EnqueueAsync(spec, CancellationToken.None);
        var job = (await store.GetNextDueAsync(CancellationToken.None))!;

        // A failure persists the attempt and error, and backs the job out of the due set.
        await store.FailAsync(job.TableQualified, job.LookupHash, "boom", CancellationToken.None);
        (await store.GetNextDueAsync(CancellationToken.None)).ShouldBeNull();
        (await store.MaxAttemptsAsync(CancellationToken.None)).ShouldBe(1);
        var first = await ReadRetryStateAsync();
        first.Attempts.ShouldBe(1);
        first.LastError.ShouldBe("boom");

        // A second failure schedules further out (exponential backoff off the persisted count).
        await store.FailAsync(job.TableQualified, job.LookupHash, "boom again", CancellationToken.None);
        var second = await ReadRetryStateAsync();
        second.Attempts.ShouldBe(2);
        second.NextAttemptAt.ShouldBeGreaterThan(first.NextAttemptAt);

        // Deferral reschedules on its own delay without counting as a failure.
        await store.DeferAsync(job.TableQualified, job.LookupHash, TimeSpan.FromMinutes(10), CancellationToken.None);
        var deferred = await ReadRetryStateAsync();
        deferred.Attempts.ShouldBe(2);
        deferred.NextAttemptAt.ShouldBeGreaterThan(second.NextAttemptAt);

        // A fresh trigger clears the backoff: due immediately, retry state reset.
        await store.EnqueueAsync(spec, CancellationToken.None);
        var rearmed = await store.GetNextDueAsync(CancellationToken.None);
        rearmed.ShouldNotBeNull();
        rearmed!.Attempts.ShouldBe(0);
        (await store.MaxAttemptsAsync(CancellationToken.None)).ShouldBe(0);
        (await ReadRetryStateAsync()).LastError.ShouldBeNull();
    }

    private async Task<(int Attempts, string? LastError, DateTime NextAttemptAt)> ReadRetryStateAsync()
    {
        await using var conn = await pg.DataSource.OpenConnectionAsync();
        await using var cmd = new Npgsql.NpgsqlCommand(
            "SELECT attempts, last_error, next_attempt_at FROM wallaby.fanout_queue", conn);
        await using var reader = await cmd.ExecuteReaderAsync();
        (await reader.ReadAsync()).ShouldBeTrue();
        return (reader.GetInt32(0), reader.IsDBNull(1) ? null : reader.GetString(1), reader.GetDateTime(2));
    }

    [Test]
    public async Task Completing_a_re_armed_job_leaves_the_requested_row()
    {
        await using (var conn = await pg.DataSource.OpenConnectionAsync())
        {
            await new StateSchemaBootstrapper().EnsureAsync(conn, CancellationToken.None);
        }
        await PgExec.ExecuteAsync(pg.DataSource, "DELETE FROM wallaby.fanout_queue", CancellationToken.None);

        var store = new PostgresFanoutQueueStore(pg.DataSource);
        var table = new CapturedTable
        {
            EntityClrType = typeof(Product),
            Schema = "public",
            TableName = "products",
            Columns = [],
            PrimaryKey = [],
        };
        var spec = new ScopedFanoutSpec(table, ["category_id"], [new object?[] { 4242 }]);

        await store.EnqueueAsync(spec, CancellationToken.None);
        var job = (await store.GetNextDueAsync(CancellationToken.None))!;
        (await store.MarkInProgressAsync(job, null, CancellationToken.None)).ShouldBeTrue();

        // A trigger fires while the job is running: the row re-arms to Requested.
        await store.EnqueueAsync(spec, CancellationToken.None);

        // The finished run must not delete the re-armed request.
        await store.CompleteAsync(job.TableQualified, job.LookupHash, CancellationToken.None);

        var remaining = await store.ListAsync(CancellationToken.None);
        remaining.Count.ShouldBe(1);
        remaining[0].Status.ShouldBe(FanoutJobStatus.Requested);
    }

    [Test]
    public async Task A_stale_read_cannot_claim_a_re_armed_job()
    {
        await using (var conn = await pg.DataSource.OpenConnectionAsync())
        {
            await new StateSchemaBootstrapper().EnsureAsync(conn, CancellationToken.None);
        }
        await PgExec.ExecuteAsync(pg.DataSource, "DELETE FROM wallaby.fanout_queue", CancellationToken.None);

        var store = new PostgresFanoutQueueStore(pg.DataSource);
        var table = new CapturedTable
        {
            EntityClrType = typeof(Product), Schema = "public", TableName = "products", Columns = [], PrimaryKey = [],
        };
        var spec = new ScopedFanoutSpec(table, ["category_id"], [new object?[] { 4242 }]);

        // An orphaned in-progress job is read for resuming, then a trigger re-arms it.
        await store.EnqueueAsync(spec, CancellationToken.None);
        var requested = (await store.GetNextDueAsync(CancellationToken.None))!;
        await store.MarkInProgressAsync(
            requested, KeysetCodec.SerializeCursor([42], ["id"]), CancellationToken.None);
        var orphan = (await store.GetNextDueAsync(CancellationToken.None))!;
        await store.EnqueueAsync(spec, CancellationToken.None);

        (await store.MarkInProgressAsync(orphan, orphan.CursorJson, CancellationToken.None)).ShouldBeFalse();

        var current = (await store.GetNextDueAsync(CancellationToken.None))!;
        current.Status.ShouldBe(FanoutJobStatus.Requested);
        (await store.MarkInProgressAsync(current, null, CancellationToken.None)).ShouldBeTrue();
        await PgExec.ExecuteAsync(pg.DataSource, "DELETE FROM wallaby.fanout_queue", CancellationToken.None);
    }
}
