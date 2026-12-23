using Microsoft.Extensions.Diagnostics.Metrics.Testing;
using Npgsql;
using Testcontainers.PostgreSql;
using Wallaby.Abstractions;
using Wallaby.TestInfrastructure.EntityFrameworkCore;
using Wallaby.TestInfrastructure;
using Wallaby.Testing;
using Wallaby.TestModel;

namespace Wallaby.Providers.EntityFrameworkCore.Tests.Integration;

/// <summary>
/// Exercises pgoutput <b>v2 streaming</b>: a single transaction larger than the server's
/// <c>logical_decoding_work_mem</c> is streamed before commit (StreamStart/Stop/Commit), driving the
/// <c>TransactionAssembler</c>'s per-xid streaming path rather than the normal Begin..Commit buffer. Uses a
/// dedicated container configured with a tiny <c>logical_decoding_work_mem</c> so a modest transaction streams.
/// </summary>
[NotInParallel]
public class StreamingTests
{
    [Test]
    public async Task Large_transaction_is_streamed_assembled_and_delivered()
    {
        await using var container = new PostgreSqlBuilder(PostgresImages.Default)
            .WithCommand(
                "-c", "wal_level=logical",
                "-c", "logical_decoding_work_mem=64kB",
                "-c", "max_replication_slots=20",
                "-c", "max_wal_senders=20")
            .Build();
        await container.StartAsync();
        var connectionString = container.GetConnectionString();

        await using (var ctx = new AppDbContext(TestModelFactory.CreateOptions(connectionString)))
        {
            await ctx.Database.EnsureCreatedAsync();
        }

        await using var harness = WallabyTestHarness.ForTestModel(connectionString).Broadcast().Capture<Product>();
        var capture = harness.AddCaptureSink();
        await harness.SelfConfigureAsync();

        using var spillRows = new MetricCollector<long>(harness.Instrumentation.Meter, "wallaby.spill.rows");
        using var spillFlushes = new MetricCollector<long>(harness.Instrumentation.Meter, "wallaby.spill.flushes");
        using var activities = new ActivityCapture(harness.Instrumentation);

        // One transaction with enough changes to exceed the 64kB reorder-buffer limit, so the server streams it.
        const int count = 2000;
        var categoryId = await harness.Db.AddCategoryAsync();
        var items = Enumerable.Range(0, count).Select(i => ($"p{i}", 0)).ToArray();
        await harness.Db.AddProductsAsync(categoryId, items);

        // All rows of the streamed transaction are delivered (none dropped by the streaming state machine).
        await harness.RunUntilAsync(
            () => capture.For("products").Count(r => r.Document is not null) >= count,
            timeout: TimeSpan.FromSeconds(90));

        var delivered = capture.For("products").Count(r => r.Document is not null);
        delivered.ShouldBe(count);

        // And the server actually streamed it (proves the v2 path engaged, not buffer-then-send at commit).
        await Polling.UntilAsync(async () => await StreamTxnsAsync(connectionString, harness.Names.Slot) > 0L,
            TimeSpan.FromSeconds(20));

        // The spill-in was visible live: every buffered change counted, and the database backend's COPY
        // batches counted as flushes.
        spillRows.GetMeasurementSnapshot().Sum(m => m.Value).ShouldBeGreaterThanOrEqualTo(count);
        spillFlushes.GetMeasurementSnapshot().Sum(m => m.Value).ShouldBeGreaterThanOrEqualTo(1L);

        // The streamed transaction's span carries the spilled-change count.
        var streamedTxn = activities.All("transaction.process")
            .Last(a => Equals(a.GetTagItem("wallaby.txn.streamed"), true));
        ((int)streamedTxn.GetTagItem("wallaby.spill.rows")!).ShouldBe(count);

        // A streamed transaction that moves every row to a new primary key deletes every old document.
        var oldIds = capture.For("products").Select(r => r.DocumentId).ToHashSet();
        await harness.Db.UpdateProductsAsync("\"Id\" = \"Id\" + 1000000", [.. oldIds.Select(int.Parse)]);
        await harness.RunUntilAsync(
            () => capture.For("products").Where(r => r.IsDeletion).Select(r => r.DocumentId).ToHashSet().Count >= count,
            timeout: TimeSpan.FromSeconds(90));

        capture.For("products").Where(r => r.IsDeletion).Select(r => r.DocumentId).ToHashSet().SetEquals(oldIds).ShouldBeTrue();
        capture.For("products").Where(r => !r.IsDeletion).Select(r => r.DocumentId).ToHashSet().Count.ShouldBe(count * 2);
    }

    [Test]
    public async Task Streamed_transaction_with_a_dependent_change_still_fans_out()
    {
        await using var container = new PostgreSqlBuilder(PostgresImages.Default)
            .WithCommand(
                "-c", "wal_level=logical",
                "-c", "logical_decoding_work_mem=64kB",
                "-c", "max_replication_slots=20",
                "-c", "max_wal_senders=20")
            .Build();
        await container.StartAsync();
        var connectionString = container.GetConnectionString();

        await using (var ctx = new AppDbContext(TestModelFactory.CreateOptions(connectionString)))
        {
            await ctx.Database.EnsureCreatedAsync();
        }

        await using var harness = WallabyTestHarness.ForTestModel(connectionString);
        var capture = harness.AddCaptureSink();
        harness.Project<Product>("capture", destination: null, p => new WallabyDocument { ["name"] = p.Name });
        harness.DependsOn<Product, Category?>(p => p.Category);

        // Seeded before self-config, so this product can only reach the sink via the fan-out
        // triggered by its category's rename (the streamed path re-reads the spill for fan-out).
        var fanoutCat = await harness.Db.AddCategoryAsync("FanoutCat");
        var seeded = await harness.Db.AddProductAsync(fanoutCat, "seeded-product");
        var paddingCat = await harness.Db.AddCategoryAsync("PaddingCat");

        await harness.SelfConfigureAsync();

        // ONE transaction: the dependent change (the rename) plus enough inserts to exceed the 64kB
        // reorder-buffer limit, so the server streams the whole transaction.
        const int count = 2000;
        var names = Enumerable.Range(0, count).Select(i => $"p{i}").ToArray();

        await harness.StartAsync();
        try
        {
            await harness.Db.RenameCategoryAndAddProductsAsync(fanoutCat, "FanoutCat2", paddingCat, names);

            // The padding inserts arrive live; the seeded product arrives only via the fan-out.
            await harness.WaitUntilAsync(
                () => capture.For("products").Any(r => r.DocumentId == seeded.ToString())
                      && capture.For("products").Count(r => r.Document is not null) >= count + 1,
                timeout: TimeSpan.FromSeconds(90));
        }
        finally
        {
            await harness.StopAsync();
        }

        // The server actually streamed the transaction, so the fan-out ran on the streamed path.
        await Polling.UntilAsync(async () => await StreamTxnsAsync(connectionString, harness.Names.Slot) > 0L,
            TimeSpan.FromSeconds(20));
    }

    [Test]
    public async Task Savepoint_rollback_inside_streamed_transaction_loses_only_the_rolled_back_changes()
    {
        await using var container = new PostgreSqlBuilder(PostgresImages.Default)
            .WithCommand(
                "-c", "wal_level=logical",
                "-c", "logical_decoding_work_mem=64kB",
                "-c", "max_replication_slots=20",
                "-c", "max_wal_senders=20")
            .Build();
        await container.StartAsync();
        var connectionString = container.GetConnectionString();

        await using (var ctx = new AppDbContext(TestModelFactory.CreateOptions(connectionString)))
        {
            await ctx.Database.EnsureCreatedAsync();
        }

        await using var harness = WallabyTestHarness.ForTestModel(connectionString);
        var capture = harness.AddCaptureSink();
        harness.Project<Product>("capture", destination: null, p => new WallabyDocument { ["name"] = p.Name });
        await harness.SelfConfigureAsync();

        // ONE streamed transaction: every segment individually exceeds the 64kB reorder-buffer limit, so
        // the pre-savepoint changes are already spilled when the subtransaction's stream-abort arrives.
        const int count = 2000;
        var categoryId = await harness.Db.AddCategoryAsync();
        await harness.Db.AddProductsWithSavepointRollbackAsync(
            categoryId,
            preNames: Enumerable.Range(0, count).Select(i => $"pre_{i}").ToArray(),
            rolledBackNames: Enumerable.Range(0, count).Select(i => $"gone_{i}").ToArray(),
            postNames: Enumerable.Range(0, count).Select(i => $"post_{i}").ToArray());

        await harness.RunUntilAsync(
            () => capture.For("products").Count(r => r.Document is not null) >= count * 2,
            timeout: TimeSpan.FromSeconds(90));

        // The pre-savepoint and post-rollback changes both deliver; the rolled-back ones never do.
        var names = capture.For("products")
            .Where(r => r.Document is not null)
            .Select(r => (string)r.Document!["name"]!)
            .ToList();
        names.Count.ShouldBe(count * 2);
        names.Count(n => n.StartsWith("pre_")).ShouldBe(count);
        names.Count(n => n.StartsWith("post_")).ShouldBe(count);
        names.ShouldNotContain(n => n.StartsWith("gone_"));

        // The server actually streamed the transaction (proves the v2 stream-abort path was exercised).
        await Polling.UntilAsync(async () => await StreamTxnsAsync(connectionString, harness.Names.Slot) > 0L,
            TimeSpan.FromSeconds(20));
    }

    private static async Task<long> StreamTxnsAsync(string connectionString, string slot)
    {
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            "SELECT coalesce(stream_txns, 0) FROM pg_stat_replication_slots WHERE slot_name = @s", conn);
        cmd.Parameters.AddWithValue("s", slot);
        var result = await cmd.ExecuteScalarAsync();
        return result switch { long l => l, int i => i, _ => 0L };
    }
}
