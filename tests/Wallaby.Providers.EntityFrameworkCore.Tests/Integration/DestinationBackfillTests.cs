using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Wallaby.Abstractions;
using Wallaby.Client;
using Wallaby.DependencyInjection;
using Wallaby.Providers.EntityFrameworkCore;
using Wallaby.TestInfrastructure;
using Wallaby.TestInfrastructure.EntityFrameworkCore;
using Wallaby.Testing;
using Wallaby.TestModel;

namespace Wallaby.Providers.EntityFrameworkCore.Tests.Integration;

/// <summary>
/// Backfill tracked per sink destination, end to end: a purge on a destination several tables share
/// brings every one of them back, and a mapping added to a completed table fills its new destination.
/// </summary>
[NotInParallel]
[ClassDataSource<TestModelPostgresFixture>(Shared = SharedType.PerTestSession)]
public class DestinationBackfillTests(TestModelPostgresFixture pg)
{
    private TestDatabase Db => new(pg.ConnectionString);

    [Test]
    public async Task A_purge_on_a_shared_destination_rebuilds_every_table_that_writes_to_it()
    {
        await using var names = ReplicationScope.Unique(pg.ConnectionString);
        await using var client = new WallabyControlClient(pg.ConnectionString);
        var capture = new CaptureSink();

        await using var node = await WallabyTestNode.StartAsync(BuildServices(names, capture, sink =>
        {
            sink.Map<Product>().ToDestination("shared").UsingTransform(TestTransforms.ProductNames);
            sink.Map<Category>().ToDestination("shared").UsingTransform(CategoryNames);
        }));
        await WallabyReadiness.WaitForStreamingAsync(node.Services);

        var categoryId = await Db.AddCategoryAsync();
        var productId = await Db.AddProductAsync(categoryId, $"shared_{names.Suffix}");
        await capture.WaitForAsync(records =>
            Delivered(records, "products", productId) && Delivered(records, "categories", categoryId));

        // Only products is requested; categories shares the destination the purge empties.
        await client.RequestBackfillAsync("public.products", purge: true);
        await capture.WaitForAsync(records =>
            capture.Purges.Count > 0 &&
            Delivered(records, "products", productId, backfill: true) &&
            Delivered(records, "categories", categoryId, backfill: true));

        capture.Purges.ShouldHaveSingleItem().Destination.ShouldBe("shared");
    }

    [Test]
    public async Task A_mapping_added_to_a_completed_table_fills_its_new_destination()
    {
        await using var names = ReplicationScope.Unique(pg.ConnectionString);
        var capture = new CaptureSink();
        var copy = $"products_copy_{names.Suffix}";

        int productId;
        await using (var node = await WallabyTestNode.StartAsync(BuildServices(names, capture, sink =>
            sink.Map<Product>().ToDestination("products").UsingTransform(TestTransforms.ProductNames))))
        {
            await WallabyReadiness.WaitForStreamingAsync(node.Services);
            var categoryId = await Db.AddCategoryAsync();
            productId = await Db.AddProductAsync(categoryId, $"copied_{names.Suffix}");
            await capture.WaitForDocumentsAsync([productId.ToString()]);
        }

        // Same backfill version, one more mapping of the entity on the same sink.
        await using (var node = await WallabyTestNode.StartAsync(BuildServices(names, capture, sink =>
        {
            sink.Map<Product>().ToDestination("products").UsingTransform(TestTransforms.ProductNames);
            sink.Map<Product>().ToDestination(copy).UsingTransform(TestTransforms.ProductNames);
        })))
        {
            await capture.WaitForAsync(records => records.Any(r =>
                r.Destination == copy && r.DocumentId == productId.ToString() && r.Metadata.IsBackfill));

            capture.Purges.ShouldBeEmpty();
        }
    }

    private static bool Delivered(IReadOnlyList<SinkRecord> records, string table, int id, bool backfill = false)
        => records.Any(r =>
            r.Metadata.TableName == table && r.DocumentId == id.ToString() && (!backfill || r.Metadata.IsBackfill));

    private static Task<IReadOnlyDictionary<DocumentKey, WallabyDocument?>> CategoryNames(
        DbContext db, IReadOnlyList<ChangeEvent<Category>> changes, CancellationToken ct)
    {
        var docs = new Dictionary<DocumentKey, WallabyDocument?>();
        foreach (var c in changes)
        {
            docs[c.Key] = new WallabyDocument { ["name"] = c.Entity!.Name };
        }
        return Task.FromResult<IReadOnlyDictionary<DocumentKey, WallabyDocument?>>(docs);
    }

    private ServiceCollection BuildServices(WallabyNames names, CaptureSink capture, Action<SinkMappingBuilder> map)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDbContext<AppDbContext>(o => o.UseNpgsql(pg.ConnectionString));
        services.AddWallaby(cdc => cdc
            .UseEntityFrameworkCore<AppDbContext>()
            .UseConnectionString(pg.ConnectionString)
            .AddDelegateSink("capture", (_, _) => throw new InvalidOperationException("The replaced sink must never be invoked."))
            .WithMappings(map));
        services.ConfigureWallabyOptions(o =>
        {
            o.SlotName = names.Slot;
            o.PublicationName = names.Publication;
            o.Advanced.StandbyRetryInterval = TimeSpan.FromSeconds(1);
        });
        services.ReplaceWallabySink("capture", capture);
        return services;
    }
}
