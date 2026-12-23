using Wallaby.Abstractions;
using Wallaby.TestInfrastructure.EntityFrameworkCore;
using Wallaby.TestInfrastructure;
using Wallaby.TestModel;

namespace Wallaby.Providers.EntityFrameworkCore.Tests.Integration;

[NotInParallel]
[ClassDataSource<TestModelPostgresFixture>(Shared = SharedType.PerTestSession)]
public class KeyedByTests(TestModelPostgresFixture pg)
{
    [Test]
    public async Task Delete_of_a_keyed_by_row_removes_the_custom_keyed_document()
    {
        await using var harness = WallabyTestHarness.ForTestModel(pg.ConnectionString);
        var capture = harness.AddCaptureSink();
        harness.Map<Product>("capture", destination: null, (_, changes, _) =>
                Task.FromResult<IReadOnlyDictionary<DocumentKey, WallabyDocument?>>(changes.ToDictionary(
                    c => c.Key,
                    c => (WallabyDocument?)new WallabyDocument { ["name"] = c.Entity?.Name })),
            keyedBy: p => p.Sku);

        // KeyedBy needs the full old row on delete to compute the custom id.
        await harness.Db.SetReplicaIdentityFullAsync("products");
        try
        {
            await harness.SelfConfigureAsync();
            await harness.StartAsync();

            var categoryId = await harness.Db.AddCategoryAsync();
            var productId = await harness.Db.AddProductAsync(categoryId, "keyed_sku"); // Sku = name
            await harness.WaitUntilAsync(() => capture.For("products").Any(r => !r.IsDeletion));

            await harness.Db.DeleteProductAsync(productId);
            await harness.WaitUntilAsync(() => capture.For("products").Any(r => r.IsDeletion));

            // Both sides of the document's lifecycle used the custom key, so the delete removes
            // the document the insert created — not a PK-named one that never existed.
            capture.For("products").Single(r => !r.IsDeletion).DocumentId.ShouldBe("keyed_sku");
            capture.For("products").Single(r => r.IsDeletion).DocumentId.ShouldBe("keyed_sku");
        }
        finally
        {
            // The session database is shared; later tests expect the default identity.
            await harness.Db.SetReplicaIdentityDefaultAsync("products");
        }
    }

    [Test]
    public async Task Changing_the_custom_id_or_the_scoped_destination_removes_the_old_document()
    {
        await using var harness = WallabyTestHarness.ForTestModel(pg.ConnectionString);
        var capture = harness.AddCaptureSink();
        harness.Map<Product>("capture", destination: null, (_, changes, _) =>
                Task.FromResult<IReadOnlyDictionary<DocumentKey, WallabyDocument?>>(
                    changes.ToDictionary(c => c.Key, _ => (WallabyDocument?)new WallabyDocument())),
            scopeKey: p => p.TenantId, scopedDestination: tenant => $"products_{tenant}", keyedBy: p => p.Sku);

        IEnumerable<SinkRecord> Delivered(string destination) => capture.Records.Where(r => r.Destination == destination);

        await harness.Db.SetReplicaIdentityFullAsync("products");
        try
        {
            await harness.SelfConfigureAsync();
            await harness.StartAsync();

            var productId = await harness.Db.AddProductAsync(await harness.Db.AddCategoryAsync(), "moved_a", tenantId: 1);
            await harness.Db.UpdateProductsAsync("product_sku = 'moved_b'", productId);
            await harness.Db.UpdateProductsAsync("\"TenantId\" = 2", productId);
            await harness.Db.UpdateProductsAsync("\"Price\" = 5", productId);
            await harness.WaitUntilAsync(() => Delivered("products_2").Any());
            await harness.Db.DeleteProductAsync(productId);
            await harness.WaitUntilAsync(() => Delivered("products_2").Any(r => r.IsDeletion));

            Delivered("products_1").Last(r => r.DocumentId == "moved_a").IsDeletion.ShouldBeTrue();
            Delivered("products_1").Last(r => r.DocumentId == "moved_b").IsDeletion.ShouldBeTrue();
            Delivered("products_2").Count(r => r.IsDeletion).ShouldBe(1);
        }
        finally
        {
            await harness.Db.SetReplicaIdentityDefaultAsync("products");
        }
    }

    [Test]
    public async Task Changing_the_primary_key_removes_the_old_document_under_the_default_replica_identity()
    {
        await using var harness = WallabyTestHarness.ForTestModel(pg.ConnectionString).Broadcast().Capture<Product>();
        var capture = harness.AddCaptureSink();
        await harness.SelfConfigureAsync();
        await harness.StartAsync();

        var oldId = await harness.Db.AddProductAsync(await harness.Db.AddCategoryAsync(), "rekeyed");
        var newId = oldId + 1_000_000;
        await harness.Db.UpdateProductsAsync($"\"Id\" = {newId}", oldId);
        await harness.WaitUntilAsync(() => capture.For("products").Any(r => r.DocumentId == newId.ToString()));

        capture.For("products").Last(r => r.DocumentId == oldId.ToString()).IsDeletion.ShouldBeTrue();
        capture.For("products").Last(r => r.DocumentId == newId.ToString()).IsDeletion.ShouldBeFalse();
        await harness.Db.DeleteProductAsync(newId);
    }

    [Test]
    public async Task Keyed_by_without_full_replica_identity_fails_self_config()
    {
        await using var harness = WallabyTestHarness.ForTestModel(pg.ConnectionString);
        harness.AddCaptureSink();
        harness.Map<Product>("capture", destination: null, (_, changes, _) =>
                Task.FromResult<IReadOnlyDictionary<DocumentKey, WallabyDocument?>>(
                    changes.ToDictionary(c => c.Key, _ => (WallabyDocument?)new WallabyDocument())),
            keyedBy: p => p.Sku);

        // With the default replica identity, a delete would target a wrong (PK-named) document: with a
        // default-constructed entity the selector yields ""/0, never null, so only startup can catch it.
        var ex = await Should.ThrowAsync<Wallaby.WallabyConfigurationException>(() => harness.SelfConfigureAsync());

        ex.Message.ShouldContain("REPLICA IDENTITY FULL");
        ex.Message.ShouldContain("KeyedBy");
    }
}
