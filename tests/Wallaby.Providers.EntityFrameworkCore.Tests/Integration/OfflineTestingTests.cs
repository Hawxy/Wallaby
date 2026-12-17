using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Wallaby.Abstractions;
using Wallaby.DependencyInjection;
using Wallaby.Providers.EntityFrameworkCore;
using Wallaby.TestInfrastructure;
using Wallaby.TestInfrastructure.EntityFrameworkCore;
using Wallaby.Testing;
using Wallaby.TestModel;

namespace Wallaby.Providers.EntityFrameworkCore.Tests.Integration;

/// <summary>
/// <see cref="WallabyProjection"/> needs no running host: it projects a table through its registered
/// mappings and optionally delivers the result.
/// </summary>
[ClassDataSource<TestModelPostgresFixture>(Shared = SharedType.PerTestSession)]
public class OfflineTestingTests(TestModelPostgresFixture pg)
{
    private TestDatabase Db => new(pg.ConnectionString);

    [Test]
    public async Task ProjectAsync_runs_the_registered_mapping_over_the_table_without_a_host()
    {
        var name = $"projected_{Guid.NewGuid():N}";
        var productId = await Db.AddProductAsync(await Db.AddCategoryAsync(), name);
        await using var provider = Services(new CaptureSink()).BuildServiceProvider();

        var records = await WallabyProjection.ProjectAsync<Product>(provider);

        var record = records.Single(r => r.DocumentId == productId.ToString());
        record.Destination.ShouldBe("products");
        record.IsDeletion.ShouldBeFalse();
        record.Document!["name"].ShouldBe(name);
        record.Metadata.IsBackfill.ShouldBeTrue();
    }

    [Test]
    public async Task DeliverAsync_writes_the_projection_to_the_registered_sink()
    {
        var productId = await Db.AddProductAsync(await Db.AddCategoryAsync(), $"delivered_{Guid.NewGuid():N}");
        var capture = new CaptureSink();
        await using var provider = Services(capture).BuildServiceProvider();

        var delivered = await WallabyProjection.DeliverAsync<Product>(provider);

        delivered.ShouldBeGreaterThan(0);
        capture.LatestByDocumentId("products").ShouldContainKey(productId.ToString());
    }

    [Test]
    public async Task DeliverAsync_fails_when_the_sink_rejects_a_batch()
    {
        await Db.AddProductAsync(await Db.AddCategoryAsync(), $"rejected_{Guid.NewGuid():N}");
        await using var provider = Services(new RejectingSink()).BuildServiceProvider();

        var ex = await Should.ThrowAsync<InvalidOperationException>(
            () => WallabyProjection.DeliverAsync<Product>(provider));

        ex.Message.ShouldContain("'capture'");
        ex.Message.ShouldContain("rejected by rule");
    }

    [Test]
    public async Task Projecting_an_entity_with_no_mapping_fails()
    {
        await using var provider = Services(new CaptureSink()).BuildServiceProvider();

        var ex = await Should.ThrowAsync<InvalidOperationException>(
            () => WallabyProjection.ProjectAsync<Category>(provider));

        ex.Message.ShouldContain("not mapped");
    }

    [Test]
    public async Task Projecting_an_entity_mapped_under_several_sinks_needs_the_sink_name()
    {
        var services = Services(new CaptureSink(), configure: cdc => cdc
            .AddDelegateSink("second", (_, _) => Task.FromResult(DeliveryResult.Success))
            .WithMappings(sink => sink.Map<Product>().ToDestination("other").UsingTransform(TestTransforms.ProductNames)));
        await using var provider = services.BuildServiceProvider();

        var ex = await Should.ThrowAsync<InvalidOperationException>(
            () => WallabyProjection.ProjectAsync<Product>(provider));
        ex.Message.ShouldContain("'second'");

        var records = await WallabyProjection.ProjectAsync<Product>(provider, "second");
        records.ShouldAllBe(r => r.Destination == "other");
    }

    /// <summary>A sink that refuses every batch.</summary>
    private sealed class RejectingSink : ISink
    {
        public string Name => "capture";
        public Task<DeliveryResult> DeliverAsync(SinkBatch batch, CancellationToken ct)
            => Task.FromResult(DeliveryResult.Permanent("rejected by rule"));
    }

    private ServiceCollection Services(ISink replacement, Action<WallabyBuilder>? configure = null)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDbContext<AppDbContext>(o => o.UseNpgsql(pg.ConnectionString));
        services.AddWallaby(cdc =>
        {
            cdc.UseEntityFrameworkCore<AppDbContext>()
                .UseConnectionString(pg.ConnectionString)
                .AddDelegateSink("capture", (_, _) => throw new InvalidOperationException("The replaced sink must never be invoked."))
                .WithMappings(s => s.Map<Product>().ToDestination("products").UsingTransform(TestTransforms.ProductNames));
            configure?.Invoke(cdc);
        });
        services.ReplaceWallabySink("capture", replacement);
        return services;
    }
}
