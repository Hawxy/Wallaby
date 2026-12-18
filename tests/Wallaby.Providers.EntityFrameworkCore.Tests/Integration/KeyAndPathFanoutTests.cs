using Wallaby.Abstractions;
using Wallaby.Providers;
using Wallaby.TestInfrastructure;
using Wallaby.TestInfrastructure.EntityFrameworkCore;
using Wallaby.TestModel;

namespace Wallaby.Providers.EntityFrameworkCore.Tests.Integration;

/// <summary>
/// Fan-out for dependencies declared by key property and for paths through intermediate tables. Each
/// primary row is seeded before self-config, so it can only reach the sink through the fan-out.
/// </summary>
[NotInParallel]
[ClassDataSource<TestModelPostgresFixture>(Shared = SharedType.PerTestSession)]
public class KeyAndPathFanoutTests(TestModelPostgresFixture pg)
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(60);

    private static readonly DependencyPathHop ThroughOrderLines =
        new(typeof(OrderLine), [nameof(OrderLine.ProductId)], [nameof(OrderLine.OrderId)]);

    private static readonly PathDependency ProductToOrder = new(typeof(Product), [], [ThroughOrderLines]);

    private static readonly PathDependency ProductToCustomer = new(
        typeof(Product), [],
        [ThroughOrderLines, new DependencyPathHop(typeof(Order), [nameof(Order.Id)], [nameof(Order.CustomerId)])]);

    [Test]
    public async Task A_key_dependency_re_emits_the_entity_whose_key_the_changed_row_holds()
    {
        await using var harness = WallabyTestHarness.ForTestModel(pg.ConnectionString);
        var capture = harness.AddCaptureSink();
        harness.Project<Category>("capture", destination: null, c => new WallabyDocument { ["name"] = c.Name });
        harness.DependsOn<Category>(new KeyColumnDependency(typeof(Product), [nameof(Product.CategoryId)]));

        var category = await harness.Db.AddCategoryAsync("Parent");

        await harness.SelfConfigureAsync();
        await harness.StartAsync();
        try
        {
            await harness.Db.AddProductAsync(category, "arrival");

            await harness.WaitUntilAsync(
                () => capture.For("categories").Any(r => r.DocumentId == category.ToString()), Timeout);
        }
        finally
        {
            await harness.StopAsync();
        }
    }

    [Test]
    public async Task A_reference_dependency_re_emits_the_entities_referencing_the_changed_row()
    {
        await using var harness = WallabyTestHarness.ForTestModel(pg.ConnectionString);
        var capture = harness.AddCaptureSink();
        harness.Project<Product>("capture", destination: null, p => new WallabyDocument { ["name"] = p.Name });
        harness.DependsOn<Product>(new ReferenceDependency(typeof(Category), [nameof(Product.CategoryId)]));

        var category = await harness.Db.AddCategoryAsync("Referenced");
        var other = await harness.Db.AddCategoryAsync("Other");
        var p1 = await harness.Db.AddProductAsync(category, "ref1");
        var p2 = await harness.Db.AddProductAsync(category, "ref2");
        var unrelated = await harness.Db.AddProductAsync(other, "ref3");

        await harness.SelfConfigureAsync();
        await harness.StartAsync();
        try
        {
            await harness.Db.SetCategoryNameAsync(category, "Renamed");

            await harness.WaitUntilAsync(
                () => capture.For("products").Select(r => r.DocumentId).Distinct().Count() >= 2, Timeout);
        }
        finally
        {
            await harness.StopAsync();
        }

        capture.For("products").Select(r => r.DocumentId).Distinct()
            .ShouldBe([p1.ToString(), p2.ToString()], ignoreOrder: true);
        capture.For("products").ShouldNotContain(r => r.DocumentId == unrelated.ToString());
    }

    [Test]
    public async Task A_path_re_emits_the_entities_reached_through_an_intermediate_table()
    {
        await using var harness = WallabyTestHarness.ForTestModel(pg.ConnectionString);
        var capture = harness.AddCaptureSink();
        harness.Project<Order>("capture", destination: null, o => new WallabyDocument { ["customer"] = o.CustomerId });
        harness.DependsOn<Order>(ProductToOrder);

        var category = await harness.Db.AddCategoryAsync("PathCat");
        var product = await harness.Db.AddProductAsync(category, "on-two-orders");
        var bystander = await harness.Db.AddProductAsync(category, "on-one-order");
        var (first, _) = await harness.Db.AddOrderForProductsAsync("path-a", product);
        var (second, _) = await harness.Db.AddOrderForProductsAsync("path-b", bystander, product);
        var (untouched, _) = await harness.Db.AddOrderForProductsAsync("path-c", bystander);

        await harness.SelfConfigureAsync();
        await harness.StartAsync();
        try
        {
            await harness.Db.UpdateProductNameAsync(product, "renamed");

            await harness.WaitUntilAsync(
                () => capture.For("orders").Select(r => r.DocumentId).Distinct().Count() >= 2, Timeout);
        }
        finally
        {
            await harness.StopAsync();
        }

        capture.For("orders").Select(r => r.DocumentId).Distinct()
            .ShouldBe([first.ToString(), second.ToString()], ignoreOrder: true);
        capture.For("orders").ShouldNotContain(r => r.DocumentId == untouched.ToString());
    }

    [Test]
    public async Task A_path_follows_two_hops()
    {
        await using var harness = WallabyTestHarness.ForTestModel(pg.ConnectionString);
        var capture = harness.AddCaptureSink();
        harness.Project<Customer>("capture", destination: null, c => new WallabyDocument { ["name"] = c.Name });
        harness.DependsOn<Customer>(ProductToCustomer);

        var category = await harness.Db.AddCategoryAsync("TwoHopCat");
        var product = await harness.Db.AddProductAsync(category, "two-hop");
        var other = await harness.Db.AddProductAsync(category, "two-hop-other");
        var (_, buyer) = await harness.Db.AddOrderForProductsAsync("two-hop-buyer", product);
        var (_, stranger) = await harness.Db.AddOrderForProductsAsync("two-hop-stranger", other);

        await harness.SelfConfigureAsync();
        await harness.StartAsync();
        try
        {
            await harness.Db.UpdateProductNameAsync(product, "two-hop-renamed");

            await harness.WaitUntilAsync(
                () => capture.For("customers").Any(r => r.DocumentId == buyer.ToString()), Timeout);
        }
        finally
        {
            await harness.StopAsync();
        }

        capture.For("customers").ShouldNotContain(r => r.DocumentId == stranger.ToString());
    }

    [Test]
    public async Task Removing_an_intermediate_row_re_emits_the_entity_it_led_to()
    {
        await using var harness = WallabyTestHarness.ForTestModel(pg.ConnectionString);
        var capture = harness.AddCaptureSink();
        harness.Project<Order>("capture", destination: null, o => new WallabyDocument { ["customer"] = o.CustomerId });
        harness.DependsOn<Order>(ProductToOrder);

        var category = await harness.Db.AddCategoryAsync("SuffixCat");
        var product = await harness.Db.AddProductAsync(category, "suffix");
        var (order, _) = await harness.Db.AddOrderForProductsAsync("suffix", product);

        await harness.SelfConfigureAsync();
        await harness.StartAsync();
        try
        {
            // No product changes: only the order line's own binding can reach the order.
            await harness.Db.DeleteOrderLineAsync(order, lineNumber: 1);

            await harness.WaitUntilAsync(
                () => capture.For("orders").Any(r => r.DocumentId == order.ToString()), Timeout);
        }
        finally
        {
            await harness.StopAsync();
        }
    }

    [Test]
    public async Task A_start_row_removed_together_with_its_intermediate_rows_still_fans_out()
    {
        await using var harness = WallabyTestHarness.ForTestModel(pg.ConnectionString);
        var capture = harness.AddCaptureSink();
        harness.Project<Order>("capture", destination: null, o => new WallabyDocument { ["customer"] = o.CustomerId });
        harness.DependsOn<Order>(ProductToOrder);

        var category = await harness.Db.AddCategoryAsync("CascadeCat");
        var product = await harness.Db.AddProductAsync(category, "cascade");
        var (order, _) = await harness.Db.AddOrderForProductsAsync("cascade", product);

        await harness.SelfConfigureAsync();
        await harness.StartAsync();
        try
        {
            // By the time the path runs the lines are gone, so the deleted product leads nowhere; the
            // deleted lines carry the order id themselves.
            await harness.Db.DeleteProductWithItsOrderLinesAsync(product);

            await harness.WaitUntilAsync(
                () => capture.For("orders").Any(r => r.DocumentId == order.ToString()), Timeout);
        }
        finally
        {
            await harness.StopAsync();
        }
    }

    [Test]
    public async Task A_wide_path_is_followed_in_pages_and_offloaded_in_chunk_jobs()
    {
        await using var harness = WallabyTestHarness.ForTestModel(pg.ConnectionString);
        harness.FanoutChunkSize = 2;
        var capture = harness.AddCaptureSink();
        harness.Project<Order>("capture", destination: null, o => new WallabyDocument { ["customer"] = o.CustomerId });
        harness.DependsOn<Order>(ProductToOrder);

        var category = await harness.Db.AddCategoryAsync("WideCat");
        var product = await harness.Db.AddProductAsync(category, "wide");
        var orders = new List<int>();
        for (var i = 0; i < 5; i++)
        {
            orders.Add((await harness.Db.AddOrderForProductsAsync($"wide-{i}", product)).OrderId);
        }

        await harness.SelfConfigureAsync();
        await harness.ClearFanoutQueueAsync();

        await harness.StartAsync();
        try
        {
            // One start key reaches five orders: read in hop pages of two, and offloaded as primary-key
            // jobs of 2 + 2 + 1 with no inline page.
            await harness.Db.UpdateProductNameAsync(product, "wide-renamed");
            await harness.WaitUntilAsync(async () => await harness.PendingFanoutJobCountAsync() == 3, Timeout);
            capture.For("orders").ShouldBeEmpty();

            (await harness.DrainFanoutAsync()).ShouldBe(3);
            await harness.WaitUntilAsync(
                () => capture.For("orders").Select(r => r.DocumentId).Distinct().Count() >= 5, Timeout);
        }
        finally
        {
            await harness.StopAsync();
        }

        capture.For("orders").Select(r => r.DocumentId).Distinct()
            .ShouldBe(orders.Select(o => o.ToString()), ignoreOrder: true);
    }
}
