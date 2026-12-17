using System.Linq.Expressions;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata;
using Microsoft.Extensions.DependencyInjection;
using Wallaby.Abstractions;
using Wallaby.DependencyInjection;
using Wallaby.Model;
using Wallaby.Providers.EntityFrameworkCore.Internal;
using Wallaby.TestModel;

namespace Wallaby.Providers.EntityFrameworkCore.Tests.Unit;

/// <summary>
/// Dependencies declared by key property instead of by navigation, and paths through intermediate
/// tables: how they resolve against the EF model and what they add to the capture model.
/// </summary>
public class KeyAndPathDependencyTests
{
    private static readonly PathDependency ProductToCustomer = new(
        typeof(Product), [],
        [
            new DependencyPathHop(typeof(OrderLine), [nameof(OrderLine.ProductId)], [nameof(OrderLine.OrderId)]),
            new DependencyPathHop(typeof(Order), [nameof(Order.Id)], [nameof(Order.CustomerId)]),
        ]);

    private static IEntityType EntityType<TEntity>()
    {
        using var ctx = TestModelFactory.CreateModelOnlyContext();
        return ctx.Model.FindEntityType(typeof(TEntity))
               ?? throw new InvalidOperationException($"{typeof(TEntity).Name} not in model.");
    }

    private static WallabyModel Build<TPrimary>(params DependencyDeclaration[] declarations)
    {
        using var ctx = TestModelFactory.CreateModelOnlyContext();
        return EfCoreCaptureModelBuilder.Build(ctx.Model, new CaptureSpec
        {
            DeclaredEntities = [typeof(TPrimary)],
            DeclaredDependencies = new Dictionary<Type, IReadOnlyList<DependencyDeclaration>>
            {
                [typeof(TPrimary)] = declarations,
            },
        });
    }

    [Test]
    public void A_key_dependency_reads_the_named_column_and_matches_the_primary_key()
    {
        var resolved = DependencyAnalyzer.Resolve(
            EntityType<Category>(), new KeyColumnDependency(typeof(Product), [nameof(Product.CategoryId)]));

        resolved.Paths.ShouldBeEmpty();
        var resolution = resolved.Bindings.ShouldHaveSingleItem();
        resolution.DependentEntityType.ClrType.ShouldBe(typeof(Product));
        resolution.Lookup.ShouldBe([new DependentLookupColumn("CategoryId", "Id")]);
    }

    [Test]
    public void A_reference_dependency_reads_the_referenced_key_and_matches_the_named_column()
    {
        var resolved = DependencyAnalyzer.Resolve(
            EntityType<Product>(), new ReferenceDependency(typeof(Category), [nameof(Product.CategoryId)]));

        var resolution = resolved.Bindings.ShouldHaveSingleItem();
        resolution.DependentEntityType.ClrType.ShouldBe(typeof(Category));
        resolution.Lookup.ShouldBe([new DependentLookupColumn("Id", "CategoryId")]);
    }

    [Test]
    public void A_path_binds_every_table_it_passes_through()
    {
        var resolved = DependencyAnalyzer.Resolve(EntityType<Customer>(), ProductToCustomer);

        // The start follows both hops; the first hop starts a shorter path of its own.
        resolved.Paths.Count.ShouldBe(2);
        resolved.Paths[0].StartEntityType.ClrType.ShouldBe(typeof(Product));
        resolved.Paths[0].StartColumns.ShouldBe(["Id"]);
        resolved.Paths[0].Hops.Select(h => h.EntityType.ClrType).ShouldBe([typeof(OrderLine), typeof(Order)]);
        resolved.Paths[0].Hops[0].MatchColumns.ShouldBe(["ProductId"]);
        resolved.Paths[0].Hops[0].NextColumns.ShouldBe(["OrderId"]);
        resolved.Paths[1].StartEntityType.ClrType.ShouldBe(typeof(OrderLine));
        resolved.Paths[1].StartColumns.ShouldBe(["OrderId"]);
        resolved.Paths[1].Hops.Select(h => h.EntityType.ClrType).ShouldBe([typeof(Order)]);

        // The last hop holds the primary key directly.
        var last = resolved.Bindings.ShouldHaveSingleItem();
        last.DependentEntityType.ClrType.ShouldBe(typeof(Order));
        last.Lookup.ShouldBe([new DependentLookupColumn("CustomerId", "Id")]);
    }

    [Test]
    public void A_path_can_start_from_a_column_other_than_the_start_key()
    {
        var resolved = DependencyAnalyzer.Resolve(
            EntityType<Order>(),
            new PathDependency(
                typeof(Product), [nameof(Product.Id)],
                [new DependencyPathHop(typeof(OrderLine), [nameof(OrderLine.ProductId)], [nameof(OrderLine.OrderId)])]));

        resolved.Paths.ShouldHaveSingleItem().StartColumns.ShouldBe(["Id"]);
        resolved.Bindings.ShouldHaveSingleItem().Lookup.ShouldBe([new DependentLookupColumn("OrderId", "Id")]);
    }

    [Test]
    public void An_unknown_property_is_rejected()
    {
        Should.Throw<WallabyConfigurationException>(() => DependencyAnalyzer.Resolve(
                EntityType<Category>(), new KeyColumnDependency(typeof(Product), ["Nope"])))
            .Message.ShouldContain("Product.Nope");
    }

    [Test]
    public void A_key_of_a_different_type_is_rejected()
    {
        Should.Throw<WallabyConfigurationException>(() => DependencyAnalyzer.Resolve(
                EntityType<Category>(), new KeyColumnDependency(typeof(Product), [nameof(Product.Name)])))
            .Message.ShouldContain("cannot be matched");
    }

    [Test]
    public void A_key_with_the_wrong_number_of_columns_is_rejected()
    {
        Should.Throw<WallabyConfigurationException>(() => DependencyAnalyzer.Resolve(
                EntityType<Category>(),
                new KeyColumnDependency(typeof(Product), [nameof(Product.CategoryId), nameof(Product.TenantId)])))
            .Message.ShouldContain("one property per key column");
    }

    [Test]
    public void An_entity_outside_the_model_is_rejected()
    {
        Should.Throw<WallabyConfigurationException>(() => DependencyAnalyzer.Resolve(
                EntityType<Category>(), new KeyColumnDependency(typeof(KeyAndPathDependencyTests), ["Id"])))
            .Message.ShouldContain("not part of the DbContext model");
    }

    [Test]
    public void A_path_without_a_hop_is_rejected()
    {
        Should.Throw<WallabyConfigurationException>(() => DependencyAnalyzer.Resolve(
                EntityType<Order>(), new PathDependency(typeof(Product), [], [])))
            .Message.ShouldContain("Through");
    }

    [Test]
    public void A_path_whose_last_hop_does_not_yield_the_primary_key_is_rejected()
    {
        Should.Throw<WallabyConfigurationException>(() => DependencyAnalyzer.Resolve(
                EntityType<Label>(),
                new PathDependency(
                    typeof(Product), [],
                    [new DependencyPathHop(typeof(OrderLine), [nameof(OrderLine.ProductId)], [nameof(OrderLine.UnitPrice)])])))
            .Message.ShouldContain("primary key of 'Label'");
    }

    [Test]
    public void A_key_dependent_only_table_narrows_to_its_key_and_lookup_columns()
    {
        var model = Build<Category>(new KeyColumnDependency(typeof(Product), [nameof(Product.CategoryId)]));

        var products = model.FindByRelation("public", "products")!;
        products.ColumnsNarrowed.ShouldBeTrue();
        products.Columns.Select(c => c.ColumnName).ShouldBe(["Id", "CategoryId"], ignoreOrder: true);
        var binding = model.DependentBindings.ShouldHaveSingleItem();
        binding.PrimaryTable.TableName.ShouldBe("categories");
        // CategoryId is outside the products key, so deletes need full identity to fan out.
        model.FindNonKeyLookupColumns("public", "products").ShouldBe(["CategoryId"]);
    }

    [Test]
    public void A_path_captures_its_start_and_hop_tables()
    {
        var model = Build<Customer>(ProductToCustomer);

        model.DependentPaths.Count.ShouldBe(2);
        model.FindPathsFromStart("public", "products").ShouldHaveSingleItem().Hops.Count.ShouldBe(2);
        model.FindPathsFromStart("sales", "order_lines").ShouldHaveSingleItem().Hops.Count.ShouldBe(1);
        model.FindBindingsForDependent("sales", "orders").ShouldHaveSingleItem();

        // Each is captured only as far as the path reads it.
        model.FindByRelation("public", "products")!.Columns.Select(c => c.ColumnName).ShouldBe(["Id"]);
        model.FindByRelation("sales", "order_lines")!.Columns.Select(c => c.ColumnName)
            .ShouldBe(["OrderId", "LineNumber"], ignoreOrder: true);
        model.FindByRelation("sales", "orders")!.Columns.Select(c => c.ColumnName)
            .ShouldBe(["Id", "CustomerId"], ignoreOrder: true);

        // order_lines.OrderId is a key column; orders.CustomerId is not.
        model.FindNonKeyLookupColumns("sales", "order_lines").ShouldBeEmpty();
        model.FindNonKeyLookupColumns("sales", "orders").ShouldBe(["CustomerId"]);
    }

    [Test]
    public void A_path_hop_also_declared_as_a_key_dependency_binds_once()
    {
        var model = Build<Customer>(
            ProductToCustomer, new KeyColumnDependency(typeof(Order), [nameof(Order.CustomerId)]), ProductToCustomer);

        model.DependentBindings.ShouldHaveSingleItem();
        model.DependentPaths.Count.ShouldBe(2);
    }

    [Test]
    public void Key_selectors_name_properties_shadow_properties_and_composites()
    {
        Names<OrderLine>(l => l.OrderId).ShouldBe(["OrderId"]);
        Names<OrderLine>(l => EF.Property<int>(l, "OrderId")).ShouldBe(["OrderId"]);
        Names<OrderLine>(l => new { l.OrderId, Line = EF.Property<int>(l, "LineNumber") }).ShouldBe(["OrderId", "LineNumber"]);
    }

    [Test]
    public void A_key_selector_that_is_not_a_property_is_rejected()
    {
        Should.Throw<WallabyConfigurationException>(() => Names<OrderLine>(l => l.OrderId + 1));
        Should.Throw<WallabyConfigurationException>(() => Names<Order>(o => o.Customer!.Id));
    }

    [Test]
    public void The_mapping_extensions_declare_key_reference_and_path_dependencies()
    {
        var builder = new WallabyBuilder(new ServiceCollection());
        builder.UseEntityFrameworkCore<AppDbContext>();
        builder.UseConnectionString("Host=localhost;Database=db;Username=u;Password=p");
        builder.AddDelegateSink("sink", (_, _) => Task.FromResult(DeliveryResult.Success))
            .WithMappings(s => s.Map<Order>()
                .ToDestination("orders")
                .UsingTransform((_, _, _) =>
                    Task.FromResult<IReadOnlyDictionary<DocumentKey, WallabyDocument?>>(new Dictionary<DocumentKey, WallabyDocument?>()))
                .DependsOnKey((OrderLine l) => l.OrderId)
                .DependsOnKey<Order, OrderLine>("OrderId")
                .DependsOnReference<Order, Customer>(o => o.CustomerId)
                .DependsOnPath<Order, Category>(p => p
                    .Through<Product>(x => x.CategoryId, x => x.Id)
                    .Through<OrderLine>("ProductId", "OrderId")));

        var declared = builder.Build().AllMappings.Single().DeclaredDependencies;

        declared.Count.ShouldBe(4);
        declared[0].ShouldBeOfType<KeyColumnDependency>().DependentProperties.ShouldBe(["OrderId"]);
        declared[1].ShouldBeOfType<KeyColumnDependency>().DependentType.ShouldBe(typeof(OrderLine));
        var reference = declared[2].ShouldBeOfType<ReferenceDependency>();
        reference.DependentType.ShouldBe(typeof(Customer));
        reference.PrimaryProperties.ShouldBe(["CustomerId"]);
        var path = declared[3].ShouldBeOfType<PathDependency>();
        path.StartType.ShouldBe(typeof(Category));
        path.StartProperties.ShouldBeEmpty();
        path.Hops.Select(h => h.ThroughType).ShouldBe([typeof(Product), typeof(OrderLine)]);
        path.Hops[0].MatchProperties.ShouldBe(["CategoryId"]);
        path.Hops[1].NextProperties.ShouldBe(["OrderId"]);
    }

    private static string[] Names<TEntity>(Expression<Func<TEntity, object?>> key)
        => KeyExpression.PropertyNames(key, "DependsOnKey");
}
