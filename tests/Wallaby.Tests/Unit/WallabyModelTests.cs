using Wallaby.Model;

namespace Wallaby.Tests.Unit;

public class WallabyModelTests
{
    [Test]
    public void A_lookup_through_the_dependents_primary_key_needs_no_full_identity()
    {
        var products = Table("products", ["id"], "id", "category_id");
        var categories = Table("categories", ["id"], "id");
        var model = new WallabyModel(
            [products, categories],
            [Binding(primary: products, dependent: categories, ("id", "category_id"))]);

        model.FindNonKeyLookupColumns("public", "categories").ShouldBeEmpty();
        model.FindNonKeyLookupColumns("public", "products").ShouldBeEmpty();
    }

    [Test]
    public void A_lookup_inside_a_composite_key_needs_no_full_identity()
    {
        var products = Table("products", ["id"], "id");
        var join = Table("product_labels", ["product_id", "label_id"], "product_id", "label_id");
        var model = new WallabyModel(
            [products, join],
            [Binding(primary: products, dependent: join, ("product_id", "id"))]);

        model.FindNonKeyLookupColumns("public", "product_labels").ShouldBeEmpty();
    }

    [Test]
    public void A_lookup_outside_the_dependents_primary_key_is_reported()
    {
        var categories = Table("categories", ["id"], "id");
        var products = Table("products", ["id"], "id", "category_id");
        var model = new WallabyModel(
            [categories, products],
            [Binding(primary: categories, dependent: products, ("category_id", "id"))]);

        model.FindNonKeyLookupColumns("public", "products").ShouldBe(["category_id"]);
    }

    [Test]
    public void Non_key_lookup_columns_are_collected_once_across_bindings()
    {
        var categories = Table("categories", ["id"], "id");
        var suppliers = Table("suppliers", ["id"], "id");
        var products = Table("products", ["id"], "id", "category_id", "supplier_id");
        var model = new WallabyModel(
            [categories, suppliers, products],
            [
                Binding(primary: categories, dependent: products, ("category_id", "id")),
                Binding(primary: suppliers, dependent: products, ("supplier_id", "id")),
                Binding(primary: categories, dependent: products, ("category_id", "id")),
            ]);

        model.FindNonKeyLookupColumns("public", "products").ShouldBe(["category_id", "supplier_id"]);
    }

    [Test]
    public void An_uncaptured_table_has_no_non_key_lookup_columns()
    {
        var model = new WallabyModel([Table("products", ["id"], "id")]);

        model.FindNonKeyLookupColumns("public", "missing").ShouldBeEmpty();
    }

    [Test]
    public void A_path_start_column_outside_the_key_is_reported()
    {
        var customers = Table("customers", ["id"], "id");
        var orders = Table("orders", ["id"], "id", "customer_id");
        var notes = Table("notes", ["id"], "id", "order_id");
        var model = new WallabyModel(
            [customers, orders, notes],
            [],
            dependentPaths:
            [
                new DependentPathBinding
                {
                    PrimaryTable = customers,
                    StartTable = notes,
                    StartColumns = ["order_id"],
                    Hops = [new DependentPathHop(orders, ["id"], ["customer_id"])],
                },
            ]);

        model.HasFanout.ShouldBeTrue();
        model.FindPathsFromStart("public", "notes").ShouldHaveSingleItem();
        model.FindPathsFromStart("public", "orders").ShouldBeEmpty();
        model.FindNonKeyLookupColumns("public", "notes").ShouldBe(["order_id"]);
        // A hop is only queried here; what it needs as a fan-out source comes from its own binding.
        model.FindNonKeyLookupColumns("public", "orders").ShouldBeEmpty();
    }

    [Test]
    public void A_model_without_bindings_or_paths_has_no_fanout()
    {
        new WallabyModel([Table("products", ["id"], "id")]).HasFanout.ShouldBeFalse();
    }

    private static DependentBinding Binding(
        CapturedTable primary, CapturedTable dependent, params (string Dependent, string Primary)[] lookup) => new()
    {
        PrimaryTable = primary,
        DependentTable = dependent,
        Lookup = [.. lookup.Select(l => new DependentLookupColumn(l.Dependent, l.Primary))],
    };

    private static CapturedTable Table(string name, string[] primaryKey, params string[] columnNames)
    {
        var columns = columnNames
            .Select(c => new CapturedColumn { PropertyName = c, ColumnName = c, ClrType = typeof(int) })
            .ToList();
        return new CapturedTable
        {
            EntityClrType = typeof(object),
            Schema = "public",
            TableName = name,
            Columns = columns,
            PrimaryKey = [.. primaryKey.Select(k => columns.Single(c => c.ColumnName == k))],
        };
    }
}
