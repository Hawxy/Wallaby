using System.Linq.Expressions;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Logging.Testing;
using Npgsql;
using Testcontainers.PostgreSql;
using Wallaby.Abstractions;
using Wallaby.Providers.EntityFrameworkCore.Internal;
using Wallaby.Internal;
using Wallaby.Internal.SelfConfig;
using Wallaby.Model;
using Wallaby.Providers;
using Wallaby.TestInfrastructure.EntityFrameworkCore;
using Wallaby.TestInfrastructure;
using Wallaby.Testing;
using Wallaby.TestModel;

namespace Wallaby.Providers.EntityFrameworkCore.Tests.Integration;

[NotInParallel]
[ClassDataSource<TestModelPostgresFixture>(Shared = SharedType.PerTestSession)]
public class PublicationColumnListTests(TestModelPostgresFixture pg)
{
    private static WallabyModel BuildTestModel(
        IReadOnlyDictionary<Type, IReadOnlyList<ColumnSelection>>? selections = null,
        IReadOnlySet<Type>? requiresFullReplicaIdentity = null)
    {
        using var ctx = TestModelFactory.CreateModelOnlyContext();
        return EfCoreCaptureModelBuilder.Build(ctx.Model, new CaptureSpec
        {
            DeclaredEntities = [typeof(Category), typeof(Product), typeof(Customer)],
            RequiresFullReplicaIdentity = requiresFullReplicaIdentity ?? new HashSet<Type>(),
            DeclaredColumnSelections = selections ?? new Dictionary<Type, IReadOnlyList<ColumnSelection>>(),
        });
    }

    private static Dictionary<Type, IReadOnlyList<ColumnSelection>> Selection<TEntity>(
        ColumnSelectionMode mode, params string[] propertyNames) => new()
    {
        [typeof(TEntity)] = [new ColumnSelection(mode, propertyNames)],
    };

    private PostgresSelfConfigurator CreateConfigurator(
        WallabyNames names, bool columnLists = true, bool manageTables = true, ILogger? logger = null) =>
        new(pg.DataSource,
            new SelfConfigOptions
            {
                SlotName = names.Slot,
                PublicationName = names.Publication,
                PublicationColumnLists = columnLists,
                ManagePublicationTables = manageTables,
            },
            logger ?? NullLogger.Instance);

    // prattrs is the source of truth: pg_publication_tables.attnames expands whole-table members to
    // all columns and cannot distinguish them from an explicit all-columns list.
    private async Task<Dictionary<string, HashSet<string>?>> ReadPublicationColumnsAsync(string pub)
    {
        var result = new Dictionary<string, HashSet<string>?>();
        await using var conn = new NpgsqlConnection(pg.ConnectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            """
            SELECT c.relname,
                   CASE WHEN pr.prattrs IS NULL THEN NULL
                        ELSE (SELECT array_agg(a.attname::text)
                              FROM pg_attribute a
                              WHERE a.attrelid = pr.prrelid AND a.attnum = ANY (pr.prattrs))
                   END AS columns
            FROM pg_publication p
            JOIN pg_publication_rel pr ON pr.prpubid = p.oid
            JOIN pg_class c ON c.oid = pr.prrelid
            WHERE p.pubname = @p
            """,
            conn);
        cmd.Parameters.AddWithValue("p", pub);
        await using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            result[reader.GetString(0)] = reader.IsDBNull(1)
                ? null
                : new HashSet<string>(reader.GetFieldValue<string[]>(1), StringComparer.Ordinal);
        }
        return result;
    }

    [Test]
    public async Task Only_a_declared_selection_is_published_with_a_column_list()
    {
        await using var names = ReplicationScope.Unique(pg.ConnectionString);
        var model = BuildTestModel(Selection<Product>(ColumnSelectionMode.Exclude, nameof(Product.Description)));

        await CreateConfigurator(names).EnsureConfiguredAsync(model, CancellationToken.None);

        var columns = await ReadPublicationColumnsAsync(names.Publication);
        columns.Count.ShouldBe(3);

        var expectedProduct = model.FindByClrType(typeof(Product))!.Columns.Select(c => c.ColumnName).ToHashSet();
        columns["products"]!.ShouldBe(expectedProduct, ignoreOrder: true);
        columns["products"]!.ShouldNotContain(nameof(Product.Description));

        // The tables nobody narrowed keep every column free to ALTER and DROP.
        columns.Values.Count(c => c is not null).ShouldBe(1);
        columns["categories"].ShouldBeNull();
    }

    [Test]
    public async Task Startup_reports_each_column_listed_table_with_its_filtered_columns()
    {
        await using var names = ReplicationScope.Unique(pg.ConnectionString);
        var model = BuildTestModel(Selection<Product>(ColumnSelectionMode.Exclude, nameof(Product.Description)));

        var log = new FakeLogCollector();
        await CreateConfigurator(names, logger: new FakeLogger(log))
            .EnsureConfiguredAsync(model, CancellationToken.None);

        var reports = log.GetSnapshot().Where(r => r.Message.Contains("filtered at the server")).ToList();
        reports.Count.ShouldBe(1);
        reports[0].Message.ShouldContain("public.products");
        reports[0].Message.ShouldContain("(entity Product)");
        reports[0].Message.ShouldContain(nameof(Product.Description));

        // Reported on every startup, not only when the ensure changed something.
        log.Clear();
        await CreateConfigurator(names, logger: new FakeLogger(log))
            .EnsureConfiguredAsync(model, CancellationToken.None);
        log.GetSnapshot().Count(r => r.Message.Contains("filtered at the server")).ShouldBe(1);
    }

    [Test]
    public async Task A_table_without_a_declared_selection_publishes_whole_rows()
    {
        await using var names = ReplicationScope.Unique(pg.ConnectionString);

        await CreateConfigurator(names).EnsureConfiguredAsync(BuildTestModel(), CancellationToken.None);

        var columns = await ReadPublicationColumnsAsync(names.Publication);
        columns.Count.ShouldBe(3);
        columns.Values.ShouldAllBe(c => c == null);
    }

    [Test]
    public async Task A_dependent_only_table_is_listed_without_a_declaration()
    {
        // Fan-out reads just the lookup key, so a dependent-only table's wire needs are fully
        // determined by its binding and it narrows with no declaration.
        await using var names = ReplicationScope.Unique(pg.ConnectionString);
        using var ctx = TestModelFactory.CreateModelOnlyContext();
        var model = EfCoreCaptureModelBuilder.Build(ctx.Model, new CaptureSpec
        {
            DeclaredEntities = [typeof(Product)],
            DeclaredDependencies = new Dictionary<Type, IReadOnlyList<DependencyDeclaration>>
            {
                [typeof(Product)] = [new NavigationDependency((Expression<Func<Product, Category?>>)(p => p.Category))],
            },
        });

        await CreateConfigurator(names).EnsureConfiguredAsync(model, CancellationToken.None);

        var columns = await ReadPublicationColumnsAsync(names.Publication);
        columns["categories"]!.ShouldBe(["Id"], ignoreOrder: true);
        columns["products"].ShouldBeNull(); // declared, but nothing narrowed it
    }

    [Test]
    public async Task Reconcile_applies_column_lists_to_an_existing_whole_table_publication()
    {
        await using var names = ReplicationScope.Unique(pg.ConnectionString);
        var model = BuildTestModel(Selection<Product>(ColumnSelectionMode.Exclude, nameof(Product.Description)));

        // The upgrade path: a publication created without lists gains them on the next startup.
        await CreateConfigurator(names, columnLists: false).EnsureConfiguredAsync(model, CancellationToken.None);
        (await ReadPublicationColumnsAsync(names.Publication)).Values.ShouldAllBe(c => c == null);

        await CreateConfigurator(names, columnLists: true).EnsureConfiguredAsync(model, CancellationToken.None);
        (await ReadPublicationColumnsAsync(names.Publication))["products"].ShouldNotBeNull();
    }

    [Test]
    public async Task Column_list_drift_is_reconciled()
    {
        await using var names = ReplicationScope.Unique(pg.ConnectionString);

        await CreateConfigurator(names).EnsureConfiguredAsync(
            BuildTestModel(Selection<Product>(ColumnSelectionMode.Exclude, nameof(Product.Price))),
            CancellationToken.None);
        (await ReadPublicationColumnsAsync(names.Publication))["products"]!
            .ShouldContain(nameof(Product.Description));

        var excluded = BuildTestModel(Selection<Product>(ColumnSelectionMode.Exclude, nameof(Product.Description)));
        await CreateConfigurator(names).EnsureConfiguredAsync(excluded, CancellationToken.None);

        var columns = await ReadPublicationColumnsAsync(names.Publication);
        columns.Count.ShouldBe(3); // membership intact
        columns["products"]!.ShouldNotContain(nameof(Product.Description));
    }

    [Test]
    public async Task Consumes_selection_lists_only_named_columns_plus_the_primary_key()
    {
        await using var names = ReplicationScope.Unique(pg.ConnectionString);
        var model = BuildTestModel(Selection<Product>(ColumnSelectionMode.Include, nameof(Product.Name)));

        await CreateConfigurator(names).EnsureConfiguredAsync(model, CancellationToken.None);

        (await ReadPublicationColumnsAsync(names.Publication))["products"]!
            .ShouldBe(["Id", "Name"], ignoreOrder: true);
    }

    [Test]
    public async Task Selections_from_multiple_mappings_union_in_the_publication_list()
    {
        await using var names = ReplicationScope.Unique(pg.ConnectionString);
        var model = BuildTestModel(new Dictionary<Type, IReadOnlyList<ColumnSelection>>
        {
            [typeof(Product)] =
            [
                new ColumnSelection(ColumnSelectionMode.Include, [nameof(Product.Name)]),
                new ColumnSelection(ColumnSelectionMode.Include, [nameof(Product.Price)]),
            ],
        });

        await CreateConfigurator(names).EnsureConfiguredAsync(model, CancellationToken.None);

        (await ReadPublicationColumnsAsync(names.Publication))["products"]!
            .ShouldBe(["Id", "Name", "Price"], ignoreOrder: true);
    }

    [Test]
    public async Task Disabling_the_option_removes_column_lists()
    {
        await using var names = ReplicationScope.Unique(pg.ConnectionString);
        var model = BuildTestModel(Selection<Product>(ColumnSelectionMode.Exclude, nameof(Product.Description)));

        await CreateConfigurator(names, columnLists: true).EnsureConfiguredAsync(model, CancellationToken.None);
        (await ReadPublicationColumnsAsync(names.Publication))["products"].ShouldNotBeNull();

        await CreateConfigurator(names, columnLists: false).EnsureConfiguredAsync(model, CancellationToken.None);

        (await ReadPublicationColumnsAsync(names.Publication)).Values.ShouldAllBe(c => c == null);
    }

    [Test]
    public async Task Replica_identity_full_table_publishes_whole_rows()
    {
        await using var names = ReplicationScope.Unique(pg.ConnectionString);
        var model = BuildTestModel(new Dictionary<Type, IReadOnlyList<ColumnSelection>>
        {
            [typeof(Category)] = [new ColumnSelection(ColumnSelectionMode.Include, [nameof(Category.Name)])],
            [typeof(Product)] = [new ColumnSelection(ColumnSelectionMode.Include, [nameof(Product.Name)])],
        });

        await using var conn = new NpgsqlConnection(pg.ConnectionString);
        await conn.OpenAsync();
        await PgExec.ExecuteAsync(conn, "ALTER TABLE public.categories REPLICA IDENTITY FULL", default);
        try
        {
            var result = await CreateConfigurator(names).EnsureConfiguredAsync(model, CancellationToken.None);

            var columns = await ReadPublicationColumnsAsync(names.Publication);
            columns["categories"].ShouldBeNull();       // demoted: a list cannot cover identity FULL
            columns["products"].ShouldNotBeNull();      // others unaffected
            result.Warnings.ShouldContain(w => w.Contains("categories") && w.Contains("REPLICA IDENTITY FULL"));
        }
        finally
        {
            await PgExec.ExecuteAsync(conn, "ALTER TABLE public.categories REPLICA IDENTITY DEFAULT", default);
        }
    }

    [Test]
    public async Task Requires_full_replica_identity_table_is_never_listed()
    {
        await using var names = ReplicationScope.Unique(pg.ConnectionString);
        // Flagged tables are exempt even while relreplident is still 'd' and even with a declared
        // selection: the user is being told to flip to FULL, and a list would turn that flip into
        // publisher-side DML errors.
        var model = BuildTestModel(
            new Dictionary<Type, IReadOnlyList<ColumnSelection>>
            {
                [typeof(Category)] = [new ColumnSelection(ColumnSelectionMode.Include, [nameof(Category.Name)])],
                [typeof(Product)] = [new ColumnSelection(ColumnSelectionMode.Include, [nameof(Product.Name)])],
            },
            requiresFullReplicaIdentity: new HashSet<Type> { typeof(Product) });

        await CreateConfigurator(names).EnsureConfiguredAsync(model, CancellationToken.None);

        var columns = await ReadPublicationColumnsAsync(names.Publication);
        columns["products"].ShouldBeNull();
        columns["categories"].ShouldNotBeNull();
    }

    private static WallabyModel CategoriesDependingOnProducts()
    {
        using var ctx = TestModelFactory.CreateModelOnlyContext();
        return EfCoreCaptureModelBuilder.Build(ctx.Model, new CaptureSpec
        {
            DeclaredEntities = [typeof(Category)],
            DeclaredDependencies = new Dictionary<Type, IReadOnlyList<DependencyDeclaration>>
            {
                [typeof(Category)] = [new NavigationDependency((Expression<Func<Category, List<Product>>>)(c => c.Products))],
            },
        });
    }

    [Test]
    public async Task A_dependent_read_through_a_non_key_column_is_never_listed_and_warns()
    {
        // products.CategoryId is outside the products key, so a delete carries it only under identity
        // FULL. The table is told to flip, and so must not be listed even while still 'd'.
        await using var names = ReplicationScope.Unique(pg.ConnectionString);

        var result = await CreateConfigurator(names).EnsureConfiguredAsync(
            CategoriesDependingOnProducts(), CancellationToken.None);

        var columns = await ReadPublicationColumnsAsync(names.Publication);
        columns["products"].ShouldBeNull();
        result.Warnings.ShouldContain(w =>
            w.Contains("public.products") && w.Contains(nameof(Product.CategoryId))
            && w.Contains("REPLICA IDENTITY FULL") && w.Contains("DependsOn"));
    }

    [Test]
    public async Task A_non_key_dependent_lookup_stays_a_warning_when_full_identity_is_required()
    {
        await using var names = ReplicationScope.Unique(pg.ConnectionString);
        var configurator = new PostgresSelfConfigurator(
            pg.DataSource,
            new SelfConfigOptions
            {
                SlotName = names.Slot,
                PublicationName = names.Publication,
                RequireFullReplicaIdentity = true,
            },
            NullLogger.Instance);

        var result = await configurator.EnsureConfiguredAsync(CategoriesDependingOnProducts(), CancellationToken.None);

        result.Warnings.ShouldContain(w => w.Contains("public.products") && w.Contains("DependsOn"));
    }

    [Test]
    public async Task A_non_key_dependent_lookup_is_silent_once_the_table_is_full()
    {
        await using var names = ReplicationScope.Unique(pg.ConnectionString);
        await using var conn = new NpgsqlConnection(pg.ConnectionString);
        await conn.OpenAsync();
        await PgExec.ExecuteAsync(conn, "ALTER TABLE public.products REPLICA IDENTITY FULL", default);
        try
        {
            var result = await CreateConfigurator(names).EnsureConfiguredAsync(
                CategoriesDependingOnProducts(), CancellationToken.None);

            result.Warnings.ShouldNotContain(w => w.Contains("DependsOn"));
            (await ReadPublicationColumnsAsync(names.Publication))["products"].ShouldBeNull();
        }
        finally
        {
            await PgExec.ExecuteAsync(conn, "ALTER TABLE public.products REPLICA IDENTITY DEFAULT", default);
        }
    }

    [Test]
    public async Task Manage_publication_tables_false_leaves_the_publication_untouched()
    {
        await using var names = ReplicationScope.Unique(pg.ConnectionString);
        var model = BuildTestModel();

        await using var conn = new NpgsqlConnection(pg.ConnectionString);
        await conn.OpenAsync();
        await PgExec.ExecuteAsync(
            conn, $"CREATE PUBLICATION {PgExec.QuoteIdentifier(names.Publication)} FOR TABLE public.products", default);

        await CreateConfigurator(names, manageTables: false).EnsureConfiguredAsync(model, CancellationToken.None);

        var columns = await ReadPublicationColumnsAsync(names.Publication);
        columns.Count.ShouldBe(1); // membership not reconciled
        columns["products"].ShouldBeNull(); // no list applied
    }

    [Test]
    public async Task For_all_tables_publication_fails_with_guidance()
    {
        await using var names = ReplicationScope.Unique(pg.ConnectionString);
        var model = BuildTestModel();

        await using var conn = new NpgsqlConnection(pg.ConnectionString);
        await conn.OpenAsync();
        await PgExec.ExecuteAsync(
            conn, $"CREATE PUBLICATION {PgExec.QuoteIdentifier(names.Publication)} FOR ALL TABLES", default);

        var ex = await Should.ThrowAsync<WallabyConfigurationException>(
            async () => await CreateConfigurator(names).EnsureConfiguredAsync(model, CancellationToken.None));

        ex.Message.ShouldContain("FOR ALL TABLES");
        ex.Message.ShouldContain("ManagePublicationTables");
    }

    [Test]
    public async Task Scoped_destination_mapping_publishes_whole_rows()
    {
        // Scoped destinations require full old-row values on deletes; the harness (like production
        // ToCaptureSpec) must flag the table so it is never column-listed, even though the declared
        // selection would otherwise narrow it.
        await using var harness = WallabyTestHarness.ForTestModel(pg.ConnectionString)
            .ConsumesAllExcept<Product>(nameof(Product.Description));
        harness.AddCaptureSink();
        harness.Project<Product>("capture", destination: null,
            p => new WallabyDocument { ["name"] = p.Name },
            scopeKey: p => p.TenantId,
            scopedDestination: key => $"t_{key}");
        await harness.SelfConfigureAsync();

        (await ReadPublicationColumnsAsync(harness.Names.Publication))["products"].ShouldBeNull();
    }

    [Test]
    public async Task Excluded_toasted_column_never_arrives_and_does_not_poison_updates()
    {
        // The full stack: ConsumesAllExcept -> publication column list -> stream -> materialize -> sink.
        await using var harness = WallabyTestHarness.ForTestModel(pg.ConnectionString)
            .ConsumesAllExcept<Product>(nameof(Product.Description))
            .Broadcast().Capture<Product>();
        var capture = harness.AddCaptureSink();
        await harness.SelfConfigureAsync();

        // The column is excluded at the wire, not just at materialization.
        (await ReadPublicationColumnsAsync(harness.Names.Publication))["products"]!
            .ShouldNotContain(nameof(Product.Description));

        var categoryId = await harness.Db.AddCategoryAsync();
        var productId = await harness.Db.AddProductAsync(categoryId, "toasty");
        // Incompressible ~128KB payload so the value is TOASTed out-of-line.
        var payload = string.Concat(Enumerable.Range(0, 4096).Select(_ => Guid.NewGuid().ToString("N")));
        await harness.Db.SetProductDescriptionAsync(productId, payload);
        // REPLICA IDENTITY DEFAULT + an unchanged TOASTed column: without the exclusion this UPDATE
        // would be a poison change.
        await harness.Db.UpdateProductNameAsync(productId, "renamed");

        await harness.RunUntilAsync(() => capture.For("products")
            .Any(r => r.Document?.GetValueOrDefault("Name") as string == "renamed"));

        var renamed = capture.For("products")
            .First(r => r.Document?.GetValueOrDefault("Name") as string == "renamed");
        renamed.Document!.ContainsKey(nameof(Product.Description)).ShouldBeFalse();
        capture.For("products").ShouldAllBe(r =>
            r.Document == null || !r.Document.ContainsKey(nameof(Product.Description)));
    }

    [Test]
    public async Task Consumes_selection_limits_the_delivered_record()
    {
        await using var harness = WallabyTestHarness.ForTestModel(pg.ConnectionString)
            .Consumes<Product>(nameof(Product.Name))
            .Broadcast().Capture<Product>();
        var capture = harness.AddCaptureSink();
        await harness.SelfConfigureAsync();

        var categoryId = await harness.Db.AddCategoryAsync();
        await harness.Db.AddProductAsync(categoryId, "only-name");

        await harness.RunUntilAsync(() => capture.For("products")
            .Any(r => r.Document?.GetValueOrDefault("Name") as string == "only-name"));

        var record = capture.For("products")
            .First(r => r.Document?.GetValueOrDefault("Name") as string == "only-name").Document!;
        record.ContainsKey(nameof(Product.Id)).ShouldBeTrue();
        record.ContainsKey(nameof(Product.Price)).ShouldBeFalse();
        record.ContainsKey(nameof(Product.CategoryId)).ShouldBeFalse();
    }

    [Test]
    public async Task Mid_stream_column_list_change_decodes_subsequent_changes()
    {
        // A publication change re-sends the RelationMessage; the assembler must refresh its cached
        // per-relation read plan rather than decode the narrower tuple with the stale layout.
        await using var harness = WallabyTestHarness.ForTestModel(pg.ConnectionString).Broadcast().Capture<Product>();
        var capture = harness.AddCaptureSink();
        await harness.SelfConfigureAsync();

        var categoryId = await harness.Db.AddCategoryAsync();
        await harness.StartAsync();
        try
        {
            await harness.Db.AddProductAsync(categoryId, "before");
            await harness.WaitUntilAsync(() => capture.For("products")
                .Any(r => r.Document?.GetValueOrDefault("Name") as string == "before"));

            await using (var conn = new NpgsqlConnection(pg.ConnectionString))
            {
                await conn.OpenAsync();
                await PgExec.ExecuteAsync(
                    conn,
                    $"""
                     ALTER PUBLICATION {PgExec.QuoteIdentifier(harness.Names.Publication)} SET TABLE
                     public.products ("Id", "TenantId", "Name", "Price", "product_sku", "Status", "Tags", "CategoryId")
                     """,
                    default);
            }

            await harness.Db.AddProductAsync(categoryId, "after");
            await harness.WaitUntilAsync(() => capture.For("products")
                .Any(r => r.Document?.GetValueOrDefault("Name") as string == "after"));

            var after = capture.For("products")
                .First(r => r.Document?.GetValueOrDefault("Name") as string == "after");
            after.Document!.ContainsKey(nameof(Product.Description)).ShouldBeFalse();
        }
        finally
        {
            await harness.StopAsync();
        }
    }

    [Test]
    public async Task Postgres_14_fails_fast_with_version_guidance()
    {
        await using var pg14 = new PostgreSqlBuilder("postgres:14").Build();
        await pg14.StartAsync();
        try
        {
            await using var source = NpgsqlDataSource.Create(pg14.GetConnectionString());
            var configurator = new PostgresSelfConfigurator(
                source, new SelfConfigOptions { SlotName = "x", PublicationName = "y" }, NullLogger.Instance);

            var ex = await Should.ThrowAsync<WallabyConfigurationException>(
                async () => await configurator.EnsureConfiguredAsync(BuildTestModel(), CancellationToken.None));

            ex.Message.ShouldContain("PostgreSQL 15");
        }
        finally
        {
            await pg14.DisposeAsync();
        }
    }
}
