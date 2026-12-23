using System.Linq.Expressions;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using Testcontainers.PostgreSql;
using Wallaby.Client.Internal;
using Wallaby.DependencyInjection;
using Wallaby.Providers.EntityFrameworkCore.Internal;
using Wallaby.Internal;
using Wallaby.Internal.SelfConfig;
using Wallaby.Model;
using Wallaby.Providers;
using Wallaby.TestInfrastructure.EntityFrameworkCore;
using Wallaby.TestInfrastructure;
using Wallaby.TestModel;

namespace Wallaby.Providers.EntityFrameworkCore.Tests.Integration;

[NotInParallel]
[ClassDataSource<TestModelPostgresFixture>(Shared = SharedType.PerTestSession)]
public class SelfConfigTests(TestModelPostgresFixture pg)
{
    private static WallabyModel BuildTestModel()
    {
        using var ctx = TestModelFactory.CreateModelOnlyContext();
        Expression<Func<Product, List<Label>>> labels = p => p.Labels;
        return EfCoreCaptureModelBuilder.Build(ctx.Model, new CaptureSpec
        {
            DeclaredEntities = [typeof(Category), typeof(Product), typeof(Customer), typeof(Order), typeof(OrderLine), typeof(Label)],
            DeclaredDependencies = new Dictionary<Type, IReadOnlyList<DependencyDeclaration>>
            {
                [typeof(Product)] = [new NavigationDependency(labels)],
            },
        });
    }

    private PostgresSelfConfigurator CreateConfigurator(string slot, string pub) =>
        new(pg.DataSource,
            new SelfConfigOptions { SlotName = slot, PublicationName = pub },
            NullLogger.Instance);

    [Test]
    public async Task Creates_publication_slot_and_state_schema()
    {
        await using var names = ReplicationScope.Unique(pg.ConnectionString);
        var model = BuildTestModel();

        var result = await CreateConfigurator(names.Slot, names.Publication).EnsureConfiguredAsync(model, CancellationToken.None);

        result.PublicationCreated.ShouldBeTrue();
        result.SlotCreated.ShouldBeTrue();
        result.ConsistentPoint.ShouldNotBeNull();

        await using var conn = new NpgsqlConnection(pg.ConnectionString);
        await conn.OpenAsync();

        (await PgExec.ScalarLongAsync(conn,
            "SELECT count(*) FROM pg_publication WHERE pubname = @p", default, ("p", names.Publication))).ShouldBe(1L);

        var plugin = await PgExec.ScalarStringAsync(conn,
            "SELECT plugin FROM pg_replication_slots WHERE slot_name = @s", default, ("s", names.Slot));
        plugin.ShouldBe("pgoutput");

        // 6 declared (categories, products, customers, labels, sales.orders, sales.order_lines) plus
        // the product_labels join table pulled in by the Labels DependsOn.
        (await PgExec.ScalarLongAsync(conn,
            "SELECT count(*) FROM pg_publication_tables WHERE pubname = @p AND schemaname IN ('public', 'sales')",
            default, ("p", names.Publication))).ShouldBe(7L);

        // State tables exist.
        foreach (var table in new[] { "wallaby.backfill_state", "wallaby.slot_registry", "wallaby.fanout_queue" })
        {
            (await PgExec.ScalarStringAsync(conn,
                "SELECT to_regclass(@t)::text", default, ("t", table))).ShouldBe(table);
        }

        // Due-job index on the fan-out queue exists.
        (await PgExec.ScalarLongAsync(conn,
            "SELECT count(*) FROM pg_indexes WHERE schemaname = 'wallaby' AND indexname = 'fanout_queue_next_attempt_idx'",
            default)).ShouldBe(1L);

        // Slot registry row recorded.
        (await PgExec.ScalarLongAsync(conn,
            "SELECT count(*) FROM wallaby.slot_registry WHERE slot_name = @s", default, ("s", names.Slot))).ShouldBe(1L);
    }

    [Test]
    public async Task Re_running_is_idempotent()
    {
        await using var names = ReplicationScope.Unique(pg.ConnectionString);
        var model = BuildTestModel();

        var first = await CreateConfigurator(names.Slot, names.Publication).EnsureConfiguredAsync(model, CancellationToken.None);
        var second = await CreateConfigurator(names.Slot, names.Publication).EnsureConfiguredAsync(model, CancellationToken.None);

        first.PublicationCreated.ShouldBeTrue();
        first.SlotCreated.ShouldBeTrue();
        second.PublicationCreated.ShouldBeFalse();
        second.SlotCreated.ShouldBeFalse();
    }

    [Test]
    public async Task Provisions_external_slot_and_publication_without_consuming_it()
    {
        await using var names = ReplicationScope.Unique(pg.ConnectionString);
        var extSlot = names.Named("elt_slot");
        var extPub = names.Named("elt_pub");
        names.TrackExternal(extSlot, extPub);
        var model = BuildTestModel();

        var configurator = new PostgresSelfConfigurator(
            pg.DataSource,
            new SelfConfigOptions
            {
                SlotName = names.Slot,
                PublicationName = names.Publication,
                ExternalSlots =
                [
                    new ExternalSlotSpec(extSlot, extPub, [("public", "products"), ("public", "customers")]),
                ],
            },
            NullLogger.Instance);

        var result = await configurator.EnsureConfiguredAsync(model, CancellationToken.None);

        result.ExternalSlots.Count.ShouldBe(1);
        result.ExternalSlots[0].SlotCreated.ShouldBeTrue();
        result.ExternalSlots[0].PublicationCreated.ShouldBeTrue();

        await using var conn = new NpgsqlConnection(pg.ConnectionString);
        await conn.OpenAsync();

        // The external publication exists and contains exactly the two declared tables.
        (await PgExec.ScalarLongAsync(conn,
            "SELECT count(*) FROM pg_publication WHERE pubname = @p", default, ("p", extPub))).ShouldBe(1L);
        (await PgExec.ScalarLongAsync(conn,
            "SELECT count(*) FROM pg_publication_tables WHERE pubname = @p", default, ("p", extPub))).ShouldBe(2L);

        // The external slot is pgoutput and NOT active — Wallaby provisions but never consumes it.
        (await PgExec.ScalarStringAsync(conn,
            "SELECT plugin FROM pg_replication_slots WHERE slot_name = @s", default, ("s", extSlot))).ShouldBe("pgoutput");
        (await PgExec.ScalarBoolAsync(conn,
            "SELECT active FROM pg_replication_slots WHERE slot_name = @s", default, ("s", extSlot))).ShouldBeFalse();

        // The registry distinguishes external slots from the primary one.
        (await PgExec.ScalarStringAsync(conn,
            "SELECT kind FROM wallaby.slot_registry WHERE slot_name = @s", default, ("s", extSlot))).ShouldBe("external");
        (await PgExec.ScalarStringAsync(conn,
            "SELECT kind FROM wallaby.slot_registry WHERE slot_name = @s", default, ("s", names.Slot))).ShouldBe("primary");
    }

    [Test]
    public async Task Provision_only_creates_external_slot_without_a_primary()
    {
        await using var names = ReplicationScope.Unique(pg.ConnectionString);
        // Primary names are supplied but must be IGNORED by the provision-only path (proves no primary slot).
        var primarySlot = names.Named("cdc_primary");
        var primaryPub = names.Named("cdc_primary_pub");
        var extSlot = names.Named("elt_slot");
        var extPub = names.Named("elt_pub");
        names.TrackExternal(extSlot, extPub);

        var configurator = new PostgresSelfConfigurator(
            pg.DataSource,
            new SelfConfigOptions
            {
                SlotName = primarySlot,
                PublicationName = primaryPub,
                ExternalSlots = [new ExternalSlotSpec(extSlot, extPub, [("public", "products"), ("public", "customers")])],
            },
            NullLogger.Instance);

        var first = await configurator.EnsureExternalSlotsOnlyAsync(CancellationToken.None);
        first.Count.ShouldBe(1);
        first[0].SlotCreated.ShouldBeTrue();
        first[0].PublicationCreated.ShouldBeTrue();

        await using var conn = new NpgsqlConnection(pg.ConnectionString);
        await conn.OpenAsync();

        // External publication + slot exist; the slot is pgoutput and unconsumed; registry marks it external.
        (await PgExec.ScalarLongAsync(conn,
            "SELECT count(*) FROM pg_publication_tables WHERE pubname = @p", default, ("p", extPub))).ShouldBe(2L);
        (await PgExec.ScalarStringAsync(conn,
            "SELECT plugin FROM pg_replication_slots WHERE slot_name = @s", default, ("s", extSlot))).ShouldBe("pgoutput");
        (await PgExec.ScalarBoolAsync(conn,
            "SELECT active FROM pg_replication_slots WHERE slot_name = @s", default, ("s", extSlot))).ShouldBeFalse();
        (await PgExec.ScalarStringAsync(conn,
            "SELECT kind FROM wallaby.slot_registry WHERE slot_name = @s", default, ("s", extSlot))).ShouldBe("external");

        // The primary slot/publication were NOT created — provision-only never touches them.
        (await PgExec.ScalarLongAsync(conn,
            "SELECT count(*) FROM pg_replication_slots WHERE slot_name = @s", default, ("s", primarySlot))).ShouldBe(0L);
        (await PgExec.ScalarLongAsync(conn,
            "SELECT count(*) FROM pg_publication WHERE pubname = @p", default, ("p", primaryPub))).ShouldBe(0L);

        // Idempotent re-run.
        var second = await configurator.EnsureExternalSlotsOnlyAsync(CancellationToken.None);
        second[0].SlotCreated.ShouldBeFalse();
        second[0].PublicationCreated.ShouldBeFalse();
    }

    [Test]
    public async Task ForAllEntities_provisions_every_model_table_except_the_excluded_ones()
    {
        await using var names = ReplicationScope.Unique(pg.ConnectionString);
        var extSlot = names.Named("elt_slot");
        var extPub = names.Named("elt_pub");
        names.TrackExternal(extSlot, extPub);

        await using var ctx = TestModelFactory.CreateModelOnlyContext();
        var registration = new ExternalSlotRegistration { SlotName = extSlot, PublicationName = extPub, AllEntities = true };
        registration.ExcludedEntityTypes.Add(typeof(Supplier));
        var specs = ExternalSlotResolver.Resolve([registration], [("EntityFrameworkCore", new EfCoreModelProvider(ctx.Model))]);

        var configurator = new PostgresSelfConfigurator(
            pg.DataSource,
            new SelfConfigOptions { SlotName = names.Slot, PublicationName = names.Publication, ExternalSlots = specs },
            NullLogger.Instance);
        var result = await configurator.EnsureExternalSlotsOnlyAsync(CancellationToken.None);
        result[0].PublicationCreated.ShouldBeTrue();

        // Every resolved table exists physically, and the publication holds exactly that set.
        await using var conn = new NpgsqlConnection(pg.ConnectionString);
        await conn.OpenAsync();
        var published = new List<string>();
        await using (var cmd = new NpgsqlCommand(
            "SELECT schemaname || '.' || tablename FROM pg_publication_tables WHERE pubname = @p", conn))
        {
            cmd.Parameters.AddWithValue("p", extPub);
            await using var reader = await cmd.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                published.Add(reader.GetString(0));
            }
        }

        published.ShouldBe(
        [
            "public.categories", "public.products", "public.labels", "public.product_labels", "public.customers",
            "public.supplier_notes", "public.supplier_legal", "sales.orders", "sales.order_lines",
        ], ignoreOrder: true);
    }

    [Test]
    public async Task External_slot_is_idempotent_and_reconciles_tables()
    {
        await using var names = ReplicationScope.Unique(pg.ConnectionString);
        var extSlot = names.Named("elt_slot");
        var extPub = names.Named("elt_pub");
        names.TrackExternal(extSlot, extPub);
        var model = BuildTestModel();

        PostgresSelfConfigurator Make(params (string Schema, string Table)[] tables) => new(
            pg.DataSource,
            new SelfConfigOptions
            {
                SlotName = names.Slot,
                PublicationName = names.Publication,
                ExternalSlots = [new ExternalSlotSpec(extSlot, extPub, tables)],
            },
            NullLogger.Instance);

        var first = await Make(("public", "products"), ("public", "customers"))
            .EnsureConfiguredAsync(model, CancellationToken.None);
        first.ExternalSlots[0].SlotCreated.ShouldBeTrue();
        first.ExternalSlots[0].PublicationCreated.ShouldBeTrue();

        // Re-run with a changed table set: 'customers' dropped, 'categories' added; slot/pub reused.
        var second = await Make(("public", "products"), ("public", "categories"))
            .EnsureConfiguredAsync(model, CancellationToken.None);
        second.ExternalSlots[0].SlotCreated.ShouldBeFalse();
        second.ExternalSlots[0].PublicationCreated.ShouldBeFalse();

        await using var conn = new NpgsqlConnection(pg.ConnectionString);
        await conn.OpenAsync();
        var tables = new List<string>();
        await using (var cmd = new NpgsqlCommand(
            "SELECT tablename FROM pg_publication_tables WHERE pubname = @p", conn))
        {
            cmd.Parameters.AddWithValue("p", extPub);
            await using var reader = await cmd.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                tables.Add(reader.GetString(0));
            }
        }

        tables.Contains("products").ShouldBeTrue();
        tables.Contains("categories").ShouldBeTrue();
        tables.Contains("customers").ShouldBeFalse(); // reconciled away
    }

    [Test]
    public async Task Adopts_a_preexisting_pgoutput_slot_and_records_it()
    {
        await using var names = ReplicationScope.Unique(pg.ConnectionString);
        var extSlot = names.Named("elt_slot");
        var extPub = names.Named("elt_pub");
        names.TrackExternal(extSlot, extPub);
        var model = BuildTestModel();

        // A pgoutput logical slot already exists on the server, created outside Wallaby.
        await using (var seed = new NpgsqlConnection(pg.ConnectionString))
        {
            await seed.OpenAsync();
            await PgExec.ExecuteAsync(
                seed, "SELECT pg_create_logical_replication_slot(@s, 'pgoutput')", default, ("s", extSlot));
        }

        var configurator = new PostgresSelfConfigurator(
            pg.DataSource,
            new SelfConfigOptions
            {
                SlotName = names.Slot,
                PublicationName = names.Publication,
                ExternalSlots = [new ExternalSlotSpec(extSlot, extPub, [("public", "products")])],
            },
            NullLogger.Instance);

        var result = await configurator.EnsureConfiguredAsync(model, CancellationToken.None);

        // Adopted, not recreated...
        result.ExternalSlots[0].SlotCreated.ShouldBeFalse();

        // ...and now recorded in the registry as external.
        await using var conn = new NpgsqlConnection(pg.ConnectionString);
        await conn.OpenAsync();
        (await PgExec.ScalarStringAsync(conn,
            "SELECT kind FROM wallaby.slot_registry WHERE slot_name = @s", default, ("s", extSlot))).ShouldBe("external");
    }

    [Test]
    public async Task Rejects_a_preexisting_slot_with_the_wrong_type()
    {
        await using var names = ReplicationScope.Unique(pg.ConnectionString);
        var extSlot = names.Named("elt_slot");
        var extPub = names.Named("elt_pub");
        names.TrackExternal(extSlot, extPub);
        var model = BuildTestModel();

        // A physical slot squats the declared name — not a pgoutput logical slot.
        await using (var seed = new NpgsqlConnection(pg.ConnectionString))
        {
            await seed.OpenAsync();
            await PgExec.ExecuteAsync(
                seed, "SELECT pg_create_physical_replication_slot(@s)", default, ("s", extSlot));
        }

        var configurator = new PostgresSelfConfigurator(
            pg.DataSource,
            new SelfConfigOptions
            {
                SlotName = names.Slot,
                PublicationName = names.Publication,
                ExternalSlots = [new ExternalSlotSpec(extSlot, extPub, [("public", "products")])],
            },
            NullLogger.Instance);

        await Should.ThrowAsync<WallabyConfigurationException>(
            async () => await configurator.EnsureConfiguredAsync(model, CancellationToken.None));
    }

    [Test]
    public async Task Wrong_wal_level_fails_fast()
    {
        // wal_level=minimal can never decode (replica is auto-raised to logical on PG19, so it is not a
        // reliable negative); minimal requires max_wal_senders=0.
        await using var plain = new PostgreSqlBuilder(PostgresImages.Default)
            .WithCommand("-c", "wal_level=minimal", "-c", "max_wal_senders=0")
            .Build();
        await plain.StartAsync();
        try
        {
            await using var plainSource = NpgsqlDataSource.Create(plain.GetConnectionString());
            var configurator = new PostgresSelfConfigurator(
                plainSource,
                new SelfConfigOptions { SlotName = "x", PublicationName = "y" },
                NullLogger.Instance);

            await Should.ThrowAsync<WallabyConfigurationException>(
                async () => await configurator.EnsureConfiguredAsync(BuildTestModel(), CancellationToken.None));
        }
        finally
        {
            await plain.DisposeAsync();
        }
    }

    [Test]
    public async Task Postgres_19_streams_under_the_default_replica_wal_level()
    {
        // No wal_level flag: the stock image runs with wal_level=replica, which PG19 raises to logical
        // while a logical slot exists. Validation must accept it and the pipeline must stream.
        await using var container = new PostgreSqlBuilder(PostgresImages.Postgres19).Build();
        await container.StartAsync();
        var connectionString = container.GetConnectionString();

        await using (var ctx = new AppDbContext(TestModelFactory.CreateOptions(connectionString)))
        {
            await ctx.Database.EnsureCreatedAsync();
        }

        await using var harness = WallabyTestHarness.ForTestModel(connectionString).Broadcast().Capture<Product>();
        var capture = harness.AddCaptureSink();
        await harness.SelfConfigureAsync();

        var categoryId = await harness.Db.AddCategoryAsync();
        await harness.Db.AddProductsAsync(categoryId, [("pg19", 0)]);
        await harness.RunUntilAsync(() => capture.For("products").Any(r => r.Document is not null));

        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();
        (await PgExec.ScalarStringAsync(conn, "SHOW wal_level", default)).ShouldBe("replica");
        (await PgExec.ScalarStringAsync(conn, "SHOW effective_wal_level", default)).ShouldBe("logical");
    }

    [Test]
    public async Task Rejects_a_slot_that_belongs_to_another_database()
    {
        await using var names = ReplicationScope.Unique(pg.ConnectionString);
        var other = names.Named("other_db");
        await PgExec.ExecuteAsync(pg.DataSource, $"CREATE DATABASE {PgExec.QuoteIdentifier(other)}", default);
        var otherConnectionString = new NpgsqlConnectionStringBuilder(pg.ConnectionString)
        {
            Database = other, Pooling = false,
        }.ConnectionString;
        try
        {
            await using (var conn = new NpgsqlConnection(otherConnectionString))
            {
                await conn.OpenAsync();
                await PgExec.ExecuteAsync(
                    conn, "SELECT pg_create_logical_replication_slot(@s, 'pgoutput')", default, ("s", names.Slot));
            }

            var ex = await Should.ThrowAsync<WallabyConfigurationException>(
                () => CreateConfigurator(names.Slot, names.Publication)
                    .EnsureConfiguredAsync(BuildTestModel(), CancellationToken.None));
            ex.Message.ShouldContain(other);

            // A suspension drops what this list reports as present, so the other database's slot must not be.
            await PgExec.ExecuteAsync(
                pg.DataSource, "INSERT INTO wallaby.slot_registry (slot_name, publication) VALUES (@s, @p)", default,
                ("s", names.Slot), ("p", names.Publication));
            (await ControlOperations.ListManagedSlotsAsync(pg.DataSource, default))
                .Single(s => s.SlotName == names.Slot).ExistsOnServer.ShouldBeFalse();
        }
        finally
        {
            await PgExec.ExecuteAsync(
                pg.DataSource, "DELETE FROM wallaby.slot_registry WHERE slot_name = @s", default, ("s", names.Slot));
            await using (var conn = new NpgsqlConnection(otherConnectionString))
            {
                await conn.OpenAsync();
                await PgExec.ExecuteAsync(conn, "SELECT pg_drop_replication_slot(@s)", default, ("s", names.Slot));
            }
            await PgExec.ExecuteAsync(pg.DataSource, $"DROP DATABASE {PgExec.QuoteIdentifier(other)}", default);
        }
    }
}
