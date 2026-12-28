using Npgsql;
using Wallaby.Internal;
using Wallaby.Internal.Backfill;
using Wallaby.Model;
using Wallaby.TestInfrastructure;

namespace Wallaby.Tests.Integration;

[NotInParallel]
[ClassDataSource<PostgresFixture>(Shared = SharedType.PerTestSession)]
public class KeysetPagerIntegrationTests(PostgresFixture pg)
{
    [Test]
    public async Task Any_array_filter_returns_exactly_the_matching_rows()
    {
        var tenants = Enumerable.Range(0, 30).Select(_ => Guid.NewGuid()).ToArray();
        await PgExec.ExecuteAsync(
            pg.DataSource,
            """
            DROP TABLE IF EXISTS wallaby_filter_single;
            CREATE TABLE wallaby_filter_single (id int PRIMARY KEY, tenant uuid NOT NULL, name text NOT NULL);
            INSERT INTO wallaby_filter_single (id, tenant, name)
            SELECT g, (@tenants)[(g % 30) + 1], 'n' || g FROM generate_series(1, 300) g;
            """,
            CancellationToken.None,
            ("tenants", tenants));

        // 12 present tenants plus 3 absent ones; the pager must return exactly the 12 tenants' rows.
        var lookup = tenants.Take(12).Concat([Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid()])
            .Select(t => new object?[] { t })
            .ToArray();
        var expected = Enumerable.Range(1, 300).Where(g => g % 30 < 12).ToHashSet();

        var filters = KeysetFilter.ForLookup(["tenant"], lookup);
        filters.Count.ShouldBe(1);

        var ids = await ReadAllIdsAsync(Table("wallaby_filter_single", ("tenant", typeof(Guid)), ("name", typeof(string))), filters, chunkSize: 50);

        ids.Count.ShouldBe(expected.Count); // no duplicates across pages
        ids.ToHashSet().SetEquals(expected).ShouldBeTrue();
    }

    [Test]
    public async Task Batched_composite_filters_union_to_the_exact_matching_set()
    {
        await PgExec.ExecuteAsync(
            pg.DataSource,
            """
            DROP TABLE IF EXISTS wallaby_filter_pairs;
            CREATE TABLE wallaby_filter_pairs (id int PRIMARY KEY, a int NOT NULL, b text NOT NULL);
            INSERT INTO wallaby_filter_pairs (id, a, b)
            SELECT g, g % 10, 'b' || (g % 5) FROM generate_series(1, 60) g;
            """,
            CancellationToken.None);

        var pairs = new (int A, string B)[] { (0, "b0"), (1, "b1"), (2, "b2"), (7, "b2"), (9, "b4") };
        var lookup = pairs.Select(p => new object?[] { p.A, p.B }).ToArray();
        var expected = Enumerable.Range(1, 60)
            .Where(g => pairs.Contains((g % 10, "b" + (g % 5))))
            .ToHashSet();

        // Budget 4 with 2 columns => 2 tuples per filter => 3 filters, each scanned separately.
        var filters = KeysetFilter.ForLookup(["a", "b"], lookup, maxParametersPerQuery: 4);
        filters.Count.ShouldBe(3);

        var ids = await ReadAllIdsAsync(Table("wallaby_filter_pairs", ("a", typeof(int)), ("b", typeof(string))), filters, chunkSize: 7);

        ids.Count.ShouldBe(expected.Count); // no duplicates across filters or pages
        ids.ToHashSet().SetEquals(expected).ShouldBeTrue();
    }

    [Test]
    public async Task A_flagged_jsonb_column_is_read_as_utf8_bytes()
    {
        await PgExec.ExecuteAsync(
            pg.DataSource,
            """
            DROP TABLE IF EXISTS wallaby_jsonb_read;
            CREATE TABLE wallaby_jsonb_read (id int PRIMARY KEY, body jsonb, note jsonb);
            INSERT INTO wallaby_jsonb_read (id, body, note)
            VALUES (1, '{"name":"kanga"}', '{"n":1}'), (2, NULL, NULL);
            """,
            CancellationToken.None);

        var id = new CapturedColumn { PropertyName = "Id", ColumnName = "id", ClrType = typeof(int) };
        var table = new CapturedTable
        {
            EntityClrType = typeof(object),
            Schema = "public",
            TableName = "wallaby_jsonb_read",
            Columns =
            [
                id,
                new CapturedColumn
                {
                    PropertyName = "Body", ColumnName = "body", ClrType = typeof(string),
                    ReadMode = ColumnReadMode.Utf8JsonBytes,
                },
                new CapturedColumn { PropertyName = "Note", ColumnName = "note", ClrType = typeof(string) },
            ],
            PrimaryKey = [id],
        };

        await using var connection = await pg.DataSource.OpenConnectionAsync();
        var chunk = await new KeysetPager(table).ReadChunkAsync(connection, null, 10, CancellationToken.None);

        chunk.Rows.Count.ShouldBe(2);
        var first = chunk.Rows[0].NewValues!;
        var bytes = first.Single(c => c.ColumnName == "body").Value.ShouldBeOfType<byte[]>();
        var json = System.Text.Encoding.UTF8.GetString(bytes);
        json.ShouldStartWith("{"); // raw JSON — no jsonb version byte prefix
        json.ShouldContain("kanga");
        // An unflagged jsonb column keeps its default string representation.
        first.Single(c => c.ColumnName == "note").Value.ShouldBeOfType<string>();
        // NULL in a flagged column stays null.
        chunk.Rows[1].NewValues!.Single(c => c.ColumnName == "body").Value.ShouldBeNull();
    }

    private async Task<List<int>> ReadAllIdsAsync(
        CapturedTable table, IReadOnlyList<KeysetFilter?> filters, int chunkSize, NpgsqlDataSource? dataSource = null)
    {
        var ids = new List<int>();
        await using var connection = await (dataSource ?? pg.DataSource).OpenConnectionAsync();
        foreach (var filter in filters)
        {
            var pager = new KeysetPager(table, filter);
            object?[]? cursor = null;
            while (true)
            {
                var chunk = await pager.ReadChunkAsync(connection, cursor, chunkSize, CancellationToken.None);
                foreach (var row in chunk.Rows)
                {
                    ids.Add((int)row.NewValues!.Single(c => c.ColumnName == "id").Value!);
                }
                if (!chunk.HasMore)
                {
                    break;
                }
                cursor = chunk.NextCursor;
            }
        }
        return ids;
    }

    private static CapturedTable Table(string name, params (string Column, Type ClrType)[] extraColumns)
    {
        var id = new CapturedColumn { PropertyName = "Id", ColumnName = "id", ClrType = typeof(int) };
        var columns = new List<CapturedColumn> { id };
        columns.AddRange(extraColumns.Select(c => new CapturedColumn
        {
            PropertyName = c.Column,
            ColumnName = c.Column,
            ClrType = c.ClrType,
        }));

        return new CapturedTable
        {
            EntityClrType = typeof(object),
            Schema = "public",
            TableName = name,
            Columns = columns,
            PrimaryKey = [id],
        };
    }

    // Text-like key types order and compare by their own rules, so a cursor or lookup sent as text would
    // skip rows (citext) or fail (enum). Auto-prepare reuses the statement across pages.
    [Test]
    [Arguments("wallaby_mood", "'sad', 'ok', 'happy', 'a \"b\\c'")]
    [Arguments("citext", "'b', 'A', 'c', 'D'")]
    [Arguments("char(4)", "'b', 'a', 'cc', 'dddd'")]
    [Arguments("varchar(10)", "'b', 'a', 'c,d', '{e}'")]
    public async Task Text_like_keys_page_and_filter_by_the_column_type(string type, string values)
    {
        await PgExec.ExecuteAsync(
            pg.DataSource,
            $$"""
            CREATE EXTENSION IF NOT EXISTS citext;
            DROP TABLE IF EXISTS wallaby_text_keys;
            DROP TYPE IF EXISTS wallaby_mood;
            CREATE TYPE wallaby_mood AS ENUM ('sad', 'ok', 'happy', 'a "b\c');
            CREATE TABLE wallaby_text_keys (k {{type}}, n int, id int, PRIMARY KEY (k, n));
            CREATE UNIQUE INDEX ON wallaby_text_keys (k) WHERE n = 1;
            INSERT INTO wallaby_text_keys (k, n, id)
            SELECT v::{{type}}, n, (i * 10 + n)::int
            FROM unnest(ARRAY[{{values}}]) WITH ORDINALITY AS t(v, i), generate_series(1, 2) n;
            """,
            CancellationToken.None);

        // Created after the types, so the type catalog it loads includes them.
        await using var dataSource = NpgsqlDataSource.Create(
            pg.ConnectionString + ";Max Auto Prepare=20;Auto Prepare Min Usages=1");
        var k = new CapturedColumn { PropertyName = "K", ColumnName = "k", ClrType = typeof(string) };
        var n = new CapturedColumn { PropertyName = "N", ColumnName = "n", ClrType = typeof(int) };
        var id = new CapturedColumn { PropertyName = "Id", ColumnName = "id", ClrType = typeof(int) };
        CapturedTable Keyed(params CapturedColumn[] key) => new()
        {
            EntityClrType = typeof(object), Schema = "public", TableName = "wallaby_text_keys",
            Columns = [k, n, id], PrimaryKey = key,
        };

        var keys = new List<object?[]>();
        await using (var cmd = dataSource.CreateCommand("SELECT k, n FROM wallaby_text_keys"))
        await using (var reader = await cmd.ExecuteReaderAsync())
        {
            while (await reader.ReadAsync())
            {
                keys.Add([reader.GetValue(0), reader.GetInt32(1)]);
            }
        }
        var all = new[] { 11, 12, 21, 22, 31, 32, 41, 42 };
        var firstOfEach = KeysetFilter.ForLookup(["n"], [[1]]);

        (await ReadAllIdsAsync(Keyed(k, n), [null], 1, dataSource)).ShouldBe(all, ignoreOrder: true);
        (await ReadAllIdsAsync(Keyed(k), firstOfEach, 1, dataSource)).ShouldBe([11, 21, 31, 41], ignoreOrder: true);
        (await ReadAllIdsAsync(
            Keyed(k, n), KeysetFilter.ForLookup(["k"], [.. keys.Select(x => new[] { x[0] })]), 3, dataSource))
            .ShouldBe(all, ignoreOrder: true);
        (await ReadAllIdsAsync(Keyed(k, n), KeysetFilter.ForLookup(["k", "n"], keys), 3, dataSource))
            .ShouldBe(all, ignoreOrder: true);
    }
}
