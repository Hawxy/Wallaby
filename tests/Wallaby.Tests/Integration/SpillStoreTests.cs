using Npgsql;
using NpgsqlTypes;
using Wallaby.Abstractions;
using Wallaby.Internal;
using Wallaby.Internal.Replication;
using Wallaby.Internal.State;
using Wallaby.Model;
using Wallaby.TestInfrastructure;

namespace Wallaby.Tests.Integration;

/// <summary>
/// <see cref="PostgresUnloggedTableSpill"/> round-trip against a real database: append (across multiple COPY
/// flushes), read back in order, discard, clear. Uses a unique slot name to stay isolated in the shared DB.
/// </summary>
[NotInParallel]
[ClassDataSource<PostgresFixture>(Shared = SharedType.PerTestSession)]
public class SpillStoreTests(PostgresFixture pg)
{
    private static RawChange Change(int id) => new()
    {
        RelationId = 1,
        Schema = "public",
        TableName = "products",
        Action = ChangeAction.Insert,
        NewValues = [new RawColumn { ColumnName = "id", Value = id }, new RawColumn { ColumnName = "name", Value = $"p{id}" }],
    };

    private static async Task<List<RawChange>> ReadAllAsync(ITransactionSpill spill, uint xid)
    {
        var read = new List<RawChange>();
        await foreach (var c in spill.ReadAsync(xid, CancellationToken.None))
        {
            read.Add(c);
        }
        return read;
    }

    private async Task<PostgresUnloggedTableSpill> CreateSpillAsync()
        => (await CreateNamedSpillAsync()).Spill;

    private async Task<(PostgresUnloggedTableSpill Spill, string Slot)> CreateNamedSpillAsync()
    {
        await using (var conn = await pg.DataSource.OpenConnectionAsync())
        {
            await new StateSchemaBootstrapper().EnsureAsync(conn, CancellationToken.None);
        }
        var slot = "spilltest_" + Guid.NewGuid().ToString("N");
        return (new PostgresUnloggedTableSpill(pg.DataSource, slot), slot);
    }

    [Test]
    public async Task Unlogged_table_spill_round_trips_and_clears()
    {
        var spill = await CreateSpillAsync();
        try
        {
            const int n = 1200; // > FlushThreshold (500) so multiple COPY flushes occur
            for (var i = 0; i < n; i++)
            {
                await spill.AppendAsync(7, 7, Change(i), CancellationToken.None);
            }

            var read = await ReadAllAsync(spill, 7);
            read.Count.ShouldBe(n);
            ((int)read[0].NewValues[0].Value!).ShouldBe(0);
            ((int)read[^1].NewValues[0].Value!).ShouldBe(n - 1);
            read[500].NewValues[1].Value.ShouldBe("p500"); // ordering preserved across flushes

            await spill.DiscardAsync(7, CancellationToken.None);
            (await ReadAllAsync(spill, 7)).Count.ShouldBe(0);
        }
        finally
        {
            await spill.ClearAsync(CancellationToken.None);
            await spill.DisposeAsync();
        }
    }

    [Test]
    public async Task Subtransaction_discard_deletes_flushed_rows_from_first_appearance()
    {
        var spill = await CreateSpillAsync();
        try
        {
            // 600 toplevel + 600 subtransaction changes: both sides cross the 500 FlushThreshold.
            for (var i = 0; i < 600; i++)
            {
                await spill.AppendAsync(7, 7, Change(i), CancellationToken.None);
            }
            for (var i = 600; i < 1200; i++)
            {
                await spill.AppendAsync(7, 100, Change(i), CancellationToken.None);
            }

            await spill.DiscardSubtransactionAsync(7, 100, CancellationToken.None);

            var read = await ReadAllAsync(spill, 7);
            read.Count.ShouldBe(600);
            ((int)read[^1].NewValues[0].Value!).ShouldBe(599);
        }
        finally
        {
            await spill.ClearAsync(CancellationToken.None);
            await spill.DisposeAsync();
        }
    }

    [Test]
    public async Task Subtransaction_discard_covering_flushed_and_pending_rows()
    {
        var spill = await CreateSpillAsync();
        try
        {
            // 499 toplevel + 1 subtransaction change hit the threshold together, so the subxid's first
            // change is flushed; 3 more stay pending. The delete must clear the pending tail too.
            for (var i = 0; i < 499; i++)
            {
                await spill.AppendAsync(7, 7, Change(i), CancellationToken.None);
            }
            for (var i = 499; i < 503; i++)
            {
                await spill.AppendAsync(7, 100, Change(i), CancellationToken.None);
            }

            await spill.DiscardSubtransactionAsync(7, 100, CancellationToken.None);

            (await ReadAllAsync(spill, 7)).Count.ShouldBe(499);
        }
        finally
        {
            await spill.ClearAsync(CancellationToken.None);
            await spill.DisposeAsync();
        }
    }

    [Test]
    public async Task Subtransaction_discard_of_pending_only_rows()
    {
        var spill = await CreateSpillAsync();
        try
        {
            await spill.AppendAsync(7, 7, Change(0), CancellationToken.None);
            await spill.AppendAsync(7, 7, Change(1), CancellationToken.None);
            await spill.AppendAsync(7, 7, Change(2), CancellationToken.None);
            await spill.AppendAsync(7, 100, Change(3), CancellationToken.None);
            await spill.AppendAsync(7, 100, Change(4), CancellationToken.None);

            await spill.DiscardSubtransactionAsync(7, 100, CancellationToken.None);

            (await ReadAllAsync(spill, 7)).Count.ShouldBe(3);
        }
        finally
        {
            await spill.ClearAsync(CancellationToken.None);
            await spill.DisposeAsync();
        }
    }

    [Test]
    public async Task Read_back_fails_loudly_when_rows_were_deleted_externally()
    {
        var (spill, slot) = await CreateNamedSpillAsync();
        try
        {
            // 500 rows flush at the threshold; 100 stay pending.
            for (var i = 0; i < 600; i++)
            {
                await spill.AppendAsync(7, 7, Change(i), CancellationToken.None);
            }

            // What another node's ClearAsync does during a split-brain takeover: delete flushed rows
            // behind the live spill's back.
            await using (var conn = await pg.DataSource.OpenConnectionAsync())
            {
                await using var cmd = new NpgsqlCommand(
                    "DELETE FROM wallaby.stream_buffer WHERE slot_name = @s AND seq < 100", conn);
                cmd.Parameters.AddWithValue("s", slot);
                await cmd.ExecuteNonQueryAsync();
            }

            var ex = await Should.ThrowAsync<InvalidOperationException>(() => ReadAllAsync(spill, 7));
            ex.Message.ShouldContain("500 of 600");
        }
        finally
        {
            await spill.ClearAsync(CancellationToken.None);
            await spill.DisposeAsync();
        }
    }

    [Test]
    public async Task Subtransaction_discard_noop_and_later_appends_survive()
    {
        var spill = await CreateSpillAsync();
        try
        {
            await spill.AppendAsync(7, 7, Change(0), CancellationToken.None);
            await spill.AppendAsync(7, 100, Change(1), CancellationToken.None);

            await spill.DiscardSubtransactionAsync(7, 999, CancellationToken.None);  // unseen subxid
            (await ReadAllAsync(spill, 7)).Count.ShouldBe(2);

            await spill.DiscardSubtransactionAsync(7, 100, CancellationToken.None);
            await spill.AppendAsync(7, 7, Change(2), CancellationToken.None);        // post-rollback change

            var read = await ReadAllAsync(spill, 7);
            read.Count.ShouldBe(2);
            ((int)read[^1].NewValues[0].Value!).ShouldBe(2);
        }
        finally
        {
            await spill.ClearAsync(CancellationToken.None);
            await spill.DisposeAsync();
        }
    }

    // Every value the wire decoder can produce must survive a spill, compared by asking the server.
    [Test]
    [Arguments("int4range", "[1,5)")]
    [Arguments("int4range", "empty")]
    [Arguments("int8range", "(,9)")]
    [Arguments("numrange", "[1.5,2.5]")]
    [Arguments("tsrange", "[2024-01-01 01:02:03.123456,)")]
    [Arguments("tstzrange", "(2024-01-01 01:02:03+00,2025-01-01 00:00:00+00]")]
    [Arguments("daterange", "[2024-01-01,2024-02-01)")]
    [Arguments("int4multirange", "{[1,3),[5,8)}")]
    [Arguments("datemultirange", "{}")]
    [Arguments("tstzrange[]", "{NULL,\"[2024-01-01 00:00:00+00,)\"}")]
    [Arguments("tsvector", "'a':1A,3 'it''s':2B 'pl\\\\ain'")]
    [Arguments("tsquery", "'a' & !( 'b':* | 'c':AB ) <2> 'it''s'")]
    [Arguments("tsvector", "")]
    [Arguments("tsvector", "'a b':1 'c:d':2,3C '\\\\\\\\x'")]
    [Arguments("tsquery", "")]
    [Arguments("tsquery", "'a b' & 'c:d':* & '\\\\x' & !!'z'")]
    [Arguments("tsquery", "'a' <-> ('b' | 'c') & 'd'")]
    [Arguments("cidr", "10.0.0.0/8")]
    [Arguments("cidr", "2001:db8::/32")]
    [Arguments("cidr[]", "{10.0.0.0/8,NULL}")]
    [Arguments("inet", "192.168.1.10")]
    [Arguments("macaddr", "08:00:2b:01:02:03")]
    [Arguments("macaddr[]", "{08:00:2b:01:02:03}")]
    [Arguments("int4[]", "{{1,2,3},{4,5,6}}")]
    [Arguments("int4[]", "{{1,NULL},{4,5}}")]
    [Arguments("text[]", "{{{a,NULL},{\"c,d\",e}}}")]
    [Arguments("timestamptz[]", "{{\"2024-01-01 00:00:00+00\"}}")]
    [Arguments("bytea[]", "{\"\\\\x0102\",NULL}")]
    [Arguments("varbit[]", "{101,0}")]
    [Arguments("varbit", "10110")]
    [Arguments("point", "(1.5,-2)")]
    [Arguments("line", "{1,2,3}")]
    [Arguments("lseg", "[(1,2),(3,4)]")]
    [Arguments("box", "(3,4),(1,2)")]
    [Arguments("path", "[(1,2),(3,4)]")]
    [Arguments("path", "((1,2),(3,4))")]
    [Arguments("polygon", "((1,2),(3,4),(5,0))")]
    [Arguments("circle", "<(1,2),3>")]
    [Arguments("point[]", "{\"(1,2)\",\"(3,4)\"}")]
    [Arguments("hstore", "\"a\"=>\"1\", \"b\"=>NULL")]
    [Arguments("pg_lsn", "16/B374D848")]
    [Arguments("tid", "(1,2)")]
    [Arguments("oidvector", "1 2")]
    [Arguments("money", "$1.50")]
    [Arguments("interval", "1 day 02:03:04")]
    [Arguments("timetz", "01:02:03+05")]
    [Arguments("jsonb", "{\"a\": [1, null]}")]
    [Arguments("xml", "<a/>")]
    public async Task Every_decoded_type_survives_a_spill(string type, string literal)
    {
        await PgExec.ExecuteAsync(pg.DataSource, "CREATE EXTENSION IF NOT EXISTS hstore", CancellationToken.None);
        await using var dataSource = NpgsqlDataSource.Create(
            pg.ConnectionString + ";Array Nullability Mode=PerInstance");
        object value;
        await using (var read = dataSource.CreateCommand($"SELECT @v::{type}"))
        {
            read.Parameters.AddWithValue("v", NpgsqlDbType.Unknown, literal);
            value = (await read.ExecuteScalarAsync())!;
        }

        var copy = SpillCodec.Decode(SpillCodec.Encode(new RawChange
        {
            RelationId = 1, Schema = "public", TableName = "t", Action = ChangeAction.Insert,
            NewValues = [new RawColumn { ColumnName = "v", Value = value }],
        })).NewValues[0].Value;

        copy.ShouldNotBeNull();
        copy.GetType().ShouldBe(value.GetType());
        await using var compare = dataSource.CreateCommand($"SELECT @copy::{type}::text, @v::{type}::text");
        foreach (var (name, v) in new[] { ("copy", copy), ("v", value) })
        {
            compare.Parameters.Add(new NpgsqlParameter(name, v) { DataTypeName = type });
        }
        await using var reader = await compare.ExecuteReaderAsync();
        await reader.ReadAsync();
        reader.GetString(0).ShouldBe(reader.GetString(1));
    }
}
