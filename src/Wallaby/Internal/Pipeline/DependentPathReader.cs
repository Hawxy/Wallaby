using System.Runtime.CompilerServices;
using Npgsql;
using Wallaby.Internal.Backfill;
using Wallaby.Model;

namespace Wallaby.Internal.Pipeline;

/// <summary>
/// Follows a <see cref="DependentPathBinding"/>'s hops from a set of start keys to the primary keys they
/// lead to, reading current table state. Each hop is read in keyset pages of distinct values, and a page
/// is followed through the remaining hops before the next is read, so memory stays at one page per hop
/// however far the keys fan out.
/// </summary>
internal static class DependentPathReader
{
    public static IAsyncEnumerable<object?[]> ResolveAsync(
        NpgsqlConnection connection, DependentPathBinding path, IReadOnlyList<object?[]> startKeys,
        int pageSize, CancellationToken ct)
        => WalkAsync(connection, path.Hops, 0, startKeys, pageSize, ct);

    private static async IAsyncEnumerable<object?[]> WalkAsync(
        NpgsqlConnection connection, IReadOnlyList<DependentPathHop> hops, int level,
        IReadOnlyList<object?[]> keys, int pageSize, [EnumeratorCancellation] CancellationToken ct)
    {
        if (level == hops.Count)
        {
            foreach (var key in keys)
            {
                yield return key;
            }
            yield break;
        }

        var hop = hops[level];
        foreach (var filter in KeysetFilter.ForLookup(hop.MatchColumns, keys))
        {
            object?[]? cursor = null;
            while (true)
            {
                // Read whole before descending: the connection carries one reader at a time.
                var page = await ReadPageAsync(connection, hop, filter, cursor, pageSize, ct);
                await foreach (var key in WalkAsync(connection, hops, level + 1, page, pageSize, ct))
                {
                    yield return key;
                }

                if (page.Count < pageSize)
                {
                    break;
                }
                cursor = page[^1];
            }
        }
    }

    private static async Task<List<object?[]>> ReadPageAsync(
        NpgsqlConnection connection, DependentPathHop hop, KeysetFilter filter, object?[]? cursor, int pageSize,
        CancellationToken ct)
    {
        var next = hop.NextColumns.Select(PgExec.QuoteIdentifier).ToList();
        var nextList = string.Join(", ", next);
        // A null never equals a key, so a row with one leads nowhere.
        var notNull = string.Join(" AND ", next.Select(c => $"{c} IS NOT NULL"));
        var after = cursor is null
            ? string.Empty
            : $" AND ({nextList}) > ({string.Join(", ", Enumerable.Range(0, next.Count).Select(i => $"@p{i}"))})";

        await using var cmd = new NpgsqlCommand(
            $"SELECT DISTINCT {nextList} FROM {PgExec.QuoteTable(hop.Table.Schema, hop.Table.TableName)} " +
            $"WHERE {filter.PredicateSql} AND {notNull}{after} ORDER BY {nextList} LIMIT @limit",
            connection);
        for (var i = 0; i < filter.Parameters.Count; i++)
        {
            cmd.Parameters.AddWithValue($"f{i}", filter.Parameters[i] ?? DBNull.Value);
        }
        if (cursor is not null)
        {
            for (var i = 0; i < cursor.Length; i++)
            {
                cmd.Parameters.AddWithValue($"p{i}", cursor[i]!);
            }
        }
        cmd.Parameters.AddWithValue("limit", pageSize);

        var page = new List<object?[]>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var values = new object?[next.Count];
            for (var i = 0; i < values.Length; i++)
            {
                values[i] = reader.GetValue(i);
            }
            page.Add(values);
        }
        return page;
    }
}
