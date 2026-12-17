using System.Diagnostics;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using Wallaby.Abstractions;
using Wallaby.Diagnostics;
using Wallaby.Internal.Backfill;
using Wallaby.Model;

namespace Wallaby.Internal.Pipeline;

/// <summary>The inline first page of a binding's fan-out.</summary>
/// <param name="FirstPage">Synthetic updates read inline for this binding.</param>
/// <param name="RebackfillTable">
/// Set when the binding's distinct lookup set exceeded the per-transaction cap: the transaction has
/// effectively rewritten the dependent table, so the whole primary table is re-snapshotted instead.
/// </param>
internal sealed record FanoutResult(
    IReadOnlyList<RawChange> FirstPage,
    CapturedTable? RebackfillTable = null);

/// <summary>
/// Turns the dependent-table changes in a committed transaction into synthetic <c>Update</c> changes
/// against the affected primary-table rows. For each <see cref="DependentBinding"/> it consolidates the
/// distinct lookup values seen across the transaction into a single keyset-paginated query (no N+1), and
/// reads only the <em>first page</em> inline; any remainder is offloaded to the fan-out queue as scoped
/// backfill jobs, keeping the trigger transaction's synchronous work (and its acknowledgement) bounded.
/// A <see cref="DependentPathBinding"/> first follows its hops from the changed rows' start keys to
/// primary keys (<see cref="DependentPathReader"/>), which then take the same route.
/// A set wider than <paramref name="chunkSize"/> is offloaded in chunk jobs <em>as it accumulates</em>,
/// so memory stays flat regardless of how many keys the transaction touches; past
/// <paramref name="maxKeysPerTransaction"/> the binding degrades to a whole-table re-snapshot.
/// </summary>
internal sealed class DependentChangeResolver(
    NpgsqlDataSource dataSource, WallabyModel model, WallabyInstrumentation? instrumentation = null,
    int maxKeysPerTransaction = 1_000_000, int chunkSize = 10_000, ILogger? logger = null)
{
    private readonly WallabyInstrumentation _instr = instrumentation ?? WallabyInstrumentation.NoOp;
    private readonly ILogger _logger = logger ?? NullLogger.Instance;

    // Dependent tables already logged for an update whose old tuple couldn't supply the lookup.
    private readonly HashSet<string> _oldLookupLogged = [];

    private readonly Dictionary<DependentBinding, string[]> _dependentColumns = model.DependentBindings
        .Distinct()
        .ToDictionary(b => b, b => b.Lookup.Select(l => l.DependentColumn).ToArray());

    // The Seen set is cleared once it reaches this many entries, so dedup memory stays bounded on a
    // wide fan-out. A key recurring across clearing windows yields overlapping chunk jobs, which
    // re-upsert the same rows; TotalKeys therefore counts approximate distinct keys.
    private readonly int _seenLimit = chunkSize * 5;

    /// <summary>Whether a change to the given table can trigger any dependent fan-out.</summary>
    public bool HasBindingFor(string schema, string tableName)
        => model.FindBindingsForDependent(schema, tableName).Count > 0
           || model.FindPathsFromStart(schema, tableName).Count > 0;

    public async Task<IReadOnlyList<FanoutResult>> ResolveFirstPagesAsync(
        IAsyncEnumerable<RawChange> changes, int pageSize,
        Func<ScopedFanoutSpec, CancellationToken, Task>? enqueueTail, CancellationToken ct)
    {
        if (!model.HasFanout)
        {
            return [];
        }

        // One connection shared by every hop read and first-page read, opened on first use: a
        // transaction whose every binding overflowed reads nothing inline.
        await using var connection = new LazyConnection(dataSource);

        // Group distinct lookup tuples per binding across the whole transaction so each binding resolves
        // with one consolidated query instead of one query per triggering change. Consuming the changes as
        // a stream (and flushing full chunks to the queue as they fill) keeps memory flat even for a
        // spilled (streamed) transaction touching millions of keys. The list holds every accumulator
        // (bindings and paths) in first-use order.
        List<BindingAccumulator>? accumulators = null;
        Dictionary<DependentBinding, BindingAccumulator>? perBinding = null;
        Dictionary<DependentPathBinding, PathStartKeys>? perPath = null;
        var chunksEnqueued = 0;

        BindingAccumulator NewAccumulator(CapturedTable primaryTable, string[] primaryColumns, CapturedTable sourceTable)
        {
            var acc = new BindingAccumulator(primaryTable, primaryColumns, sourceTable);
            (accumulators ??= []).Add(acc);
            return acc;
        }

        async ValueTask AcceptAsync(BindingAccumulator acc, object?[] values, RawChange change)
        {
            if (acc.Overflowed)
            {
                return;
            }

            if (acc.Seen.Add(values))
            {
                acc.TotalKeys++;
                if (acc.TotalKeys > maxKeysPerTransaction)
                {
                    // Effectively a rewrite of the dependent table; a whole-table re-snapshot beats
                    // queueing more chunks (any already enqueued are superseded but harmless).
                    acc.Overflow();
                    return;
                }

                acc.Tuples.Add(values);
                if (acc.Tuples.Count >= chunkSize && enqueueTail is not null)
                {
                    // Offload the full chunk now, so the key set never accumulates past chunkSize.
                    // Chunks are cut at fixed counts in the stream's deterministic order, so a
                    // redelivered transaction re-derives identical chunks and the queue coalesces
                    // them by lookup hash.
                    await enqueueTail(
                        new ScopedFanoutSpec(acc.PrimaryTable, acc.PrimaryColumns, [.. acc.Tuples]), ct);
                    chunksEnqueued++;
                    acc.FlushChunk(_seenLimit);
                }
            }
            acc.Representative = change;
        }

        // Follows the buffered start keys through the path's hops; the primary keys they reach are
        // accepted like any binding's lookup values.
        async ValueTask ResolvePathAsync(DependentPathBinding path, PathStartKeys start)
        {
            var acc = start.Accumulator;
            object?[][] keys = [.. start.Keys];
            start.Keys.Clear();
            var open = await connection.OpenAsync(ct);
            await foreach (var key in DependentPathReader.ResolveAsync(open, path, keys, chunkSize, ct))
            {
                if (acc.Overflowed)
                {
                    break;
                }
                await AcceptAsync(acc, key, start.Representative);
            }
        }

        async ValueTask AcceptStartAsync(DependentPathBinding path, object?[] keys, RawChange change)
        {
            perPath ??= [];
            if (!perPath.TryGetValue(path, out var start))
            {
                perPath[path] = start = new PathStartKeys(NewAccumulator(
                    path.PrimaryTable, [.. path.PrimaryTable.PrimaryKey.Select(c => c.ColumnName)], path.StartTable));
            }

            var acc = start.Accumulator;
            if (acc.Overflowed)
            {
                return;
            }

            start.Representative = change;
            if (!start.Keys.Add(keys))
            {
                return;
            }
            if (++start.TotalKeys > maxKeysPerTransaction)
            {
                // As for a binding: the transaction has effectively rewritten the start table.
                acc.Overflow();
                start.Keys.Clear();
                return;
            }
            if (start.Keys.Count >= chunkSize)
            {
                await ResolvePathAsync(path, start);
            }
        }

        await foreach (var change in changes.WithCancellation(ct))
        {
            var bindings = model.FindBindingsForDependent(change.Schema, change.TableName);
            var paths = model.FindPathsFromStart(change.Schema, change.TableName);
            if (bindings.Count == 0 && paths.Count == 0)
            {
                continue;
            }

            // For deletes the row's columns ride in OldValues (per the table's REPLICA IDENTITY).
            var source = change.Action == ChangeAction.Delete ? change.OldValues : change.NewValues;
            if (source is null || source.Count == 0)
            {
                continue;
            }

            var sourceByName = IndexColumns(source);
            Dictionary<string, RawColumn>? oldByName = null;
            foreach (var binding in bindings)
            {
                ExtractLookups(
                    change, sourceByName, ref oldByName, _dependentColumns[binding], out var values, out var departed);
                if (values is null && departed is null)
                {
                    continue;
                }

                perBinding ??= [];
                if (!perBinding.TryGetValue(binding, out var acc))
                {
                    perBinding[binding] = acc = NewAccumulator(
                        binding.PrimaryTable, LookupColumns(binding), binding.DependentTable);
                }
                if (values is not null)
                {
                    await AcceptAsync(acc, values, change);
                }
                if (departed is not null)
                {
                    await AcceptAsync(acc, departed, change);
                }
            }

            foreach (var path in paths)
            {
                ExtractLookups(change, sourceByName, ref oldByName, path.StartColumns, out var keys, out var departed);
                if (keys is not null)
                {
                    await AcceptStartAsync(path, keys, change);
                }
                if (departed is not null)
                {
                    await AcceptStartAsync(path, departed, change);
                }
            }
        }

        if (perPath is not null)
        {
            foreach (var (path, start) in perPath)
            {
                if (start.Keys.Count > 0 && !start.Accumulator.Overflowed)
                {
                    await ResolvePathAsync(path, start);
                }
            }
        }

        if (accumulators is null)
        {
            return [];
        }

        var results = new List<FanoutResult>(accumulators.Count);
        using var activity = _instr.StartDependentResolve();
        var totalSynthetic = 0;
        var offloaded = 0;

        foreach (var acc in accumulators)
        {
            if (acc.Overflowed)
            {
                // No inline page: the whole table is about to be scanned anyway.
                activity?.AddEvent(new ActivityEvent("fanout.overflowed", tags: new ActivityTagsCollection
                {
                    [WallabyInstrumentation.TableTag] = acc.PrimaryTable.QualifiedName,
                    ["wallaby.fanout.key.cap"] = maxKeysPerTransaction,
                }));
                results.Add(new FanoutResult([], acc.PrimaryTable));
                continue;
            }

            if (acc.Flushed)
            {
                // The scope is already streaming to the queue in chunk jobs; flush the final partial
                // one and skip the inline page: a page over just the residual tuples would be an
                // arbitrary slice of a scope the queue is delivering anyway.
                if (acc.Tuples.Count > 0 && enqueueTail is not null)
                {
                    await enqueueTail(
                        new ScopedFanoutSpec(acc.PrimaryTable, acc.PrimaryColumns, [.. acc.Tuples]), ct);
                    chunksEnqueued++;
                }
                offloaded++;
                activity?.AddEvent(new ActivityEvent("fanout.offloaded", tags: new ActivityTagsCollection
                {
                    [WallabyInstrumentation.TableTag] = acc.PrimaryTable.QualifiedName,
                }));
                continue;
            }

            if (acc.Tuples.Count == 0)
            {
                // A path whose start keys led to no primary rows.
                continue;
            }

            var columns = acc.PrimaryColumns;
            var filters = KeysetFilter.ForLookup(columns, acc.Tuples);
            var pager = new KeysetPager(acc.PrimaryTable, filters[0]);
            var chunk = await pager.ReadChunkAsync(await connection.OpenAsync(ct), cursor: null, pageSize, ct);

            var page = ToSyntheticUpdates(chunk.Rows, acc.Representative);
            totalSynthetic += page.Count;
            _instr.RecordDependentSynthetic(acc.SourceTable.QualifiedName, page.Count);

            // A multi-filter lookup must offload even when the first filter's page ran dry: the later
            // filters' rows were never scanned inline.
            if (chunk.HasMore || filters.Count > 1)
            {
                offloaded++;
                activity?.AddEvent(new ActivityEvent("fanout.offloaded", tags: new ActivityTagsCollection
                {
                    [WallabyInstrumentation.TableTag] = acc.PrimaryTable.QualifiedName,
                }));
                if (enqueueTail is not null)
                {
                    await enqueueTail(new ScopedFanoutSpec(acc.PrimaryTable, columns, acc.Tuples), ct);
                    chunksEnqueued++;
                }
            }
            results.Add(new FanoutResult(page));
        }

        activity?.SetTag("wallaby.dependent.count", totalSynthetic);
        // How many bindings' tails were handed to the fan-out queue: the scoped backfills that will
        // appear later as their own traces.
        activity?.SetTag("wallaby.fanout.offloaded", offloaded);
        if (chunksEnqueued > 0)
        {
            activity?.SetTag("wallaby.fanout.chunks", chunksEnqueued);
        }
        return results;
    }

    private void LogOldLookupUnavailable(RawChange change)
    {
        if (_oldLookupLogged.Add(change.QualifiedName))
        {
            _logger.DependentOldLookupUnavailable(change.Schema, change.TableName);
        }
    }

    private static string[] LookupColumns(DependentBinding binding)
        => [.. binding.Lookup.Select(l => l.PrimaryColumn)];

    private static List<RawChange> ToSyntheticUpdates(IReadOnlyList<RawChange> rows, RawChange representative)
    {
        var result = new List<RawChange>(rows.Count);
        foreach (var row in rows)
        {
            result.Add(new RawChange
            {
                RelationId = 0,
                Schema = row.Schema,
                TableName = row.TableName,
                Action = ChangeAction.Update,
                NewValues = row.NewValues,
                OldValues = null,
                CommitLsn = representative.CommitLsn,
                CommitTimestamp = representative.CommitTimestamp,
                CommitIdx = representative.CommitIdx,
            });
        }
        return result;
    }

    private static Dictionary<string, RawColumn> IndexColumns(IReadOnlyList<RawColumn> source)
    {
        // Index source columns once so each binding's lookup is O(K) hash probes rather than a linear scan.
        var byName = new Dictionary<string, RawColumn>(source.Count);
        for (var i = 0; i < source.Count; i++)
        {
            byName[source[i].ColumnName] = source[i];
        }
        return byName;
    }

    // The lookup values a change carries for the columns: the row's own, and for an update the ones it
    // left behind when they differ.
    private void ExtractLookups(
        RawChange change, Dictionary<string, RawColumn> source, ref Dictionary<string, RawColumn>? oldByName,
        IReadOnlyList<string> columns, out object?[]? values, out object?[]? departed)
    {
        values = TryExtractLookup(source, columns, out var current) ? current : null;
        departed = null;

        // An update that re-points the lookup affects two primary scopes: the row's new lookup
        // value and the one it left behind. Without the old tuple's value the departed scope
        // keeps its stale copy; observing it requires REPLICA IDENTITY FULL on the dependent
        // table (the default identity sends no old tuple for a non-key change).
        if (change.Action != ChangeAction.Update)
        {
            return;
        }
        if (change.OldValues is { Count: > 0 } oldValuesSource)
        {
            oldByName ??= IndexColumns(oldValuesSource);
            if (TryExtractLookup(oldByName, columns, out var oldValues))
            {
                if (values is null || !LookupTupleComparer.Instance.Equals(values, oldValues))
                {
                    departed = oldValues;
                }
                return;
            }
        }
        LogOldLookupUnavailable(change);
    }

    private static bool TryExtractLookup(
        Dictionary<string, RawColumn> source, IReadOnlyList<string> columns, out object?[] values)
    {
        values = new object?[columns.Count];
        for (var i = 0; i < columns.Count; i++)
        {
            if (!source.TryGetValue(columns[i], out var column) || column.IsUnchangedToast)
            {
                return false;
            }
            values[i] = column.Value;
        }
        return true;
    }

    // The distinct start keys of one path binding not yet followed through its hops.
    private sealed class PathStartKeys(BindingAccumulator accumulator)
    {
        public BindingAccumulator Accumulator { get; } = accumulator;
        public HashSet<object?[]> Keys { get; } = new(LookupTupleComparer.Instance);
        public RawChange Representative { get; set; } = null!;

        /// <summary>Approximate distinct start keys seen this transaction.</summary>
        public int TotalKeys { get; set; }
    }

    private sealed class LazyConnection(NpgsqlDataSource dataSource) : IAsyncDisposable
    {
        private NpgsqlConnection? _connection;

        public async ValueTask<NpgsqlConnection> OpenAsync(CancellationToken ct)
            => _connection ??= await dataSource.OpenConnectionAsync(ct);

        public ValueTask DisposeAsync() => _connection?.DisposeAsync() ?? ValueTask.CompletedTask;
    }

    private sealed class BindingAccumulator(
        CapturedTable primaryTable, string[] primaryColumns, CapturedTable sourceTable)
    {
        /// <summary>The table whose rows are re-emitted.</summary>
        public CapturedTable PrimaryTable { get; } = primaryTable;

        /// <summary>The primary-table columns the accumulated tuples match.</summary>
        public string[] PrimaryColumns { get; } = primaryColumns;

        /// <summary>The table whose changes triggered the fan-out.</summary>
        public CapturedTable SourceTable { get; } = sourceTable;

        public HashSet<object?[]> Seen { get; } = new(LookupTupleComparer.Instance);
        public List<object?[]> Tuples { get; } = [];
        public RawChange Representative { get; set; } = null!;

        /// <summary>Approximate distinct keys accepted this transaction (never reset by a chunk flush).</summary>
        public int TotalKeys { get; set; }

        /// <summary>True once at least one chunk was offloaded to the queue mid-consumption.</summary>
        public bool Flushed { get; private set; }

        /// <summary>True once the distinct-key set passed the cap and was discarded for a whole-table re-snapshot.</summary>
        public bool Overflowed { get; private set; }

        public void FlushChunk(int seenLimit)
        {
            Flushed = true;
            Tuples.Clear();
            if (Seen.Count >= seenLimit)
            {
                Seen.Clear();
            }
        }

        public void Overflow()
        {
            Overflowed = true;
            // Nothing downstream reads these now, and the transaction may have far more still to come.
            Tuples.Clear();
            Tuples.TrimExcess();
            Seen.Clear();
            Seen.TrimExcess();
            Representative = null!;
        }
    }

    // Structural equality over lookup tuples, so deduping a tuple allocates nothing.
    private sealed class LookupTupleComparer : IEqualityComparer<object?[]>
    {
        public static readonly LookupTupleComparer Instance = new();

        public bool Equals(object?[]? x, object?[]? y)
        {
            if (ReferenceEquals(x, y))
            {
                return true;
            }
            if (x is null || y is null || x.Length != y.Length)
            {
                return false;
            }
            for (var i = 0; i < x.Length; i++)
            {
                if (!object.Equals(x[i], y[i]))
                {
                    return false;
                }
            }
            return true;
        }

        public int GetHashCode(object?[] values)
        {
            var hash = new HashCode();
            for (var i = 0; i < values.Length; i++)
            {
                hash.Add(values[i]);
            }
            return hash.ToHashCode();
        }
    }
}

internal static partial class DependentChangeResolverLog
{
    [LoggerMessage(Level = LogLevel.Debug, Message = "An update on dependent table {Schema}.{Table} carried no old lookup values (REPLICA IDENTITY is not FULL); a re-pointed lookup column fans out only to its new value's rows. Set REPLICA IDENTITY FULL on the table to also refresh the rows it left behind. Logged once per table.")]
    internal static partial void DependentOldLookupUnavailable(this ILogger logger, string schema, string table);
}
