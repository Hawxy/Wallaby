using System.Diagnostics;
using Npgsql;
using Wallaby.Abstractions;
using Wallaby.Diagnostics;
using Wallaby.Internal.Backfill;
using Wallaby.Model;

namespace Wallaby.Internal.Pipeline;

/// <summary>
/// The dependent fan-out of one committed transaction: collects the distinct lookup tuples per binding
/// and path, hands full chunks to the queue as they fill, then reads each remaining binding's first page.
/// </summary>
internal sealed class TransactionFanout(
    NpgsqlDataSource dataSource, WallabyInstrumentation instrumentation, int maxKeysPerTransaction, int chunkSize,
    Func<ScopedFanoutSpec, CancellationToken, Task>? enqueueTail) : IAsyncDisposable
{
    // Every accumulator (bindings and paths) in first-use order.
    private readonly List<BindingAccumulator> _accumulators = [];
    private readonly Dictionary<DependentBinding, BindingAccumulator> _bindings = [];
    private readonly Dictionary<DependentPathBinding, PathStartKeys> _paths = [];

    // The Seen set is cleared once it reaches this many entries, so dedup memory stays bounded on a
    // wide fan-out. A key recurring across clearing windows yields overlapping chunk jobs, which
    // re-upsert the same rows; TotalKeys therefore counts approximate distinct keys.
    private readonly int _seenLimit = chunkSize * 5;

    private NpgsqlConnection? _connection;
    private int _chunksEnqueued;

    /// <summary>Adds the lookup values a change carries for a binding.</summary>
    public ValueTask AddAsync(DependentBinding binding, object?[] values, RawChange change, CancellationToken ct)
    {
        if (!_bindings.TryGetValue(binding, out var acc))
        {
            _bindings[binding] = acc = NewAccumulator(
                binding.PrimaryTable, [.. binding.Lookup.Select(l => l.PrimaryColumn)], binding.DependentTable);
        }
        return AcceptAsync(acc, values, change, ct);
    }

    /// <summary>Adds the start keys a change carries for a path.</summary>
    public async ValueTask AddAsync(DependentPathBinding path, object?[] keys, RawChange change, CancellationToken ct)
    {
        if (!_paths.TryGetValue(path, out var start))
        {
            _paths[path] = start = new PathStartKeys(NewAccumulator(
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
            await ResolvePathAsync(path, start, ct);
        }
    }

    /// <summary>
    /// Reads each binding's first page once every change has been added, and queues what lies beyond it.
    /// </summary>
    public async Task<IReadOnlyList<FanoutResult>> ReadFirstPagesAsync(int pageSize, CancellationToken ct)
    {
        foreach (var (path, start) in _paths)
        {
            if (start.Keys.Count > 0 && !start.Accumulator.Overflowed)
            {
                await ResolvePathAsync(path, start, ct);
            }
        }

        if (_accumulators.Count == 0)
        {
            return [];
        }

        var results = new List<FanoutResult>(_accumulators.Count);
        using var activity = instrumentation.StartDependentResolve();
        var totalSynthetic = 0;
        var offloaded = 0;

        foreach (var acc in _accumulators)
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
                if (acc.Tuples.Count > 0)
                {
                    await EnqueueAsync(acc, ct);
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

            var filters = KeysetFilter.ForLookup(acc.PrimaryColumns, acc.Tuples);
            var pager = new KeysetPager(acc.PrimaryTable, filters[0]);
            var chunk = await pager.ReadChunkAsync(await OpenConnectionAsync(ct), cursor: null, pageSize, ct);

            var page = new List<RawChange>(chunk.Rows.Count);
            foreach (var row in chunk.Rows)
            {
                page.Add(new RawChange
                {
                    RelationId = 0,
                    Schema = row.Schema,
                    TableName = row.TableName,
                    Action = ChangeAction.Update,
                    NewValues = row.NewValues,
                    OldValues = null,
                    CommitLsn = acc.Representative.CommitLsn,
                    CommitTimestamp = acc.Representative.CommitTimestamp,
                    CommitIdx = acc.Representative.CommitIdx,
                });
            }
            totalSynthetic += page.Count;
            instrumentation.RecordDependentSynthetic(acc.SourceTable.QualifiedName, page.Count);

            // A multi-filter lookup must offload even when the first filter's page ran dry: the later
            // filters' rows were never scanned inline.
            if (chunk.HasMore || filters.Count > 1)
            {
                offloaded++;
                activity?.AddEvent(new ActivityEvent("fanout.offloaded", tags: new ActivityTagsCollection
                {
                    [WallabyInstrumentation.TableTag] = acc.PrimaryTable.QualifiedName,
                }));
                await EnqueueAsync(acc, ct);
            }
            results.Add(new FanoutResult(page));
        }

        activity?.SetTag("wallaby.dependent.count", totalSynthetic);
        // How many bindings' tails were handed to the fan-out queue: the scoped backfills that will
        // appear later as their own traces.
        activity?.SetTag("wallaby.fanout.offloaded", offloaded);
        if (_chunksEnqueued > 0)
        {
            activity?.SetTag("wallaby.fanout.chunks", _chunksEnqueued);
        }
        return results;
    }

    public ValueTask DisposeAsync() => _connection?.DisposeAsync() ?? ValueTask.CompletedTask;

    private BindingAccumulator NewAccumulator(
        CapturedTable primaryTable, string[] primaryColumns, CapturedTable sourceTable)
    {
        var acc = new BindingAccumulator(primaryTable, primaryColumns, sourceTable);
        _accumulators.Add(acc);
        return acc;
    }

    private async ValueTask AcceptAsync(
        BindingAccumulator acc, object?[] values, RawChange change, CancellationToken ct)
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
                await EnqueueAsync(acc, ct);
                acc.FlushChunk(_seenLimit);
            }
        }
        acc.Representative = change;
    }

    // Follows the buffered start keys through the path's hops; the primary keys they reach are
    // accepted like any binding's lookup values.
    private async ValueTask ResolvePathAsync(DependentPathBinding path, PathStartKeys start, CancellationToken ct)
    {
        object?[][] keys = [.. start.Keys];
        start.Keys.Clear();
        var connection = await OpenConnectionAsync(ct);
        await foreach (var key in DependentPathReader.ResolveAsync(connection, path, keys, chunkSize, ct))
        {
            if (start.Accumulator.Overflowed)
            {
                break;
            }
            await AcceptAsync(start.Accumulator, key, start.Representative, ct);
        }
    }

    private async Task EnqueueAsync(BindingAccumulator acc, CancellationToken ct)
    {
        if (enqueueTail is null)
        {
            return;
        }
        // Copied, since the accumulator reuses its list for the next chunk.
        await enqueueTail(new ScopedFanoutSpec(acc.PrimaryTable, acc.PrimaryColumns, [.. acc.Tuples]), ct);
        _chunksEnqueued++;
    }

    // One connection shared by every hop read and first-page read, opened on first use: a
    // transaction whose every binding overflowed reads nothing inline.
    private async ValueTask<NpgsqlConnection> OpenConnectionAsync(CancellationToken ct)
        => _connection ??= await dataSource.OpenConnectionAsync(ct);

    // The distinct start keys of one path binding not yet followed through its hops.
    private sealed class PathStartKeys(BindingAccumulator accumulator)
    {
        public BindingAccumulator Accumulator { get; } = accumulator;
        public HashSet<object?[]> Keys { get; } = new(LookupTupleComparer.Instance);
        public RawChange Representative { get; set; } = null!;

        /// <summary>Approximate distinct start keys seen this transaction.</summary>
        public int TotalKeys { get; set; }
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
}
