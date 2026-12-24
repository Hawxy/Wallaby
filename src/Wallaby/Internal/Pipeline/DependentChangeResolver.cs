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
/// Jobs are queued through <paramref name="enqueueTail"/>.
/// </summary>
internal sealed class DependentChangeResolver(
    NpgsqlDataSource dataSource, WallabyModel model, Func<ScopedFanoutSpec, CancellationToken, Task> enqueueTail,
    WallabyInstrumentation? instrumentation = null,
    int maxKeysPerTransaction = 1_000_000, int chunkSize = 10_000, ILogger? logger = null)
{
    private readonly WallabyInstrumentation _instr = instrumentation ?? WallabyInstrumentation.NoOp;
    private readonly ILogger _logger = logger ?? NullLogger.Instance;

    // Dependent tables already logged for an update whose old tuple couldn't supply the lookup.
    private readonly HashSet<string> _oldLookupLogged = [];

    private readonly Dictionary<DependentBinding, string[]> _dependentColumns = model.DependentBindings
        .Distinct()
        .ToDictionary(b => b, b => b.Lookup.Select(l => l.DependentColumn).ToArray());

    /// <summary>Whether a change to the given table can trigger any dependent fan-out.</summary>
    public bool HasBindingFor(string schema, string tableName)
        => model.FindBindingsForDependent(schema, tableName).Count > 0
           || model.FindPathsFromStart(schema, tableName).Count > 0;

    public async Task<IReadOnlyList<FanoutResult>> ResolveFirstPagesAsync(
        IAsyncEnumerable<RawChange> changes, int pageSize, CancellationToken ct)
    {
        if (!model.HasFanout)
        {
            return [];
        }

        // Consuming the changes as a stream keeps memory flat even for a spilled (streamed) transaction
        // touching millions of keys.
        await using var fanout = new TransactionFanout(
            dataSource, _instr, maxKeysPerTransaction, chunkSize, enqueueTail);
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
                if (values is not null)
                {
                    await fanout.AddAsync(binding, values, change, ct);
                }
                if (departed is not null)
                {
                    await fanout.AddAsync(binding, departed, change, ct);
                }
            }

            foreach (var path in paths)
            {
                ExtractLookups(change, sourceByName, ref oldByName, path.StartColumns, out var keys, out var departed);
                if (keys is not null)
                {
                    await fanout.AddAsync(path, keys, change, ct);
                }
                if (departed is not null)
                {
                    await fanout.AddAsync(path, departed, change, ct);
                }
            }
        }

        return await fanout.ReadFirstPagesAsync(pageSize, ct);
    }

    private void LogOldLookupUnavailable(RawChange change)
    {
        if (_oldLookupLogged.Add(change.QualifiedName))
        {
            _logger.DependentOldLookupUnavailable(change.Schema, change.TableName);
        }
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
}

internal static partial class DependentChangeResolverLog
{
    [LoggerMessage(Level = LogLevel.Debug, Message = "An update on dependent table {Schema}.{Table} carried no old lookup values (REPLICA IDENTITY is not FULL); a re-pointed lookup column fans out only to its new value's rows. Set REPLICA IDENTITY FULL on the table to also refresh the rows it left behind. Logged once per table.")]
    internal static partial void DependentOldLookupUnavailable(this ILogger logger, string schema, string table);
}
