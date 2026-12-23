using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Wallaby.Abstractions;
using Wallaby.DependencyInjection;
using Wallaby.Hosting;
using Wallaby.Internal;
using Wallaby.Internal.Backfill;
using Wallaby.Internal.Pipeline;

namespace Wallaby.Testing;

/// <summary>
/// Runs an entity's registered mappings over the rows currently in its table, without logical
/// replication: no slot, no publication, no running host. The rows are read as a backfill reads them
/// and pass through the application's own transforms, document id rules and destinations, so a test
/// can assert on (or seed a destination with) exactly the documents the pipeline would produce.
/// </summary>
public static class WallabyProjection
{
    /// <summary>
    /// Project every row of <typeparamref name="TEntity"/>'s table through its mappings and return the
    /// records the sink would receive, in primary-key order. Nothing is delivered.
    /// </summary>
    /// <param name="services">A provider built from the collection <c>AddWallaby</c> was called on.</param>
    /// <param name="sinkName">
    /// The sink whose mappings to run. Optional when the entity is mapped under a single sink.
    /// </param>
    /// <param name="ct">Cancels the projection.</param>
    /// <exception cref="InvalidOperationException">
    /// The entity has no mapping (under <paramref name="sinkName"/>, when given), or it is mapped under
    /// several sinks and <paramref name="sinkName"/> is null.
    /// </exception>
    public static async Task<IReadOnlyList<SinkRecord>> ProjectAsync<TEntity>(
        IServiceProvider services, string? sinkName = null, CancellationToken ct = default)
        where TEntity : class
    {
        ArgumentNullException.ThrowIfNull(services);
        var sinks = SinksMapping<TEntity>(services, sinkName);
        if (sinks.Count > 1)
        {
            throw new InvalidOperationException(
                $"{typeof(TEntity).Name} is mapped under several sinks " +
                $"({string.Join(", ", sinks.Select(s => $"'{s.Name}'"))}). Pass the sink to project for.");
        }

        var records = new List<SinkRecord>();
        await foreach (var chunk in RouteAsync<TEntity>(services, sinks, ct))
        {
            records.AddRange(chunk.Select(r => r.Record));
        }
        return records;
    }

    /// <summary>
    /// Project every row of <typeparamref name="TEntity"/>'s table through its mappings and deliver the
    /// records to the registered sinks (initializing them first), as a backfill would. A sink swapped
    /// with <c>ReplaceWallabySink</c> receives them instead. Returns the number of records delivered.
    /// </summary>
    /// <param name="services">A provider built from the collection <c>AddWallaby</c> was called on.</param>
    /// <param name="sinkName">Deliver to this sink only; null delivers to every sink the entity is mapped under.</param>
    /// <param name="ct">Cancels the projection.</param>
    /// <exception cref="InvalidOperationException">
    /// The entity has no mapping (under <paramref name="sinkName"/>, when given), or a sink did not accept a batch.
    /// </exception>
    public static async Task<int> DeliverAsync<TEntity>(
        IServiceProvider services, string? sinkName = null, CancellationToken ct = default)
        where TEntity : class
    {
        ArgumentNullException.ThrowIfNull(services);
        var registrations = SinksMapping<TEntity>(services, sinkName);
        var sinks = registrations.ToDictionary(s => s.Name, s => s.Factory(services), StringComparer.Ordinal);
        try
        {
            foreach (var sink in sinks.Values)
            {
                if (sink is ISinkInitializer initializer)
                {
                    await initializer.InitializeAsync(ct);
                }
            }

            var delivered = 0;
            await foreach (var chunk in RouteAsync<TEntity>(services, registrations, ct))
            {
                foreach (var batch in chunk.GroupBy(r => r.SinkName, StringComparer.Ordinal))
                {
                    var records = batch.Select(r => r.Record).ToList();
                    var result = await sinks[batch.Key].DeliverAsync(new SinkBatch(batch.Key, records), ct);
                    if (result.Status != DeliveryStatus.Success)
                    {
                        throw new InvalidOperationException(
                            $"Sink '{batch.Key}' did not accept a batch of {records.Count} {typeof(TEntity).Name} " +
                            $"record(s) ({result.Status}): {result.Error}", result.Exception);
                    }
                    delivered += records.Count;
                }
            }
            return delivered;
        }
        finally
        {
            // A registered instance belongs to its owner and may be delivered to again.
            await SinkDisposal.DisposeAllAsync(
                registrations.Where(r => !r.SharedInstance).Select(r => sinks[r.Name]), NullLogger.Instance);
        }
    }

    private static List<SinkRegistration> SinksMapping<TEntity>(IServiceProvider services, string? sinkName)
    {
        var configuration = services.GetRequiredService<WallabyConfiguration>();
        var sinks = configuration.Sinks
            .Where(s => (sinkName is null || s.Name == sinkName) && s.Mappings.Any(m => m.EntityClrType == typeof(TEntity)))
            .ToList();
        if (sinks.Count == 0)
        {
            throw new InvalidOperationException(sinkName is null
                ? $"{typeof(TEntity).Name} is not mapped under any sink."
                : $"{typeof(TEntity).Name} is not mapped under a sink named '{sinkName}'.");
        }
        return sinks;
    }

    // One routed chunk per page of the table, read in primary-key order.
    private static async IAsyncEnumerable<IReadOnlyList<RoutedDocument>> RouteAsync<TEntity>(
        IServiceProvider services, List<SinkRegistration> sinks,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct)
    {
        var providers = services.GetRequiredService<ResolvedProviderSet>();
        var table = providers.MergedPlan.Model.FindByClrType(typeof(TEntity))
            ?? throw new InvalidOperationException($"{typeof(TEntity).Name} is not a captured entity.");
        var router = new MappingChangeRouter(
        [
            .. sinks.SelectMany(sink => sink.Mappings
                .Where(m => m.EntityClrType == typeof(TEntity))
                .Select(m => WallabyComponents.CreateMapping(sink.Name, m, providers, services))),
        ]);
        var events = new ChangeEventFactory(providers.MergedPlan.Materializer, providers.MergedPlan.Model);
        var pager = new KeysetPager(table);
        var chunkSize = services.GetRequiredService<WallabyOptions>().ChunkSize;

        await using var connection = await services.GetRequiredService<WallabyDataSource>().Source.OpenConnectionAsync(ct);
        object?[]? cursor = null;
        while (true)
        {
            var chunk = await pager.ReadChunkAsync(connection, cursor, chunkSize, ct);
            var changes = new List<ChangeEvent>(chunk.Rows.Count);
            foreach (var row in chunk.Rows)
            {
                if (await events.CreateAsync(row, ct) is { } change)
                {
                    changes.Add(change);
                }
            }
            if (changes.Count > 0)
            {
                yield return await router.RouteAsync(changes, ct);
            }
            if (!chunk.HasMore)
            {
                yield break;
            }
            cursor = chunk.NextCursor;
        }
    }
}
