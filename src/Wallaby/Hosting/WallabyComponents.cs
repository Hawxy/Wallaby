using Microsoft.Extensions.Logging;
using Wallaby.Abstractions;
using Wallaby.DependencyInjection;
using Wallaby.Diagnostics;
using Wallaby.Internal;
using Wallaby.Internal.Backfill;
using Wallaby.Internal.Pipeline;
using Wallaby.Internal.SelfConfig;
using Wallaby.Internal.State;
using Wallaby.Model;
using Wallaby.Providers;

namespace Wallaby.Hosting;

/// <summary>
/// The runtime's long-lived components, wired once from the resolved configuration and shared by every
/// leader session: the merged capture model and its materializer, the routing/dispatch pair, the backfill
/// coordinator and state stores, and the self-configurator. Per-term resources (the spill, replication
/// stream, and pipeline) are created by <see cref="LeaderSession"/>. Disposing releases the sinks that
/// opted into disposal.
/// </summary>
internal sealed class WallabyComponents : IAsyncDisposable
{
    public required ILogger Logger { get; init; }
    public required WallabyModel Model { get; init; }
    public required IRowMaterializer Materializer { get; init; }
    public required MappingChangeRouter Router { get; init; }
    public required SinkDispatcher Dispatcher { get; init; }
    public required IReadOnlyDictionary<string, ISink> Sinks { get; init; }
    public required WatermarkBackfillCoordinator Coordinator { get; init; }
    public required PostgresSelfConfigurator SelfConfigurator { get; init; }

    /// <summary>The checkpoint store the pipeline writes through (throttled when configured).</summary>
    public required ICheckpointStore Checkpoints { get; init; }

    /// <summary>The unthrottled store, for reads and writes that must be durable immediately (slot-gap repair).</summary>
    public required PostgresCheckpointStore CheckpointsDirect { get; init; }

    public required IBackfillStateStore BackfillStore { get; init; }
    public DependentChangeResolver? DependentResolver { get; init; }
    public IFanoutQueueStore? FanoutQueue { get; init; }

    /// <summary>Heals unavailable (unchanged TOAST) values by re-reading the row; null when disabled.</summary>
    public IRowReselector? Reselector { get; init; }

    /// <summary>Every mapped table with its composite backfill version and sink purge targets.</summary>
    public required IReadOnlyList<BackfillTable> BackfillTables { get; init; }

    public static WallabyComponents Build(
        ResolvedProviderSet providers,
        WallabyConfiguration config,
        WallabyOptions options,
        WallabyDataSource dataSource,
        IServiceProvider services,
        WallabyInstrumentation instrumentation,
        WallabyStatus status,
        ILogger logger)
    {
        var model = providers.MergedPlan.Model;
        foreach (var warning in model.Warnings)
        {
            logger.ModelWarning(warning);
        }

        var sinks = config.Sinks.ToDictionary(s => s.Name, s => s.Factory(services));
        var mappings = new List<EntityMapping>();
        var backfillMappings = new List<(CapturedTable Table, BackfillMapping Mapping)>();
        foreach (var sink in config.Sinks)
        {
            var instance = sinks[sink.Name];
            SinkDestinations.ValidateDistinct(sink, SinkDestinations.Resolve(instance, destination: null));
            foreach (var registration in sink.Mappings)
            {
                var captured = model.FindByClrType(registration.EntityClrType)
                    ?? throw new WallabyConfigurationException(
                        $"Mapped entity '{registration.EntityClrType.FullName}' is not captured. Ensure it is declared and mapped to a table.");

                mappings.Add(CreateMapping(sink.Name, registration, providers, services));

                var target = new SinkPurgeTarget(
                    sink.Name, SinkDestinations.Resolve(instance, registration.Destination),
                    Scoped: registration.DestinationSelector is not null);
                backfillMappings.Add((captured, new BackfillMapping(
                    target, registration.BackfillVersion, registration.PurgeOnBackfillVersionChange)));
            }
        }
        // Backfill state is per table, so a table mapped to several sinks appears once.
        var backfillTables = backfillMappings
            .GroupBy(m => m.Table.QualifiedName, StringComparer.Ordinal)
            .Select(g => BackfillTable.FromMappings(g.First().Table, [.. g.Select(m => m.Mapping)]))
            .ToList();

        var backfillStore = new PostgresBackfillStore(dataSource.Source);
        var checkpointsDirect = new PostgresCheckpointStore(dataSource.Source);
        var fanoutQueue = model.HasFanout ? new PostgresFanoutQueueStore(dataSource.Source) : null;
        var dependentResolver = fanoutQueue is not null
            ? new DependentChangeResolver(
                dataSource.Source, model, fanoutQueue.EnqueueAsync, instrumentation,
                options.Advanced.MaxFanoutKeysPerTransaction, logger: logger)
            : null;

        return new WallabyComponents
        {
            Logger = logger,
            Model = model,
            Materializer = providers.MergedPlan.Materializer,
            Router = new MappingChangeRouter(mappings, instrumentation),
            Dispatcher = new SinkDispatcher(sinks, logger, instrumentation, options.SinkRetry, status),
            Sinks = sinks,
            Coordinator = new WatermarkBackfillCoordinator(
                dataSource.Source, backfillStore, logger, instrumentation, status)
            {
                ChunkSize = options.ChunkSize,
                Fence = VisibilityFence.FromTimeout(options.Advanced.WatermarkVisibilityFenceTimeout, logger),
            },
            SelfConfigurator = new PostgresSelfConfigurator(
                dataSource.Source,
                new SelfConfigOptions
                {
                    SlotName = options.SlotName,
                    PublicationName = options.PublicationName,
                    ManagePublicationTables = options.ManagePublicationTables,
                    RequireFullReplicaIdentity = options.RequireFullReplicaIdentity,
                    PublicationColumnLists = options.PublicationColumnLists,
                    ExternalSlots = ExternalSlotResolver.Resolve(config.ExternalSlots, providers.ModelProviders),
                },
                logger,
                instrumentation),
            Checkpoints = options.Advanced.CheckpointSaveInterval > TimeSpan.Zero
                ? new ThrottledCheckpointStore(checkpointsDirect, options.Advanced.CheckpointSaveInterval)
                : checkpointsDirect,
            CheckpointsDirect = checkpointsDirect,
            BackfillStore = backfillStore,
            DependentResolver = dependentResolver,
            FanoutQueue = fanoutQueue,
            Reselector = options.ReselectUnavailableValues ? new RowReselector(dataSource.Source, model) : null,
            BackfillTables = backfillTables,
        };
    }

    /// <summary>The routing rule for one registered mapping, with its transform and enrichment sessions resolved.</summary>
    public static EntityMapping CreateMapping(
        string sinkName, MappingRegistration registration, ResolvedProviderSet providers, IServiceProvider services)
        => new()
        {
            EntityClrType = registration.EntityClrType,
            SinkName = sinkName,
            Destination = registration.Destination,
            Transform = registration.TransformFactory!(services),
            Sessions = providers.ProviderByMappedType[registration.EntityClrType].Sessions,
            DocumentIdSelector = registration.DocumentIdSelector,
            ScopeKeySelector = registration.ScopeKeySelector,
            DestinationSelector = registration.DestinationSelector,
        };

    /// <summary>Sinks are materialized once per host, so they are disposed here rather than per leader session.</summary>
    public ValueTask DisposeAsync() => SinkDisposal.DisposeAllAsync(Sinks.Values, Logger);
}

internal static partial class WallabyComponentsLog
{
    [LoggerMessage(Level = LogLevel.Warning, Message = "{ModelWarning}")]
    public static partial void ModelWarning(this ILogger logger, string modelWarning);
}
