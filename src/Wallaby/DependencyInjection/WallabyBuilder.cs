using System.ComponentModel;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Wallaby.Abstractions;
using Wallaby.Diagnostics;
using Wallaby.Internal;
using Wallaby.Internal.Replication;
using Wallaby.Providers;
using Wallaby.Sinks;

namespace Wallaby.DependencyInjection;

/// <summary>Fluent configuration for a Wallaby instance.</summary>
public sealed class WallabyBuilder
{
    private readonly WallabyConfiguration _configuration = new();

    /// <summary>Created by <c>AddWallaby</c>; construct one directly only to exercise registration extensions in tests.</summary>
    public WallabyBuilder(IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);
        Services = services;
    }

    /// <summary>
    /// The service collection <c>AddWallaby</c> was called on, for sink/provider registration extensions
    /// that need supporting registrations (e.g. a named HttpClient pipeline).
    /// </summary>
    public IServiceCollection Services { get; }

    /// <summary>
    /// Configure options (slot/publication names, chunk size, auto-backfill, etc.). The action joins the
    /// standard options pipeline at the <c>AddWallaby</c> registration position, so it composes with
    /// <c>services.Configure&lt;WallabyOptions&gt;()</c>/<c>PostConfigure</c> calls: earlier <c>Configure</c>
    /// registrations run before it, later ones and <c>PostConfigure</c> override it.
    /// </summary>
    public WallabyBuilder ConfigureOptions(Action<WallabyOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        _configuration.OptionsActions.Add((_, options) => configure(options));
        return this;
    }

    /// <summary>
    /// Provider-aware overload of <see cref="ConfigureOptions(Action{WallabyOptions})"/>: the action runs
    /// on first options resolution with the root provider, so option values can come from services (e.g.
    /// <c>IConfiguration</c>) while registration (and <see cref="Services"/>) stays eager. Resolving
    /// Wallaby's own services (<see cref="WallabyOptions"/>, <see cref="Abstractions.IWallabyStatus"/>, ...)
    /// inside it creates a resolution cycle.
    /// </summary>
    public WallabyBuilder ConfigureOptions(Action<IServiceProvider, WallabyOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        _configuration.OptionsActions.Add(configure);
        return this;
    }

    /// <summary>
    /// Postgres connection string used for replication, checkpoint storage, advisory locks, and backfill reads.
    /// Shorthand for <c>ConfigureOptions(o =&gt; o.ConnectionString = ...)</c>; like any option value it can
    /// also be supplied (or overridden) through <c>Configure&lt;WallabyOptions&gt;</c>, configuration binding, or
    /// <c>PostConfigure</c>, and is validated as non-empty on first resolution.
    /// </summary>
    public WallabyBuilder UseConnectionString(string connectionString)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        _configuration.OptionsActions.Add((_, options) => options.ConnectionString = connectionString);
        return this;
    }

    /// <summary>
    /// Provider-aware overload of <see cref="UseConnectionString(string)"/>: the factory runs on first
    /// options resolution, e.g.
    /// <c>UseConnectionString(sp =&gt; sp.GetRequiredService&lt;IConfiguration&gt;().GetConnectionString("Db")!)</c>.
    /// </summary>
    public WallabyBuilder UseConnectionString(Func<IServiceProvider, string> connectionString)
    {
        ArgumentNullException.ThrowIfNull(connectionString);
        _configuration.OptionsActions.Add((sp, options) => options.ConnectionString = connectionString(sp));
        return this;
    }

    /// <summary>
    /// Supply the password for every connection Wallaby opens, for platforms that authenticate with a
    /// short-lived token (RDS IAM, Azure Entra ID, Cloud SQL IAM). The pooled connections cache the value
    /// and call <paramref name="provider"/> again every <paramref name="refreshInterval"/> (default 5
    /// minutes); the replication connection calls it when a leader term starts, bounded to 30 seconds.
    /// The pool's timer-driven call is not bounded, so apply a timeout inside the delegate. Postgres
    /// authenticates only at connect time, so an open connection outlives its token. The connection
    /// string must not set <c>Password</c> or <c>Passfile</c>.
    /// </summary>
    public WallabyBuilder UsePasswordProvider(Func<CancellationToken, ValueTask<string>> provider, TimeSpan? refreshInterval = null)
    {
        ArgumentNullException.ThrowIfNull(provider);
        return UsePasswordProvider((_, ct) => provider(ct), refreshInterval);
    }

    /// <summary>
    /// Provider-aware overload of <see cref="UsePasswordProvider(Func{CancellationToken, ValueTask{string}}, TimeSpan?)"/>:
    /// the delegate receives the root provider on every call, so the credential source can come from the container.
    /// </summary>
    public WallabyBuilder UsePasswordProvider(
        Func<IServiceProvider, CancellationToken, ValueTask<string>> provider, TimeSpan? refreshInterval = null)
    {
        ArgumentNullException.ThrowIfNull(provider);
        if (refreshInterval is { } interval && interval <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(refreshInterval), interval, "The refresh interval must be positive.");
        }
        _configuration.PasswordProvider = provider;
        _configuration.PasswordRefreshInterval = refreshInterval ?? WallabyDataSource.DefaultPasswordRefreshInterval;
        return this;
    }

    /// <summary>
    /// Apply extra <see cref="NpgsqlDataSourceBuilder"/> configuration (TLS callbacks, logging, type plugins for
    /// backfill reads) to the data source Wallaby builds for its pooled connections. Runs after Wallaby's own
    /// settings. The replication connection is not built from the data source and is unaffected. Register the
    /// password through <see cref="UsePasswordProvider(Func{CancellationToken, ValueTask{string}}, TimeSpan?)"/>,
    /// not here, so the replication connection receives it too.
    /// </summary>
    public WallabyBuilder ConfigureDataSource(Action<NpgsqlDataSourceBuilder> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        _configuration.ConfigureDataSource = configure;
        return this;
    }

    /// <summary>
    /// Register a storage provider that derives a capture model and leases enrichment sessions.
    /// Called by provider packages' registration extensions (e.g. <c>UseEntityFrameworkCore&lt;TContext&gt;()</c>
    /// from Wallaby.Providers.EntityFrameworkCore); consumers normally never call it directly. A provider is
    /// required whenever Wallaby streams (any sink) and to resolve <c>AddExternalSlot(...).ForEntity&lt;T&gt;()</c>
    /// table declarations; omit it for a provision-only worker that declares external slots by table name
    /// only. Multiple providers may be registered (their capture plans merge onto one slot/publication);
    /// names must be unique.
    /// </summary>
    public WallabyBuilder UseProvider(WallabyProviderRegistration registration)
    {
        ArgumentNullException.ThrowIfNull(registration);
        if (_configuration.Providers.Any(p => p.Name == registration.Name))
        {
            throw new WallabyConfigurationException(
                $"A storage provider named '{registration.Name}' is already registered. Provider names must be unique.");
        }
        _configuration.Providers.Add(registration);
        return this;
    }

    /// <summary>
    /// Override the named provider's enrichment sessions with a scope-key-aware provider (e.g.
    /// context-per-tenant). Called by provider packages' scoped-context extensions (e.g.
    /// <c>UseScopedDbContext</c>); used by mappings that declare <c>ScopedBy(...)</c>. The provider must be
    /// registered (via <see cref="UseProvider"/>) before this is called.
    /// </summary>
    [EditorBrowsable(EditorBrowsableState.Never)]
    public WallabyBuilder UseScopedEnrichmentSessions(
        string providerName, Func<IServiceProvider, IEnrichmentSessionProvider> factory)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(providerName);
        ArgumentNullException.ThrowIfNull(factory);
        var registration = _configuration.Providers.FirstOrDefault(p => p.Name == providerName)
            ?? throw new WallabyConfigurationException(
                $"UseScopedEnrichmentSessions(\"{providerName}\", ...) requires that provider to be registered first " +
                "(UseEntityFrameworkCore<TContext>() before UseScopedDbContext(...), UseMarten() before UseTenantSessions()).");
        registration.ScopedEnrichmentSessions = factory;
        return this;
    }

    /// <summary>
    /// Register a sink instance (keyed by its <see cref="ISink.Name"/>). Attach the entities it receives
    /// via <see cref="WallabySinkBuilder.WithMappings"/> on the returned builder.
    /// </summary>
    public WallabySinkBuilder AddSink(ISink sink)
    {
        ArgumentNullException.ThrowIfNull(sink);
        var registration = new SinkRegistration { Name = sink.Name, Factory = _ => sink, SharedInstance = true };
        _configuration.Sinks.Add(registration);
        return new WallabySinkBuilder(this, registration);
    }

    /// <summary>
    /// Register a sink resolved from the container. Attach the entities it receives via
    /// <see cref="WallabySinkBuilder.WithMappings"/> on the returned builder.
    /// </summary>
    public WallabySinkBuilder AddSink(string name, Func<IServiceProvider, ISink> factory)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(factory);
        var registration = new SinkRegistration { Name = name, Factory = factory };
        _configuration.Sinks.Add(registration);
        return new WallabySinkBuilder(this, registration);
    }

    /// <summary>Register an in-process delegate sink.</summary>
    public WallabySinkBuilder AddDelegateSink(string name, Func<SinkBatch, CancellationToken, Task<DeliveryResult>> handler)
        => AddSink(new DelegateSink(name, handler));

    /// <summary>
    /// Provision an additional pgoutput publication + logical replication slot for the declared tables.
    /// Wallaby creates it and reconciles its table set on every startup, but never consumes it, so a
    /// third-party CDC tool (e.g. an ELT) can read from it independently. Wallaby never drops these slots;
    /// remove an unneeded slot/publication manually (it pins WAL until then).
    /// </summary>
    public WallabyBuilder AddExternalSlot(string slotName, Action<ExternalSlotBuilder> configure)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(slotName);
        ArgumentNullException.ThrowIfNull(configure);
        var registration = new ExternalSlotRegistration { SlotName = slotName };
        configure(new ExternalSlotBuilder(registration));
        _configuration.ExternalSlots.Add(registration);
        return this;
    }

    /// <summary>
    /// Deploy this node suspended: on startup it drops every replication slot Wallaby manages (primary and
    /// external) and idles until resumed, so a platform blocked by logical slots (e.g. an RDS/Aurora
    /// major-version upgrade precheck) can proceed. Enables a two-phase upgrade with no admin endpoint:
    /// deploy with <c>Suspend()</c>, run the engine upgrade, then deploy without it; the flag-less node
    /// resumes automatically, recreates the slots, and re-backfills every mapped table. While deployed, the
    /// flag is re-asserted over remote resumes; a suspension requested at runtime (Wallaby.Client)
    /// is never auto-resumed. Shorthand for <c>ConfigureOptions(o =&gt; o.Suspended = true)</c>.
    /// </summary>
    public WallabyBuilder Suspend(string? reason = null)
    {
        _configuration.OptionsActions.Add((_, options) =>
        {
            options.Suspended = true;
            options.SuspensionReason = reason;
        });
        return this;
    }

    /// <summary>
    /// Spill pgoutput v2 streamed (large) transactions to local disk instead of the default database backend.
    /// Lowest source-DB impact and the truest memory bound, but needs a writable <paramref name="directory"/>
    /// (defaults to the OS temp path); mount a writable volume when the container's root filesystem is
    /// read-only. Files go into a subfolder per database and slot, so installations can share a directory.
    /// </summary>
    public WallabyBuilder SpillToDisk(string? directory = null)
        => UseTransactionSpill(ctx => new FileTransactionSpill(FileTransactionSpill.ScopedDirectory(
            directory ?? Path.Combine(Path.GetTempPath(), "wallaby"),
            ctx.DataSource.ConnectionString,
            ctx.SlotName)));

    /// <summary>
    /// Spill pgoutput v2 streamed (large) transactions to a <c>wallaby.stream_buffer</c> UNLOGGED table on the
    /// source database. This is the default: disk-free and zero-config (works wherever Wallaby connects), at the
    /// cost of extra source-DB I/O during a huge transaction. Use <see cref="SpillToDisk"/> to avoid that I/O when
    /// a writable path is available.
    /// </summary>
    public WallabyBuilder SpillToDatabase()
        => UseTransactionSpill(ctx => new PostgresUnloggedTableSpill(
            ctx.DataSource, ctx.SlotName, ctx.Services.GetService<WallabyInstrumentation>()));

    /// <summary>
    /// Supply a custom <see cref="ITransactionSpill"/> backend for pgoutput v2 streamed (large) transactions,
    /// e.g. an object store or cache. The <paramref name="factory"/> is invoked once per leader session with a
    /// <see cref="SpillContext"/> (the source data source, slot name, and service provider), so it may resolve
    /// its own dependencies and should return a fresh instance each call (the runtime disposes it at session end).
    /// Only a backend spilling to durable/external storage actually bounds memory; an in-RAM store just
    /// relocates it. Overrides <see cref="SpillToDisk"/>/<see cref="SpillToDatabase"/>; the default is the database.
    /// </summary>
    public WallabyBuilder UseTransactionSpill(Func<SpillContext, ITransactionSpill> factory)
    {
        ArgumentNullException.ThrowIfNull(factory);
        _configuration.SpillFactory = factory;
        return this;
    }

    internal WallabyConfiguration Build()
    {
        // Structural validation only. Option values (connection string, slot/publication names, sizes,
        // intervals) are not final until the options pipeline runs, so those checks live in
        // WallabyOptionsValidator and surface on first WallabyOptions resolution.

        // Capturing (any sink) requires a provider; a provision-only instance (external slots, no sink) does not.
        if (_configuration.CaptureIntended && _configuration.Providers.Count == 0)
        {
            throw new WallabyConfigurationException(
                "Capturing requires a storage provider. Register one with UseEntityFrameworkCore<TContext>() " +
                "(Wallaby.Providers.EntityFrameworkCore), UseMarten() (Wallaby.Providers.Marten) or " +
                "UseTables(tables => tables.Add<T>()) (Wallaby.Providers.Tables).");
        }

        // Sink names must be unique: mappings route by their owning sink's name, and the runtime keys the
        // materialized sinks by name.
        var sinkNames = new HashSet<string>(StringComparer.Ordinal);
        foreach (var sink in _configuration.Sinks)
        {
            if (!sinkNames.Add(sink.Name))
            {
                throw new WallabyConfigurationException(
                    $"A sink named '{sink.Name}' is registered more than once. Sink names must be unique.");
            }
        }

        // A capture set with no mappings would create a publication with no tables; fail here rather than
        // at startup with a Postgres syntax error. (A sink without mappings is fine if another sink maps something.)
        if (_configuration.CaptureIntended && !_configuration.AllMappings.Any())
        {
            throw new WallabyConfigurationException(
                "A sink is registered but no entities are mapped. Attach mappings to a sink via " +
                "WithMappings(...), e.g. AddSink(...).WithMappings(sink => sink.Map<TEntity>()...).");
        }

        foreach (var mapping in _configuration.AllMappings)
        {
            if (mapping.TransformFactory is null)
            {
                throw new WallabyConfigurationException(
                    $"Map<{mapping.EntityClrType.Name}>() is missing a transform. Call .UsingTransform(...).");
            }
            if (mapping.DestinationSelector is not null && mapping.ScopeKeySelector is null)
            {
                throw new WallabyConfigurationException(
                    $"Map<{mapping.EntityClrType.Name}>().ScopedDestination(...) requires .ScopedBy(...) to provide the scope key.");
            }
            if (mapping.ExplicitProviderName is not null && mapping.TransformProviderName is not null &&
                mapping.ExplicitProviderName != mapping.TransformProviderName)
            {
                throw new WallabyConfigurationException(
                    $"Map<{mapping.EntityClrType.Name}>() is pinned to provider '{mapping.ExplicitProviderName}' via " +
                    $"FromProvider(...), but its transform is typed for provider '{mapping.TransformProviderName}'. " +
                    "Use that provider's UsingTransform overload or align the FromProvider name.");
            }
            if (mapping.ProviderName is not null &&
                !_configuration.Providers.Any(p => p.Name == mapping.ProviderName))
            {
                throw new WallabyConfigurationException(
                    $"Map<{mapping.EntityClrType.Name}>() is pinned to provider '{mapping.ProviderName}', which is not " +
                    $"registered. Registered providers: {DescribeProviders()}.");
            }
            if (mapping.ScopeKeySelector is not null && mapping.DestinationSelector is null &&
                !_configuration.Providers.Any(p => p.ScopedEnrichmentSessions is not null))
            {
                throw new WallabyConfigurationException(
                    $"Map<{mapping.EntityClrType.Name}>().ScopedBy(...) has no effect: add .ScopedDestination(...) or register " +
                    "scoped enrichment sessions (UseScopedDbContext(...) for EF Core, UseTenantSessions() for Marten).");
            }
        }

        // Sink defaults are not known until the sinks are built, so a mapping without a destination is
        // only compared against other such mappings here; the runtime repeats the check with the default.
        foreach (var sink in _configuration.Sinks)
        {
            SinkDestinations.ValidateDistinct(sink, defaultDestination: null);
        }

        // All mappings of one entity type capture the same table, so they must resolve to one provider.
        foreach (var group in _configuration.AllMappings.GroupBy(m => m.EntityClrType))
        {
            var pins = group.Select(m => m.ProviderName).OfType<string>().Distinct().ToList();
            if (pins.Count > 1)
            {
                throw new WallabyConfigurationException(
                    $"Map<{group.Key.Name}>() is declared under multiple sinks with conflicting provider pins " +
                    $"{string.Join(" and ", pins.Select(p => $"'{p}'"))}. All mappings of one entity type share " +
                    "a table and must resolve to the same storage provider.");
            }
        }

        // Entity-typed declarations resolve against a provider's model; ForTable(...) does not.
        if (_configuration.Providers.Count == 0 && _configuration.ExternalSlots.Any(e => e.NeedsModel))
        {
            throw new WallabyConfigurationException(
                "AddExternalSlot(...).ForEntity<T>(), ForAllEntities() and Except<T>() require a storage provider. " +
                "Register one with UseEntityFrameworkCore<TContext>(), UseMarten() or UseTables(...), or declare " +
                "the tables by name via ForTable(...).");
        }

        // External slot names must be distinct and each must declare at least one table (a pgoutput
        // publication needs tables). Collisions with the primary slot/publication are checked by
        // WallabyOptionsValidator, since those names are not final until the options pipeline runs.
        var slotNames = new HashSet<string>(StringComparer.Ordinal);
        var publicationNames = new HashSet<string>(StringComparer.Ordinal);
        foreach (var external in _configuration.ExternalSlots)
        {
            if (!external.AllEntities && external.TableNames.Count == 0 && external.EntityTypes.Count == 0)
            {
                throw new WallabyConfigurationException(
                    $"AddExternalSlot(\"{external.SlotName}\") declares no tables. Add at least one via ForTable(...) or ForEntity<T>(), or use ForAllEntities().");
            }
            if (external.HasExclusions && !external.AllEntities)
            {
                throw new WallabyConfigurationException(
                    $"AddExternalSlot(\"{external.SlotName}\").Except(...) requires ForAllEntities(); without it, declare only the tables you want via ForTable(...) or ForEntity<T>().");
            }
            if (!PgNames.IsValidSlotName(external.SlotName))
            {
                throw new WallabyConfigurationException(
                    $"AddExternalSlot(\"{external.SlotName}\") is not a valid replication slot name: use {PgNames.SlotNameRule}.");
            }
            if (!PgNames.IsValidPublicationName(external.ResolvedPublicationName))
            {
                throw new WallabyConfigurationException(
                    $"External publication name '{external.ResolvedPublicationName}' is not a valid publication name: it must be {PgNames.PublicationNameRule}.");
            }
            if (!slotNames.Add(external.SlotName))
            {
                throw new WallabyConfigurationException(
                    $"External slot name '{external.SlotName}' collides with another external slot.");
            }
            if (!publicationNames.Add(external.ResolvedPublicationName))
            {
                throw new WallabyConfigurationException(
                    $"External publication name '{external.ResolvedPublicationName}' collides with another external slot.");
            }
        }

        return _configuration;
    }

    private string DescribeProviders()
        => string.Join(", ", _configuration.Providers.Select(p => $"'{p.Name}'"));
}
