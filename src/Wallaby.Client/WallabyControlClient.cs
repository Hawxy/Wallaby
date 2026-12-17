using System.Diagnostics;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using Wallaby.Client.Internal;

namespace Wallaby.Client;

/// <summary>
/// Remote control plane for a Wallaby installation, mediated entirely through its Postgres database — no
/// Wallaby host reference or running node required. Suspension durably drops every replication slot
/// Wallaby manages (primary and external) so platforms like RDS/Aurora can run a major-version upgrade,
/// and persists across restarts until <see cref="ResumeAsync(CancellationToken)"/>; on resume, Wallaby recreates its slots
/// and re-backfills every mapped table to converge sinks. Backfills can also be requested directly via
/// <see cref="RequestBackfillAsync(string, CancellationToken)"/>, addressed by schema-qualified table name.
/// <para>
/// The client performs no DDL; the Wallaby host creates and migrates the <c>wallaby</c> schema at startup.
/// Against a database no host has run on, reads (<see cref="GetStateAsync"/>,
/// <see cref="GetBackfillStatusAsync"/>) report Running and empty, revocations
/// (<see cref="ResumeAsync(CancellationToken)"/>, <see cref="CancelBackfillAsync"/>) return false as there is
/// nothing to undo, and requests (suspend, backfill, widen, restore) throw
/// <see cref="WallabySchemaVersionException"/> because they need a current host to act on them.
/// </para>
/// </summary>
public sealed class WallabyControlClient : IAsyncDisposable
{
    private static readonly TimeSpan PollInterval = TimeSpan.FromSeconds(1);

    private readonly NpgsqlDataSource _dataSource;
    private readonly NpgsqlDataSource? _ownedDataSource;
    private readonly ILogger<WallabyControlClient> _logger;

    // The database's wallaby.schema_version ledger value, cached once it reaches the version this
    // build knows; below that it is re-read on demand (a host may migrate the schema at any time).
    private int _schemaVersion;

    /// <summary>Create a client over an existing data source. The data source is not disposed with the client.</summary>
    public WallabyControlClient(NpgsqlDataSource dataSource, ILogger<WallabyControlClient>? logger = null)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        _dataSource = TargetPrimary(dataSource);
        _logger = logger ?? NullLogger<WallabyControlClient>.Instance;
    }

    /// <summary>
    /// Create a client that owns a pooled data source built from <paramref name="connectionString"/>
    /// (the same database Wallaby is configured against), disposed with the client.
    /// </summary>
    public WallabyControlClient(string connectionString, ILogger<WallabyControlClient>? logger = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        _ownedDataSource = NpgsqlDataSource.Create(connectionString);
        _dataSource = TargetPrimary(_ownedDataSource);
        _logger = logger ?? NullLogger<WallabyControlClient>.Instance;
    }

    // Every control operation writes, so a multi-host data source is pinned to the primary.
    private static NpgsqlDataSource TargetPrimary(NpgsqlDataSource dataSource)
        => dataSource is NpgsqlMultiHostDataSource multiHost
            ? multiHost.WithTargetSession(TargetSessionAttributes.Primary)
            : dataSource;

    /// <summary>
    /// Suspend the Wallaby installation: persist the request, signal any running host, and (by default)
    /// wait until every managed replication slot is verified dropped. If no host acts within
    /// <see cref="WallabySuspendOptions.HostGracePeriod"/>, this client drops the slots itself. The
    /// suspension survives restarts and the database outage during an engine upgrade; it ends only with
    /// <see cref="ResumeAsync(CancellationToken)"/>.
    /// </summary>
    /// <exception cref="WallabySchemaVersionException">
    /// The database's wallaby schema is older than this client requires (or no Wallaby host has ever
    /// run against it): deploy a newer host first; it migrates the schema at startup.
    /// </exception>
    /// <exception cref="WallabyControlTimeoutException">
    /// The <see cref="WallabySuspendOptions.Timeout"/> expired before every slot was dropped — typically a
    /// consumer actively streaming from a managed slot (e.g. a Wallaby version without suspension support,
    /// or a third-party tool on an external slot). The request stays persisted.
    /// </exception>
    public async Task<WallabyControlState> SuspendAsync(
        WallabySuspendOptions? options = null, CancellationToken ct = default)
    {
        options ??= new WallabySuspendOptions();
        await RequireCurrentSchemaAsync(ct);
        var transitioned = await ControlOperations.RequestSuspendAsync(
            _dataSource, ControlContract.OriginClient, options.Reason,
            options.RequestedBy ?? Environment.MachineName, ct);
        _logger.SuspendRequested(transitioned);

        if (!options.WaitForCompletion)
        {
            return await GetStateAsync(ct);
        }

        return await AwaitCompletionAsync(
            options.HostGracePeriod, options.Timeout, options.Progress,
            isCompleteAsync: (state, _) => Task.FromResult(
                (state.State == WallabySuspensionState.Suspended && state.Slots.All(s => !s.ExistsOnServer))
                // Resumed underneath us (another operator, or a host deployed without suspension in
                // mind); report reality rather than fighting over the state.
                || state.State == WallabySuspensionState.Running),
            // Past the grace period, any slot still (or newly) on the server is dropped from here.
            // Covers no host running, a finalizer crash, and a slot recreated by an old-version node.
            fallbackAsync: async token =>
            {
                _logger.ClientFinalizing();
                await ControlOperations.FinalizeSuspensionAsync(_dataSource, PollInterval, _logger, token);
            },
            timeoutMessage: state =>
                $"Suspension did not complete within {options.Timeout}. Last observed state: {state.State}; " +
                $"slots still on the server: {string.Join(", ", state.Slots.Where(s => s.ExistsOnServer).Select(s => s.SlotName))}. " +
                "An actively streamed slot cannot be dropped — stop its consumer (or upgrade Wallaby nodes to a " +
                "suspension-aware version) and retry; the request stays persisted.",
            ct);
    }

    /// <summary>
    /// End a suspension: Wallaby nodes wake, recreate their slots and publications, and re-backfill every
    /// mapped table (external-slot consumers must re-sync on their own). Returns once the state reads
    /// <see cref="WallabySuspensionState.Running"/> — slot recreation happens asynchronously on the next
    /// leader election; watch it via <see cref="GetStateAsync"/>. A no-op when nothing is suspended.
    /// Note: nodes deployed with the <c>Suspend()</c> builder flag re-assert their suspension — deploy
    /// them without the flag instead of resuming remotely.
    /// </summary>
    public Task<WallabyControlState> ResumeAsync(CancellationToken ct = default)
        => ResumeAsync(purge: false, ct);

    /// <summary>
    /// End a suspension, optionally purging sink destinations ahead of the re-backfill that serves the
    /// resume. A plain re-backfill only upserts current rows, so documents whose deletes were committed
    /// while suspended (no slot existed to stream them) would linger in sinks; <paramref name="purge"/>
    /// empties each mapped destination first so the re-backfill converges sinks to exactly the current
    /// table contents (sinks must implement <c>ISinkPurger</c>; others are skipped with a warning, and
    /// destinations are temporarily incomplete while their re-backfill runs). The purge request is
    /// persisted with the resume itself and consumed by the repair, so it survives restarts; when
    /// nothing is suspended, neither the resume nor the purge takes effect. See
    /// <see cref="ResumeAsync(CancellationToken)"/> for the resume semantics.
    /// </summary>
    public async Task<WallabyControlState> ResumeAsync(bool purge, CancellationToken ct = default)
    {
        var transitioned = await ControlOperations.ResumeAsync(
            _dataSource, configurationOriginOnly: false, ct, purge: purge);
        _logger.ResumeRequested(transitioned, purge);
        return await GetStateAsync(ct);
    }

    /// <summary>
    /// Read the current control-plane state: suspension status and every managed slot joined with its
    /// live server state. Never requires DDL rights and works against any schema vintage: the column
    /// set adapts to the ledger version, and a database without the control table reads as
    /// <see cref="WallabySuspensionState.Running"/>.
    /// </summary>
    public async Task<WallabyControlState> GetStateAsync(CancellationToken ct = default)
    {
        var version = await GetSchemaVersionAsync(ct);
        var row = await ControlOperations.ReadAsync(
            _dataSource, includeWidening: version >= ControlContract.WideningSchemaVersion, ct);
        var slots = await ControlOperations.ListManagedSlotsAsync(_dataSource, ct);
        return Map(row, slots);
    }

    private async Task<int> GetSchemaVersionAsync(CancellationToken ct)
    {
        if (_schemaVersion < ControlContract.ClientSchemaVersion)
        {
            _schemaVersion = await ControlOperations.GetSchemaVersionAsync(_dataSource, ct);
        }
        return _schemaVersion;
    }

    /// <summary>
    /// The single schema gate for requests (suspend, backfill, widen, restore): refuse with the found
    /// version, so every request behaves uniformly against an older or never-initialized database.
    /// </summary>
    private async Task RequireCurrentSchemaAsync(CancellationToken ct)
    {
        var version = await GetSchemaVersionAsync(ct);
        if (version >= ControlContract.ClientSchemaVersion)
        {
            return;
        }

        throw new WallabySchemaVersionException(version, ControlContract.ClientSchemaVersion, version == 0
            ? "This database has no wallaby.schema_version ledger: no Wallaby host recent enough for " +
              "remote control has run against it. Deploy a Wallaby host first — it creates and migrates " +
              "the wallaby schema at startup."
            : $"This database's wallaby schema is at version {version}; this operation requires version " +
              $"{ControlContract.ClientSchemaVersion} or newer. Deploy a newer Wallaby host first — it migrates " +
              "the schema at startup.");
    }

    /// <summary>
    /// Temporarily widen every Wallaby-managed publication to plain whole-table membership (no column
    /// lists), so schema migrations refused over publication column lists or row filters
    /// (<c>cannot alter type of a column used by a publication...</c>) can run without suspending:
    /// no slot drop, no capture gap, no re-backfill. A running host applies the change by bouncing its
    /// leader session (an atomic <c>SET TABLE</c>, streaming pauses for one re-election); with no host
    /// running, this client rewrites the publications itself after
    /// <see cref="WallabyWidenOptions.HostGracePeriod"/>. While widened, deliberately excluded columns
    /// are published; restore the narrow lists with <see cref="RestorePublicationsAsync"/> once the
    /// migration is done. Unmanaged publications (<c>ManagePublicationTables = false</c>) are never
    /// touched. Idempotent when already widened.
    /// </summary>
    /// <exception cref="WallabySchemaVersionException">
    /// The database's wallaby schema is older than this client requires (or no Wallaby host has ever
    /// run against it): deploy a newer host first; it migrates the schema at startup.
    /// </exception>
    /// <exception cref="WallabySuspendedException">
    /// The installation is suspended. A suspension already drops the managed publications, so blocked
    /// migrations run now.
    /// </exception>
    /// <exception cref="WallabyControlTimeoutException">
    /// The <see cref="WallabyWidenOptions.Timeout"/> expired while some managed publication still
    /// carries a column list or row filter. The request stays persisted.
    /// </exception>
    public async Task<WallabyControlState> WidenPublicationsAsync(
        WallabyWidenOptions? options = null, CancellationToken ct = default)
    {
        options ??= new WallabyWidenOptions();
        await RequireCurrentSchemaAsync(ct);
        var transitioned = await ControlOperations.RequestWidenAsync(
            _dataSource, options.RequestedBy ?? Environment.MachineName, ct);
        _logger.WidenRequested(transitioned);

        if (!transitioned)
        {
            var current = await GetStateAsync(ct);
            if (current.State != WallabySuspensionState.Running)
            {
                throw new WallabySuspendedException(
                    "The installation is suspended; widening is refused because a suspension already " +
                    "drops the managed publications — blocked schema migrations run freely now. Run the " +
                    "migration, or ResumeAsync first if you meant to widen instead of suspending.",
                    current);
            }
            // Already widened: idempotent, fall through so the wait still verifies completion.
        }

        if (!options.WaitForCompletion)
        {
            return await GetStateAsync(ct);
        }

        IReadOnlyList<string> narrowed = [];
        return await AwaitCompletionAsync(
            options.HostGracePeriod, options.Timeout, options.Progress,
            isCompleteAsync: async (state, token) =>
            {
                if (!state.PublicationsWidened)
                {
                    // Restored (or never set: resumed/suspended race) underneath us; report reality
                    // rather than fighting over the flag.
                    return true;
                }
                narrowed = await ControlOperations.ListNarrowedPublicationsAsync(_dataSource, token);
                return narrowed.Count == 0;
            },
            // Past the grace period, any still-narrowed managed publication is rewritten from here.
            // Covers no host running; harmless against a live host applying it concurrently.
            fallbackAsync: async token =>
            {
                _logger.ClientWidening();
                await ControlOperations.WidenPublicationsDirectAsync(_dataSource, _logger, token);
            },
            timeoutMessage: _ =>
                $"Publication widening did not complete within {options.Timeout}. Publications still " +
                $"carrying a column list or row filter: {string.Join(", ", narrowed)}. The request stays " +
                "persisted; a running host applies it on its next leader term.",
            ct);
    }

    /// <summary>
    /// End a publication widening: clear the flag so the next leader term's reconcile restores the
    /// narrow column lists. Returns immediately with the current state; nothing blocks on the
    /// re-narrowing (it lands within seconds when a host is running, or on the next host startup
    /// otherwise; watch it via <see cref="GetStateAsync"/> and each slot's
    /// <see cref="WallabyManagedSlot.PublicationNarrowed"/>). Only a host restores: the narrow lists
    /// come from the captured model, which this client doesn't have. A no-op when nothing is widened.
    /// </summary>
    /// <exception cref="WallabySchemaVersionException">
    /// The database's wallaby schema is older than this client requires; nothing it could have widened.
    /// </exception>
    public async Task<WallabyControlState> RestorePublicationsAsync(CancellationToken ct = default)
    {
        await RequireCurrentSchemaAsync(ct);
        var transitioned = await ControlOperations.RestoreWidenAsync(_dataSource, ct);
        _logger.RestoreRequested(transitioned);
        return await GetStateAsync(ct);
    }

    /// <summary>
    /// Request a (re)backfill of <paramref name="tableQualifiedName"/> (schema-qualified, e.g.
    /// <c>public.orders</c>). The request is persisted — it survives restarts and is served by whichever
    /// node holds leadership, signalled instantly via LISTEN/NOTIFY. A request made while the table is
    /// already backfilling wins: the table re-runs from the start. A request for a table Wallaby does not
    /// capture stays <see cref="WallabyBackfillStatus.Requested"/> until a mapping for it deploys.
    /// </summary>
    /// <exception cref="WallabySchemaVersionException">
    /// The database's wallaby schema is older than this client requires (or no Wallaby host has ever
    /// run against it): deploy a newer host first; it migrates the schema at startup.
    /// </exception>
    public Task RequestBackfillAsync(string tableQualifiedName, CancellationToken ct = default)
        => RequestBackfillAsync(tableQualifiedName, purge: false, ct);

    /// <summary>
    /// Request a (re)backfill of <paramref name="tableQualifiedName"/>, optionally purging sink
    /// destinations first so the backfill converges them to exactly the current table contents
    /// (sinks must implement <c>ISinkPurger</c>; see <see cref="RequestBackfillAsync(string, CancellationToken)"/>
    /// for the request semantics).
    /// </summary>
    /// <exception cref="WallabySchemaVersionException">
    /// The database's wallaby schema is older than this client requires (or no Wallaby host has ever
    /// run against it): deploy a newer host first; it migrates the schema at startup.
    /// </exception>
    public async Task RequestBackfillAsync(string tableQualifiedName, bool purge, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tableQualifiedName);
        await RequireCurrentSchemaAsync(ct);
        await BackfillOperations.RequestAsync(_dataSource, tableQualifiedName, purge, ct);
        _logger.BackfillRequested(tableQualifiedName, purge);
    }

    /// <summary>
    /// Cancel a queued backfill request for <paramref name="tableQualifiedName"/> before the leader
    /// serves it, clearing any pending purge mark with it. Returns false when the table has no queued
    /// request (never requested, already served, or no host has ever run against the database).
    /// Best-effort: a request the leader has already begun serving proceeds; a backfill already
    /// running is not interrupted (though a re-run request queued behind it is withdrawn).
    /// </summary>
    public async Task<bool> CancelBackfillAsync(string tableQualifiedName, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tableQualifiedName);
        var cancelled = await BackfillOperations.CancelAsync(_dataSource, tableQualifiedName, ct);
        _logger.BackfillCancelled(tableQualifiedName, cancelled);
        return cancelled;
    }

    /// <summary>
    /// The backfill state of every tracked table. Empty for a database no Wallaby host has run against.
    /// </summary>
    public async Task<IReadOnlyList<WallabyBackfillState>> GetBackfillStatusAsync(CancellationToken ct = default)
    {
        var rows = await BackfillOperations.ListStatesAsync(_dataSource, ct);
        return rows
            .Select(r => new WallabyBackfillState(
                r.TableQualified, ParseBackfillStatus(r.Status), r.RowsCopied, r.UpdatedAt)
            {
                EstimatedRows = r.EstimatedRows,
                StartedAt = r.StartedAt,
                Attempts = r.Attempts,
                NextAttemptAt = r.Attempts > 0 ? r.NextAttemptAt : null,
                LastError = r.LastError,
            })
            .ToList();
    }

    /// <summary>
    /// The wait loop shared by every operation that persists a request and waits for the installation
    /// to converge: polls the state once per second, reports progress, completes when
    /// <paramref name="isCompleteAsync"/> says so, hands the work to this client via
    /// <paramref name="fallbackAsync"/> on every pass once the host grace period elapses, and converts
    /// deadline expiry into a <see cref="WallabyControlTimeoutException"/> carrying the last state.
    /// </summary>
    private async Task<WallabyControlState> AwaitCompletionAsync(
        TimeSpan hostGracePeriod,
        TimeSpan timeout,
        IProgress<WallabyControlState>? progress,
        Func<WallabyControlState, CancellationToken, Task<bool>> isCompleteAsync,
        Func<CancellationToken, Task> fallbackAsync,
        Func<WallabyControlState, string> timeoutMessage,
        CancellationToken ct)
    {
        var start = Stopwatch.GetTimestamp();
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(ct);
        deadline.CancelAfter(timeout);
        WallabyControlState? state = null;
        try
        {
            while (true)
            {
                state = await GetStateAsync(deadline.Token);
                progress?.Report(state);
                if (await isCompleteAsync(state, deadline.Token))
                {
                    return state;
                }

                if (Stopwatch.GetElapsedTime(start) >= hostGracePeriod)
                {
                    await fallbackAsync(deadline.Token);
                    continue;
                }

                await Task.Delay(PollInterval, deadline.Token);
            }
        }
        catch (OperationCanceledException) when (deadline.IsCancellationRequested && !ct.IsCancellationRequested)
        {
            // A timeout before the first poll completed still reports a state (read outside the deadline).
            state ??= await GetStateAsync(ct);
            throw new WallabyControlTimeoutException(timeoutMessage(state), state);
        }
    }

    // Persisted names a newer host may have added map to the Unknown members instead of failing the read.
    internal static WallabyBackfillStatus ParseBackfillStatus(string status)
        => Enum.TryParse<WallabyBackfillStatus>(status, out var parsed) ? parsed : WallabyBackfillStatus.Unknown;

    internal static WallabyManagedSlotKind ParseSlotKind(string kind) => kind switch
    {
        "primary" => WallabyManagedSlotKind.Primary,
        "external" => WallabyManagedSlotKind.External,
        _ => WallabyManagedSlotKind.Unknown,
    };

    private static WallabyControlState Map(ControlRow? row, IReadOnlyList<ManagedSlotRow> slots)
    {
        var mapped = slots.Count == 0
            ? []
            : slots.Select(s => new WallabyManagedSlot(
                    s.SlotName, s.Publication, ParseSlotKind(s.Kind), s.ExistsOnServer, s.Active, s.RetainedWalBytes,
                    s.PublicationManaged, s.PublicationNarrowed, s.InvalidationReason))
                .ToList() as IReadOnlyList<WallabyManagedSlot>;
        if (row is null)
        {
            return new WallabyControlState(
                WallabySuspensionState.Running, WallabySuspensionOrigin.Client,
                null, null, null, null, null, mapped);
        }

        var state = row.State switch
        {
            ControlContract.StateRunning => WallabySuspensionState.Running,
            ControlContract.StateSuspendRequested => WallabySuspensionState.SuspendRequested,
            ControlContract.StateSuspended => WallabySuspensionState.Suspended,
            _ => WallabySuspensionState.Unknown,
        };
        var origin = row.Origin == ControlContract.OriginConfiguration
            ? WallabySuspensionOrigin.Configuration
            : WallabySuspensionOrigin.Client;
        return new WallabyControlState(
            state, origin, row.Reason, row.RequestedBy, row.RequestedAt, row.SuspendedAt, row.ResumedAt,
            mapped, row.PublicationsWidened, row.WidenedAt, row.WidenedBy, row.PurgeOnResume);
    }

    /// <summary>Disposes the data source when this client owns it (the connection-string constructor).</summary>
    public ValueTask DisposeAsync() => _ownedDataSource?.DisposeAsync() ?? ValueTask.CompletedTask;
}

/// <summary>Source-generated log messages for <see cref="WallabyControlClient"/>.</summary>
internal static partial class WallabyControlClientLog
{
    [LoggerMessage(Level = LogLevel.Information, Message = "Wallaby suspension requested (transitioned={Transitioned}).")]
    internal static partial void SuspendRequested(this ILogger logger, bool transitioned);

    [LoggerMessage(Level = LogLevel.Information, Message = "No Wallaby host finalized the suspension within the grace period; dropping the managed slots from this client.")]
    internal static partial void ClientFinalizing(this ILogger logger);

    [LoggerMessage(Level = LogLevel.Information, Message = "Wallaby resume requested (transitioned={Transitioned}, purge={Purge}).")]
    internal static partial void ResumeRequested(this ILogger logger, bool transitioned, bool purge);

    [LoggerMessage(Level = LogLevel.Information, Message = "Publication widening requested (transitioned={Transitioned}).")]
    internal static partial void WidenRequested(this ILogger logger, bool transitioned);

    [LoggerMessage(Level = LogLevel.Information, Message = "No Wallaby host applied the publication widening within the grace period; rewriting the managed publications from this client.")]
    internal static partial void ClientWidening(this ILogger logger);

    [LoggerMessage(Level = LogLevel.Information, Message = "Publication restore requested (transitioned={Transitioned}); the narrow column lists are reapplied by the next Wallaby leader term.")]
    internal static partial void RestoreRequested(this ILogger logger, bool transitioned);

    [LoggerMessage(Level = LogLevel.Information, Message = "Backfill requested for table {Table} (purge={Purge}).")]
    internal static partial void BackfillRequested(this ILogger logger, string table, bool purge);

    [LoggerMessage(Level = LogLevel.Information, Message = "Backfill cancel for table {Table} (withdrew a queued request={Cancelled}).")]
    internal static partial void BackfillCancelled(this ILogger logger, string table, bool cancelled);
}
