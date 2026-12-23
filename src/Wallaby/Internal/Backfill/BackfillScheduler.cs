using Microsoft.Extensions.Logging;
using Wallaby.Abstractions;
using Wallaby.Diagnostics;
using Wallaby.Internal.State;

namespace Wallaby.Internal.Backfill;

/// <summary>Options governing automatic backfills.</summary>
internal sealed class BackfillSchedulerOptions
{
    /// <summary>Backfill a newly declared table that has no recorded state.</summary>
    public bool AutoBackfillNewTables { get; init; } = true;

    /// <summary>Re-backfill a completed table when its declared transform version changed.</summary>
    public bool AutoBackfillOnVersionChange { get; init; } = true;
}

/// <summary>What the scheduler should do for a table.</summary>
internal enum BackfillAction
{
    Skip,
    Fresh,  // start from the beginning (new table, requested, or version changed)
    Resume, // continue an interrupted backfill from its cursor
}

/// <summary>The scheduler's decision for a table: the action, and whether a sink purge precedes it.</summary>
internal readonly record struct BackfillDecision(BackfillAction Action, bool Purge);

/// <summary>
/// Decides which tables need backfilling at startup (and on demand) and runs them via the coordinator.
/// Automatic triggers: a new table, a changed transform version, an interrupted (in-progress) backfill;
/// manual triggers: a state row marked <see cref="BackfillStatus.Requested"/> by the backfill manager.
/// Intended to run on the leader.
/// <para>Each table is isolated, mirroring the fan-out queue: a failure backs off that table alone
/// (persisted attempts/backoff in <c>wallaby.backfill_state</c>) and the other tables keep running.</para>
/// </summary>
internal sealed class BackfillScheduler(
    IReadOnlyList<BackfillTable> tables,
    IBackfillStateStore store,
    WatermarkBackfillCoordinator coordinator,
    SinkPurgeRunner purger,
    BackfillSchedulerOptions options,
    ILogger logger,
    WallabyStatus? status = null,
    IBackfillRowEstimator? estimator = null)
{
    // Base delay before retrying after a failed scheduler pass (the store itself unreachable;
    // individual table failures are handled per table), growing exponentially to a cap.
    private static readonly TimeSpan BaseErrorRetryDelay = TimeSpan.FromSeconds(1);

    /// <summary>
    /// Run for the lifetime of leadership: an initial due pass, then serve manual backfill requests
    /// as they arrive. Woken by the backfill notify channel; <paramref name="pollInterval"/> is only
    /// the safety net for a missed notification, and the wait shortens to the soonest backed-off
    /// table's retry time. Requests are checked before each wait, so one arriving during a pass is
    /// never stranded until the poll. Never faults the leader: a failing pass retries with backoff.
    /// </summary>
    public async Task RunAsync(TimeSpan pollInterval, CancellationToken ct)
    {
        await using var signal = store.Subscribe();
        var mappedNames = tables.Select(t => t.Table.QualifiedName).ToHashSet(StringComparer.Ordinal);
        var warnedUnknown = new HashSet<string>(StringComparer.Ordinal);
        var errorBackoff = new RetryBackoff(BaseErrorRetryDelay);

        var passDue = true; // the initial due pass
        DateTimeOffset? nextRetryAt = null;
        while (!ct.IsCancellationRequested)
        {
            try
            {
                if (passDue)
                {
                    nextRetryAt = await RunDueBackfillsAsync(ct);
                    if (status is not null)
                    {
                        // The failure counter mirrors the worst pending table's persisted attempts, so a
                        // clean pass can't mask a failing table that is merely backed off right now.
                        status.SetBackfillStreak(await store.MaxAttemptsAsync(ct));
                    }
                    errorBackoff.Reset();
                }

                var requested = await store.ListRequestedAsync(ct);

                // A request naming a table no mapping captures sits queued until a mapping for it deploys.
                // That is legal (requests may precede a deploy), but a typo would wait forever silently, so
                // each unknown name is called out once per leadership term.
                foreach (var name in requested)
                {
                    if (!mappedNames.Contains(name) && warnedUnknown.Add(name))
                    {
                        logger.UnknownBackfillRequested(name);
                    }
                }

                var due = requested.Count(mappedNames.Contains);
                passDue = due > 0 || (nextRetryAt is { } retryAt && retryAt <= DateTimeOffset.UtcNow);
                if (due > 0)
                {
                    logger.BackfillRequestsObserved(due);
                }
                else if (!passDue)
                {
                    var wait = pollInterval;
                    if (nextRetryAt is { } retry)
                    {
                        var until = retry - DateTimeOffset.UtcNow;
                        if (until < wait)
                        {
                            wait = until > TimeSpan.Zero ? until : TimeSpan.Zero;
                        }
                    }
                    await signal.WaitAsync(wait, ct);
                }
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                logger.SchedulerPassFailed(ex);
                status?.RecordBackfillPassFailure($"{ex.GetType().Name}: {ex.Message}");
                try { await Task.Delay(errorBackoff.Next(), ct); }
                catch (OperationCanceledException) { break; }
                passDue = true;
            }
        }
    }

    /// <summary>
    /// Run every table that is due right now. Returns the soonest time a backed-off (failing) table
    /// becomes due again, or null when none is pending a retry.
    /// </summary>
    public async Task<DateTimeOffset?> RunDueBackfillsAsync(CancellationToken ct)
    {
        DateTimeOffset? nextRetryAt = null;
        void TrackRetry(DateTimeOffset at)
            => nextRetryAt = nextRetryAt is { } current && current <= at ? current : at;

        // One read for every table's state instead of one round-trip per mapped table.
        var states = new Dictionary<string, BackfillState>();
        foreach (var row in await store.ListAsync(ct))
        {
            states[row.TableQualifiedName] = row;
        }

        // Decide every table before anything runs: a purge empties destinations other tables may
        // share, so those tables have to be known (and queued) before the first purge.
        var plans = new Dictionary<string, BackfillDecision>(StringComparer.Ordinal);
        foreach (var table in tables)
        {
            var qualifiedName = table.Table.QualifiedName;
            var state = states.GetValueOrDefault(qualifiedName);
            var decision = Decide(
                state, table.TransformVersion, table.PurgeOnVersionChange, options, table.TargetKeys, table.TargetVersions);
            if (decision.Action == BackfillAction.Skip)
            {
                if (state?.Status == BackfillStatus.Completed)
                {
                    // A table completed before destinations or versions were recorded adopts its current
                    // ones, and a destination no mapping delivers to any more is forgotten.
                    var syncTargets = NeedsTargetSync(table.TargetKeys, state.CompletedTargets);
                    var syncVersions = NeedsVersionSync(state, table);
                    if (syncTargets || syncVersions)
                    {
                        await store.SetTargetsAsync(
                            qualifiedName,
                            syncTargets ? table.TargetKeys : state.CompletedTargets ?? [],
                            syncVersions ? table.TargetVersions : state.TargetVersions,
                            ct);
                    }
                }
                continue;
            }
            if (InBackoff(state, out var notBefore))
            {
                // In failure backoff; due again when it expires (a manual request during the window
                // is served then, not immediately).
                TrackRetry(notBefore);
                continue;
            }
            plans[qualifiedName] = decision;
        }

        await PurgeAsync(plans, states, TrackRetry, ct);

        foreach (var table in tables)
        {
            var qualifiedName = table.Table.QualifiedName;
            if (!plans.TryGetValue(qualifiedName, out var decision))
            {
                continue;
            }

            try
            {
                // The tables before this one can have run for hours, so the row may have been requested or
                // cancelled since the pass decided. Such a change wins, and the next pass acts on it.
                var planned = states.GetValueOrDefault(qualifiedName);
                bool current;
                if (decision.Action == BackfillAction.Fresh)
                {
                    // Reset the cursor so the coordinator starts from the beginning. The save clears a
                    // durable purge mark, so a resumed backfill never purges away its own delivered chunks.
                    current = await store.TryStartAsync(
                        new BackfillState(
                            qualifiedName, BackfillStatus.InProgress, table.TransformVersion, 0,
                            DateTimeOffset.UtcNow)
                        {
                            EstimatedRows = estimator is null ? null : await estimator.EstimateAsync(table.Table, ct),
                            RunTargets = table.TargetKeys,
                            TargetVersions = table.TargetVersions,
                        },
                        planned, ct);
                }
                else
                {
                    var now = await store.GetAsync(qualifiedName, ct);
                    current = now?.Status == planned?.Status && now?.UpdatedAt == planned?.UpdatedAt;
                }
                if (!current)
                {
                    logger.BackfillSuperseded(qualifiedName);
                    TrackRetry(DateTimeOffset.UtcNow);
                    continue;
                }

                logger.BackfillScheduled(decision.Action, qualifiedName, table.TransformVersion);
                await coordinator.BackfillTableAsync(table.Table, ct);
                await store.ClearFailureAsync(qualifiedName, ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                TrackRetry(await FailAsync(qualifiedName, states.GetValueOrDefault(qualifiedName), ex, ct));
            }
        }
        return nextRetryAt;
    }

    /// <summary>
    /// Serve the pass's purges before any backfill runs. Every other table delivering to a destination
    /// about to be emptied is queued for a fresh backfill first, so a crash after the purge cannot lose
    /// its documents; each destination is then purged once. Purging before the snapshot read converges:
    /// the snapshot re-upserts every row that exists at read time, and live changes win over snapshot
    /// rows within each chunk window. A crash before a table's fresh-run save re-detects the purge and
    /// repeats it (idempotent). A table whose purge failed leaves the plans and does not run this pass.
    /// </summary>
    private async Task PurgeAsync(
        Dictionary<string, BackfillDecision> plans, Dictionary<string, BackfillState> states,
        Action<DateTimeOffset> trackRetry, CancellationToken ct)
    {
        var purging = tables
            .Where(t => plans.TryGetValue(t.Table.QualifiedName, out var d) && d is { Action: BackfillAction.Fresh, Purge: true })
            .ToList();
        if (purging.Count == 0)
        {
            return;
        }

        var destinations = purging
            .SelectMany(t => t.PurgeTargets).Where(purger.CanPurge).Select(t => t.Key)
            .ToHashSet(StringComparer.Ordinal);
        foreach (var table in tables)
        {
            var qualifiedName = table.Table.QualifiedName;
            if (purging.Contains(table) || !table.PurgeTargets.Any(t => purger.CanPurge(t) && destinations.Contains(t.Key)))
            {
                continue;
            }
            if (plans.TryGetValue(qualifiedName, out var planned) && planned.Action == BackfillAction.Fresh)
            {
                continue; // already starting from the beginning, after the purge
            }

            // Requested even when cancelled or mid-run, and run this pass even in failure backoff: its
            // documents are about to be removed.
            await store.RequestAsync(qualifiedName, purge: false, ct);
            logger.BackfillRequestedForSharedPurge(qualifiedName);
            var requested = await store.GetAsync(qualifiedName, ct);
            if (requested is not { Status: BackfillStatus.Requested, Purge: false })
            {
                // Cancelled again, or its own purge is due as well: the next pass decides.
                plans.Remove(qualifiedName);
                trackRetry(DateTimeOffset.UtcNow);
                continue;
            }
            states[qualifiedName] = requested;
            plans[qualifiedName] = new BackfillDecision(BackfillAction.Fresh, Purge: false);
        }

        var purged = new HashSet<string>(StringComparer.Ordinal);
        foreach (var table in purging)
        {
            var qualifiedName = table.Table.QualifiedName;
            try
            {
                await purger.PurgeAsync(table, ct, purged);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                plans.Remove(qualifiedName);
                trackRetry(await FailAsync(qualifiedName, states.GetValueOrDefault(qualifiedName), ex, ct));
            }
        }
    }

    // Left to escape, one failing table would fault the whole leader session and stall CDC for every
    // table; instead it backs off alone and the pass moves on.
    private async Task<DateTimeOffset> FailAsync(
        string qualifiedName, BackfillState? state, Exception ex, CancellationToken ct)
    {
        var error = $"{ex.GetType().Name}: {ex.Message}";
        var attempt = (state?.Attempts ?? 0) + 1;
        logger.BackfillTableFailed(qualifiedName, attempt, ex);
        status?.RecordBackfillTableFailure(error, attempt);
        return await store.FailAsync(qualifiedName, error, ct);
    }

    private static bool InBackoff(BackfillState? state, out DateTimeOffset notBefore)
    {
        notBefore = state?.NextAttemptAt ?? default;
        return notBefore > DateTimeOffset.UtcNow;
    }

    private static bool Covers(IReadOnlyCollection<string> have, IReadOnlyCollection<string> need)
        => need.All(have.Contains);

    // Nothing recorded yet, or the current set dropped a destination. A current set with a destination
    // the record lacks is left alone: that is a pending backfill, not something to record as done.
    private static bool NeedsTargetSync(IReadOnlyList<string> current, IReadOnlyList<string>? recordedTargets)
        => recordedTargets is null
            ? current.Count > 0
            : Covers(recordedTargets, current) && recordedTargets.Count != current.Count;

    // The same rule for versions. A changed version is left alone too: it is a backfill that is switched off.
    private static bool NeedsVersionSync(BackfillState state, BackfillTable table)
        => table.TargetVersions is { } current
           && !VersionChanged(state, table.TransformVersion, current)
           && (state.TargetVersions is not { } recorded
               || (recorded.Count != current.Count && current.Keys.All(recorded.ContainsKey)));

    // A destination on one side only is a mapping added (a target backfill's business) or removed (nothing to
    // redo). Without per-destination versions on both sides the composites are compared.
    private static bool VersionChanged(
        BackfillState state, string? declaredVersion, IReadOnlyDictionary<string, string?>? currentVersions)
        => currentVersions is null || state.TargetVersions is not { } recorded
            ? state.TransformVersion != declaredVersion
            : currentVersions.Any(v => recorded.TryGetValue(v.Key, out var version) && version != v.Value);

    /// <summary>
    /// Pure decision used by the scheduler (separated for testability). <paramref name="currentTargets"/>
    /// are the destinations the table's mappings deliver to now, and <paramref name="currentVersions"/> their
    /// declared versions; with no current set the destinations play no part.
    /// </summary>
    public static BackfillDecision Decide(
        BackfillState? state, string? declaredVersion, bool purgeOnVersionChange, BackfillSchedulerOptions options,
        IReadOnlyList<string>? currentTargets = null, IReadOnlyDictionary<string, string?>? currentVersions = null)
    {
        if (state is null)
        {
            return new(options.AutoBackfillNewTables ? BackfillAction.Fresh : BackfillAction.Skip, Purge: false);
        }

        var versionChanged = options.AutoBackfillOnVersionChange
            && VersionChanged(state, declaredVersion, currentVersions);
        return state.Status switch
        {
            BackfillStatus.Requested => new(BackfillAction.Fresh, state.Purge),
            // The chunks already delivered carry the old version, so the run starts over.
            BackfillStatus.InProgress when versionChanged => new(BackfillAction.Fresh, purgeOnVersionChange),
            // A destination added mid-run missed the chunks already delivered, so the run starts over.
            // So does a run with no recorded destinations, which cannot show what it has reached.
            BackfillStatus.InProgress when currentTargets is { Count: > 0 }
                && (state.RunTargets is not { } run || !Covers(run, currentTargets))
                => new(BackfillAction.Fresh, Purge: false),
            // Re-purging mid-run would delete the chunks the run already delivered.
            BackfillStatus.InProgress => new(BackfillAction.Resume, Purge: false),
            // A cancelled table stays skipped (even on a version change) until a new request marks it
            // Requested again.
            BackfillStatus.Cancelled => new(BackfillAction.Skip, Purge: false),
            // A version-change Fresh fires from a Completed row (its flag is false; completion clears
            // it), so the purge intent comes from the mappings' opt-in.
            BackfillStatus.Completed when versionChanged
                => new(BackfillAction.Fresh, state.Purge || purgeOnVersionChange),
            // A destination no completed backfill has reached is empty, so nothing is purged for it.
            // With nothing recorded the table predates the record and adopts its current set instead.
            BackfillStatus.Completed when options.AutoBackfillOnVersionChange && currentTargets is not null
                && state.CompletedTargets is { Count: > 0 } completed && !Covers(completed, currentTargets)
                => new(BackfillAction.Fresh, Purge: false),
            _ => new(BackfillAction.Skip, Purge: false),
        };
    }
}

internal static partial class BackfillSchedulerLog
{
    [LoggerMessage(Level = LogLevel.Information, Message = "Backfill {Action} for {Table} (version {Version}).")]
    internal static partial void BackfillScheduled(this ILogger logger, BackfillAction action, string table, string? version);

    [LoggerMessage(Level = LogLevel.Information, Message = "Backfill requested for {Table}: it shares a sink destination that is about to be purged for another table's backfill.")]
    internal static partial void BackfillRequestedForSharedPurge(this ILogger logger, string table);

    [LoggerMessage(Level = LogLevel.Information, Message = "The backfill state of {Table} was changed by a request or cancellation while this pass was running; the next pass serves it.")]
    internal static partial void BackfillSuperseded(this ILogger logger, string table);

    [LoggerMessage(Level = LogLevel.Information, Message = "{Count} manual backfill request(s) observed; running a scheduler pass.")]
    internal static partial void BackfillRequestsObserved(this ILogger logger, int count);

    [LoggerMessage(Level = LogLevel.Warning, Message = "A backfill of {Table} is requested, but no mapping captures that table. The request stays queued until a mapping for it deploys; if the name is wrong, cancel it (IWallabyBackfillManager or WallabyControlClient, CancelBackfillAsync).")]
    internal static partial void UnknownBackfillRequested(this ILogger logger, string table);

    [LoggerMessage(Level = LogLevel.Error, Message = "Backfill of {Table} failed (attempt {Attempt}); it will retry with backoff while other tables continue.")]
    internal static partial void BackfillTableFailed(this ILogger logger, string table, int attempt, Exception ex);

    [LoggerMessage(Level = LogLevel.Error, Message = "Backfill scheduler pass failed; retrying.")]
    internal static partial void SchedulerPassFailed(this ILogger logger, Exception ex);
}
