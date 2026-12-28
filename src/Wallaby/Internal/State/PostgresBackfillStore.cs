using System.Data;
using Npgsql;
using Wallaby.Abstractions;
using Wallaby.Client.Internal;
using Wallaby.Internal.Backfill;

namespace Wallaby.Internal.State;

/// <summary>Stores per-table backfill state in <c>wallaby.backfill_state</c>.</summary>
internal sealed class PostgresBackfillStore(NpgsqlDataSource dataSource) : IBackfillStateStore
{
    // Every column Read maps.
    private const string Columns =
        "table_qualified, status, transform_version, cursor_json, rows_copied, updated_at, purge, attempts, " +
        "next_attempt_at, last_error, estimated_rows, started_at, run_targets, completed_targets, target_versions";

    public async Task<BackfillState?> GetAsync(string tableQualifiedName, CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);

        await using var cmd = new NpgsqlCommand(
            $"SELECT {Columns} FROM wallaby.backfill_state WHERE table_qualified = @t",
            connection);
        cmd.Parameters.AddWithValue("t", tableQualifiedName);

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        return await reader.ReadAsync(ct) ? Read(reader) : null;
    }

    public async Task<IReadOnlyList<BackfillState>> ListAsync(CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);

        await using var cmd = new NpgsqlCommand(
            $"SELECT {Columns} FROM wallaby.backfill_state",
            connection);

        var results = new List<BackfillState>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            results.Add(Read(reader));
        }
        return results;
    }

    public async Task<bool> TryStartAsync(BackfillState state, BackfillState? expected, CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);

        // A fresh run also starts a fresh failure ledger (attempts, backoff, last_error reset) and a
        // fresh progress ledger (estimate and start time).
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO wallaby.backfill_state (table_qualified, status, transform_version, cursor_json, rows_copied, purge, updated_at, estimated_rows, started_at, run_targets, target_versions)
            VALUES (@t, @s, @v, @c::jsonb, @r, @p, now(), @e, now(), @rt, @tv::jsonb)
            ON CONFLICT (table_qualified) DO UPDATE
                SET status = EXCLUDED.status,
                    transform_version = EXCLUDED.transform_version,
                    cursor_json = EXCLUDED.cursor_json,
                    rows_copied = EXCLUDED.rows_copied,
                    purge = EXCLUDED.purge,
                    updated_at = EXCLUDED.updated_at,
                    attempts = 0,
                    next_attempt_at = now(),
                    last_error = NULL,
                    estimated_rows = EXCLUDED.estimated_rows,
                    started_at = EXCLUDED.started_at,
                    run_targets = EXCLUDED.run_targets,
                    target_versions = EXCLUDED.target_versions
                WHERE backfill_state.status = @expected_status AND backfill_state.updated_at = @expected_at
            """,
            connection);
        cmd.Parameters.AddWithValue("t", state.TableQualifiedName);
        cmd.Parameters.AddWithValue("s", state.Status.ToString());
        cmd.Parameters.AddWithValue("v", (object?)state.TransformVersion ?? DBNull.Value);
        cmd.Parameters.AddWithValue("c", (object?)state.CursorJson ?? DBNull.Value);
        cmd.Parameters.AddWithValue("r", state.RowsCopied);
        cmd.Parameters.AddWithValue("p", state.Purge);
        cmd.Parameters.AddWithValue("e", (object?)state.EstimatedRows ?? DBNull.Value);
        cmd.Parameters.Add(new NpgsqlParameter<string[]?>("rt", NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text)
        {
            TypedValue = state.RunTargets?.ToArray(),
        });
        cmd.Parameters.AddWithValue("tv", ToJson(state.TargetVersions));
        // With no expected row these are null, which matches nothing: only the insert can win.
        cmd.Parameters.Add(new NpgsqlParameter<string?>("expected_status", expected?.Status.ToString()));
        cmd.Parameters.Add(new NpgsqlParameter<DateTime?>("expected_at", expected?.UpdatedAt.UtcDateTime));
        return await cmd.ExecuteNonQueryAsync(ct) > 0;
    }

    public async Task SaveProgressAsync(
        string tableQualifiedName, BackfillStatus status, string? cursorJson, long rowsCopied, CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);

        // Progress owns only progress: transform_version keeps the value the fresh run started with,
        // and a purge mark is never touched. The guard makes the save lose to a concurrent manual
        // request: the row stays 'Requested' and the scheduler re-runs the table fresh. Completing
        // records the run's destinations as delivered in the same write.
        await using var cmd = new NpgsqlCommand(
            """
            UPDATE wallaby.backfill_state
            SET status = @s, cursor_json = @c::jsonb, rows_copied = @r, updated_at = now(),
                completed_targets = CASE WHEN @s = 'Completed' THEN coalesce(run_targets, completed_targets) ELSE completed_targets END
            WHERE table_qualified = @t AND status <> 'Requested'
            """,
            connection);
        cmd.Parameters.AddWithValue("t", tableQualifiedName);
        cmd.Parameters.AddWithValue("s", status.ToString());
        cmd.Parameters.AddWithValue("c", (object?)cursorJson ?? DBNull.Value);
        cmd.Parameters.AddWithValue("r", rowsCopied);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public Task RequestAsync(string tableQualifiedName, bool purge, CancellationToken ct)
        => BackfillOperations.RequestAsync(dataSource, tableQualifiedName, purge, ct);

    public Task<bool> CancelRequestAsync(string tableQualifiedName, CancellationToken ct)
        => BackfillOperations.CancelAsync(dataSource, tableQualifiedName, ct);

    public async Task<IReadOnlyList<string>> ListRequestedAsync(CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);

        // Backed-off rows are excluded so a request against a failing table doesn't hot-loop the
        // scheduler; it becomes due again when the backoff expires.
        await using var cmd = new NpgsqlCommand(
            "SELECT table_qualified FROM wallaby.backfill_state WHERE status = 'Requested' AND next_attempt_at <= now()",
            connection);

        var results = new List<string>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            results.Add(reader.GetString(0));
        }
        return results;
    }

    public async Task<DateTimeOffset> FailAsync(string tableQualifiedName, string error, CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);

        // Same schedule as the fan-out queue, computed in SQL from the persisted attempt count so it
        // survives restarts and leader changes.
        await using var cmd = new NpgsqlCommand(
            """
            UPDATE wallaby.backfill_state
            SET attempts = attempts + 1,
                last_error = @e,
                next_attempt_at = now() + least(@base * power(2, least(attempts, 16)), @max),
                updated_at = now()
            WHERE table_qualified = @t
            RETURNING next_attempt_at
            """,
            connection);
        cmd.Parameters.AddWithValue("t", tableQualifiedName);
        cmd.Parameters.AddWithValue("e", error);
        cmd.Parameters.AddWithValue("base", FailureBackoff.BaseDelay);
        cmd.Parameters.AddWithValue("max", FailureBackoff.MaxDelay);

        // No row can only mean the run failed before its fresh-run save; retry after the base delay.
        var nextAttempt = await cmd.ExecuteScalarAsync(ct);
        return nextAttempt is DateTime at
            ? new DateTimeOffset(DateTime.SpecifyKind(at, DateTimeKind.Utc))
            : DateTimeOffset.UtcNow + FailureBackoff.BaseDelay;
    }

    public Task ClearFailureAsync(string tableQualifiedName, CancellationToken ct)
        => PgExec.ExecuteAsync(
            dataSource,
            """
            UPDATE wallaby.backfill_state
            SET attempts = 0, next_attempt_at = now(), last_error = NULL, updated_at = now()
            WHERE table_qualified = @t AND (attempts <> 0 OR last_error IS NOT NULL)
            """,
            ct,
            ("t", tableQualifiedName));

    public async Task<int> MaxAttemptsAsync(CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        // Terminal rows keep their history but are not pending work.
        return (int)await PgExec.ScalarLongAsync(
            connection,
            "SELECT coalesce(max(attempts), 0) FROM wallaby.backfill_state WHERE status IN ('Requested', 'InProgress')",
            ct);
    }

    public async Task SetTargetsAsync(
        string tableQualifiedName, IReadOnlyCollection<string> targets, IReadOnlyDictionary<string, string?>? versions,
        CancellationToken ct)
    {
        await using var cmd = dataSource.CreateCommand(
            "UPDATE wallaby.backfill_state SET completed_targets = @targets, target_versions = @tv::jsonb WHERE table_qualified = @t");
        cmd.Parameters.AddWithValue("t", tableQualifiedName);
        cmd.Parameters.Add(new NpgsqlParameter<string[]?>("targets", NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text)
        {
            TypedValue = targets.Count == 0 ? null : [.. targets],
        });
        cmd.Parameters.AddWithValue("tv", ToJson(versions));
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static object ToJson(IReadOnlyDictionary<string, string?>? versions)
        => versions is null ? DBNull.Value : BackfillVersioning.Serialize(versions);

    public INotifySubscription Subscribe()
        => new PostgresChannelSubscription(dataSource, WallabySchema.BackfillNotifyChannel);

    private static BackfillState Read(NpgsqlDataReader reader)
        => new(
            reader.GetString("table_qualified"),
            Enum.Parse<BackfillStatus>(reader.GetString("status")),
            reader.GetNullable<string>("transform_version"),
            reader.GetInt64("rows_copied"),
            reader.GetFieldValue<DateTimeOffset>("updated_at"),
            reader.GetBoolean("purge"),
            reader.GetInt32("attempts"),
            reader.GetFieldValue<DateTimeOffset>("next_attempt_at"),
            reader.GetNullable<string>("last_error"))
        {
            CursorJson = reader.GetNullable<string>("cursor_json"),
            EstimatedRows = reader.GetNullable<long?>("estimated_rows"),
            StartedAt = reader.GetNullable<DateTimeOffset?>("started_at"),
            RunTargets = reader.GetNullable<string[]>("run_targets"),
            CompletedTargets = reader.GetNullable<string[]>("completed_targets"),
            TargetVersions = reader.GetNullable<string>("target_versions") is { } versions
                ? BackfillVersioning.Deserialize(versions)
                : null,
        };
}
