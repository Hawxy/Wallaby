---
description: "Wallaby's configuration options and how to set them, from slot and publication names to batching, retries, and large-transaction handling."
---

# Configuration

## General Options

`ConfigureOptions(o => ...)` exposes:

| Option | Default | Purpose |
| --- | --- | --- |
| `ConnectionString` | *(required)* | Postgres connection string for replication, state, locks, and backfill reads. `UseConnectionString(...)` is shorthand for setting it. |
| `SlotName` / `PublicationName` | `wallaby_cdc_slot` / `wallaby_cdc_pub` | Names Wallaby creates/uses. |
| `ChunkSize` | `500` | Backfill keyset page size (1–100 000; chunk rows are held in memory). |
| `MaxBatchSize` | `1000` | Max records per dispatched batch (and per inline [dependent fan-out](/providers/entity-framework-core/#dependent-tables) page). Bounds memory and sink batch size for large transactions, fan-out, and backfill (1–100 000). |
| `ManagePublicationTables` | `true` | Reconcile the publication's table set to the model. When `false`, a publication used with a [partitioned table](/how-it-works#partitioned-tables) must have `publish_via_partition_root = true` set yourself; startup fails otherwise. |
| `PublicationColumnLists` | `true` | Enforce declared [column selections](#publication-column-lists) at the publication, so excluded columns never leave the server. Tables you haven't narrowed publish whole rows. Requires `ManagePublicationTables`. |
| `RequireFullReplicaIdentity` | `false` | Fail (vs warn) when a table needs `REPLICA IDENTITY FULL`. |
| `AutoBackfillNewTables` | `true` | Backfill a newly declared table on first run. |
| `AutoBackfillOnVersionChange` | `true` | Re-backfill when a mapping's `WithBackfillVersion` changes. |
| `PurgeOnSlotGapRepair` | `false` | [Purge sink destinations](/backfill#purging-before-a-backfill) before the automatic re-backfill that repairs a [slot-loss gap](/how-it-works#slot-loss-gap-detection), so deletes missed in the gap also converge. Needs sinks that implement `ISinkPurger`; destinations are incomplete while the re-backfill runs. |
| `ReselectUnavailableValues` | `true` | [Heal a change](/how-it-works#unavailable-value-self-healing-reselect) whose unchanged TOASTed value was not on the wire (`REPLICA IDENTITY DEFAULT`) by re-reading the row by primary key instead of halting. The re-read returns current row state (converge-forward); a vanished row's change is dropped (its delete follows in the stream). Logs a warning per healed change. |
| `Suspended` / `SuspensionReason` | `false` / – | Deploy-time [suspension](/operations/major-version-upgrades) flag (set via `Suspend(reason?)` on the builder): the node drops every managed replication slot and idles instead of streaming, so a platform blocked by logical slots (e.g. an RDS/Aurora major-version upgrade) can proceed. A flag-less deployment auto-resumes it. |
| `SinkRetry.MaxAttempts` | `10` | Retry attempts after the first delivery try for a **retryable** sink failure (0–100). `0` disables in-dispatch retry: the first retryable failure halts the leader session and leader-level backoff takes over. |
| `SinkRetry.BaseDelay` | `200ms` | Delay before the first sink retry; later delays grow exponentially (with jitter). |
| `SinkRetry.MaxDelay` | `3m` | Ceiling on the delay between sink retries. |

Wallaby adjusts two Npgsql settings on the connections it builds from `ConnectionString`, each only
when your connection string doesn't set it explicitly: `Max Auto Prepare=64` (auto-prepares the hot
bookkeeping statements) and `Array Nullability Mode=PerInstance` (an array column holding a `NULL`
element decodes as `Nullable<T>[]` instead of failing the stream).

### Advanced Options

Internal tuning options are under `o.Advanced`. These defaults should work for 99% of deployments. 
You shouldn't modify these unless you know what you're doing:

| Option | Default | Purpose |
| --- | --- | --- |
| `MaxTransactionsPerBatch` | `100` | Max committed transactions coalesced into one delivery batch: one sink dispatch and one acknowledgement at the last transaction's LSN. Coalescing is opportunistic: transactions are added only while the stream already has more buffered, so a quiet slot delivers each transaction immediately with no added latency. On a delivery failure nothing in the batch is acknowledged and the whole batch is redelivered (at-least-once; idempotent sinks converge). `1` disables coalescing (1–10 000). |
| `StandbyRetryInterval` | `10s` | How long a standby waits before retrying to acquire leadership. |
| `LeaderRetryInterval` | `5s` | How long to wait before retrying after a failed leader session. |
| `TransactionalClusterLock` | `false` | By default the leadership lock is a session-scoped advisory lock held on its own connection. Set `true` to hold it in a transaction on that connection instead, which is required when the lock's connections go through a pooler in transaction mode (e.g. PgBouncer `pool_mode = transaction`). The lock's connection runs a keepalive query every 30 seconds and is otherwise idle (idle in transaction when `true`), so `idle_session_timeout` / `idle_in_transaction_session_timeout` must be longer than that. When the connection string enables Npgsql `KeepAlive` or `Multiplexing`, the connection instead runs back-to-back 30-second `pg_sleep` queries and is never idle; those queries lift `statement_timeout` for themselves. `transaction_timeout` is lifted for the lock in either mode. Npgsql `Multiplexing` requires `true`. |
| `KeepaliveInterval` | `10s` | How often a replication status update is sent while a transaction is processed (keeps the connection alive during slow transforms/sinks). Keep it under the server's `wal_sender_timeout`. |
| `MaxFanoutKeysPerTransaction` | `1 000 000` | Cap on the distinct [dependent-lookup](/providers/entity-framework-core/#dependent-tables) keys one transaction may fan out per binding. A wide fan-out is offloaded to the queue in bounded chunk jobs as the keys accumulate, so memory stays flat regardless of size. Past the cap the transaction has effectively rewritten the dependent table: the binding's primary table is re-snapshotted whole instead (upsert-only, so it converges the same way) and a warning is logged (1–1 000 000). |
| `FanoutPollInterval` | `30s` | Fallback poll cadence for the dependent [fan-out](/providers/entity-framework-core/#scaling-fan-out) queue. The worker is woken on demand via `LISTEN`/`NOTIFY` the instant a job is enqueued; this interval only covers a missed notification (e.g. a dropped listening connection). Lower it for tighter worst-case fan-out latency at the cost of more idle queue polls. |
| `BackfillPollInterval` | `30s` | Fallback poll cadence for [manual backfill](/backfill#manual-backfill) requests. The leader's scheduler is woken on demand via `LISTEN`/`NOTIFY` the instant a request is persisted; this interval only covers a missed notification. |
| `MaxBufferedChangesPerTransaction` | `1_000_000` | Upper bound on a **non-streamed** transaction's in-memory buffer; a larger transaction streams and spills instead. Exceeding it fails fast with guidance rather than exhausting memory. |
| `CheckpointSaveInterval` | `5s` | Minimum interval between checkpoint writes to the slot's `wallaby.slot_registry` row; the checkpoint backs [slot-loss gap detection](/how-it-works#slot-loss-gap-detection).|
| `HeartbeatInterval` | `30s` | While the pipeline is idle, how often the leader emits a tiny transactional heartbeat message so the slot's `confirmed_flush_lsn` keeps advancing; see [idle slots and WAL retention](/how-it-works#idle-slots-and-wal-retention). Suppressed while real traffic is being acknowledged; `Zero` disables. |
| `SlotLagSampleInterval` | `30s` | How often the leader samples the WAL bytes the server retains for the slot, published as the `wallaby.slot.retained_wal` gauge (see [observability](/operations/observability#metrics)). `Zero` disables sampling. |
| `ControlPollInterval` | `15s` | Fallback poll cadence for the [suspend/resume](/operations/major-version-upgrades) control state: the leader re-checking for a suspension request and a suspended node re-checking for a resume. Both are woken on demand via `LISTEN`/`NOTIFY` the instant the state changes; this interval only covers a missed notification. |
| `WatermarkVisibilityFenceTimeout` | `Zero` (off) | Opt-in [visibility fence](/backfill#visibility-fence-opt-in) for watermark backfill: each chunk waits up to this long after its low watermark until no transaction in the current snapshot has already committed, closing the microsecond race where a commit lands just before the watermark but is visible to neither the chunk read nor the window. Polls `pg_xact_status` (must be callable by Wallaby's role); long-running open transactions don't pin it. On timeout a warning is logged and the chunk proceeds unfenced. |
| `SuspensionAutoResumeGraceFloor` | `60s` | Floor on how long a flag-less node waits before auto-resuming a configuration-origin suspension whose liveness heartbeat has gone quiet; the effective grace is `max(ControlPollInterval * 4, floor)`. Keeps a [mixed rolling deployment](/operations/major-version-upgrades#mixed-rollouts) suspended instead of flapping slots, at the cost of the same wait after the last `Suspend()`-flagged node stops. |

## Options Pattern

`WallabyOptions` participates in the standard [options pipeline](https://learn.microsoft.com/dotnet/core/extensions/options),
so the usual mechanisms compose with the builder's `ConfigureOptions(...)`:

```csharp
// Bind from configuration (appsettings.json: { "Wallaby": { "ChunkSize": 250 } }):
builder.Services.Configure<WallabyOptions>(builder.Configuration.GetSection("Wallaby"));

builder.Services.AddWallaby(cdc => /* ... */);

// PostConfigure always runs last - handy for test hosts:
builder.Services.PostConfigure<WallabyOptions>(o => o.SlotName = "tests_slot");
```

## Reading configuration at startup

When option values need services, use the provider-aware value hooks: `UseConnectionString`,
`ConfigureOptions`, and the sinks' options overloads all accept an `IServiceProvider`-taking delegate
that runs on first resolution, while the registration itself stays eager:

```csharp
builder.Services.AddWallaby(cdc =>
{
    cdc.UseEntityFrameworkCore<AppDbContext>() // or any other provider
       .UseConnectionString(sp => sp.GetRequiredService<IConfiguration>().GetConnectionString("App")!)
       .AddMeilisearchSink("meili", (sp, m) => m.Endpoint = sp.GetRequiredService<IConfiguration>()["Meili:Endpoint"]!)
       // ... mappings as usual ...
});
```

The delegates run once, when the host first resolves Wallaby's services, and receive the **root** provider
(scoped services are unavailable). Resolving Wallaby's own services inside them creates a resolution cycle,
and their configuration errors surface at host start instead of at registration.

## Authentication with short-lived tokens

Managed platforms can authenticate a role with a short-lived token instead of a password (RDS IAM
authentication, Azure Entra ID, Cloud SQL IAM). Leave `Password` out of the connection string and supply
the token through `UsePasswordProvider`:

```csharp
builder.Services.AddWallaby(cdc =>
{
    cdc.UseEntityFrameworkCore<AppDbContext>()
       .UseConnectionString("Host=db.internal;Database=app;Username=wallaby;SSL Mode=Require")
       .UsePasswordProvider(ct => tokens.GetAsync(ct))       // Func<CancellationToken, ValueTask<string>>
       // ... sinks and mappings as usual ...
});
```

The provider feeds every connection Wallaby opens. The pooled connections (state, locks, backfill reads)
cache the token and refresh it on a timer every `refreshInterval` (the optional second argument, default
5 minutes, inside the 15-minute RDS lifetime with room for clock skew). The replication connection fetches
a fresh token when a leader term starts. Postgres authenticates only at connect time, so an open
connection outlives its token. A provider failure, an empty result, or a fetch slower than 30 seconds on
the leader path fails that term, which the leader loop retries with its usual backoff. The pool's
timer-driven fetch is not bounded by Wallaby, so apply a timeout inside the delegate. Setting `Password`
or `Passfile` alongside a provider is rejected at startup.

The `IServiceProvider`-taking overload resolves the credential source from the container on every call.
Platform snippets (check each against the SDK you install):

::: code-group

```csharp [RDS IAM]
using Amazon;
using Amazon.RDS.Util;

// Local SigV4 signing, no network call. The role needs rds-db:connect on the DB user.
cdc.UsePasswordProvider(_ => new ValueTask<string>(
    RDSAuthTokenGenerator.GenerateAuthToken(RegionEndpoint.USEast1, "db.abc.us-east-1.rds.amazonaws.com", 5432, "wallaby")));
```

```csharp [Azure Entra ID]
using Azure.Core;
using Azure.Identity;

// Username is the Entra principal name; the credential caches tokens internally.
cdc.UsePasswordProvider(async (sp, ct) =>
{
    var token = await sp.GetRequiredService<TokenCredential>()
        .GetTokenAsync(new TokenRequestContext(["https://ossrdbms-aad.database.windows.net/.default"]), ct);
    return token.Token;
});
```

```csharp [Cloud SQL IAM]
using Google.Apis.Auth.OAuth2;

// Username is the IAM principal without the .gserviceaccount.com suffix.
cdc.UsePasswordProvider(async ct =>
{
    var credential = await GoogleCredential.GetApplicationDefaultAsync(ct);
    return await ((ITokenAccess)credential.UnderlyingCredential).GetAccessTokenForRequestAsync(cancellationToken: ct);
});
```

:::

`ConfigureDataSource(Action<NpgsqlDataSourceBuilder>)` applies any other data-source setup (TLS
callbacks, logging, type plugins for backfill reads) to the pooled connections. Register the password
through `UsePasswordProvider`, not there, so the replication connection receives it too.

The [control client](/operations/external-control#creating-a-client) takes an `NpgsqlDataSource`, so
build one with Npgsql's `UsePeriodicPasswordProvider` and hand it over.

## Large Transaction Handling

### Transaction Spill

Wallaby uses pgoutput **protocol v2**, so a transaction larger than the server's
`logical_decoding_work_mem` (default 64 MB) is streamed before its commit. The spill buffers those
streamed changes out of process memory until the commit arrives, so a single huge transaction can't
exhaust the worker's heap. Small transactions, the overwhelming majority, never touch it.

::: tip
You likely don't need to care about this page unless you're dealing with a lot of massive transactions
:::

### Choosing a backend

```csharp
cdc.SpillToDatabase();            // default: wallaby.stream_buffer UNLOGGED table on the source DB
cdc.SpillToDisk("/var/spill");    // local temp files (path optional)
cdc.UseTransactionSpill(ctx => new S3Spill(ctx.SlotName)); // your own backend
```

- **`SpillToDatabase()`** *(default)* is disk-free and zero-config (it works wherever Wallaby
  connects), at the cost of I/O amplification on the source database during large transactions.
- **`SpillToDisk(path?)`** writes append-only files under the given path (default
  `%TEMP%/wallaby`), in a subfolder per database and slot. It needs a writable path, so it isn't
  suitable for read-only environments.
- **`UseTransactionSpill(...)`** plugs in a custom backend. The factory runs once per leader
  session and should return a fresh instance; Wallaby disposes it when the session ends.

### Interface

```csharp
public interface ITransactionSpill : IAsyncDisposable
{
    ValueTask AppendAsync(uint xid, uint subxid, RawChange change, CancellationToken ct);
    IAsyncEnumerable<RawChange> ReadAsync(uint xid, CancellationToken ct);
    ValueTask DiscardAsync(uint xid, CancellationToken ct);
    ValueTask DiscardSubtransactionAsync(uint xid, uint subxid, CancellationToken ct);
    ValueTask ClearAsync(CancellationToken ct);
}

public readonly record struct SpillContext(
    NpgsqlDataSource DataSource,   // pooled connections to the source database
    string SlotName,               // namespace your buffered data by slot
    IServiceProvider Services);    // resolve your backend's own dependencies
```

Changes are appended per transaction (`xid`) as they stream and read back **in append order** at
the commit. An implementation owns its own serialization of `RawChange`; the abstraction deals
purely in changes. A round-trip must preserve every field: `RelationId`, `Schema`, `TableName`,
`Action`, `NewValues` and `OldValues` (each `RawColumn` with its name, type and value, including the
"unchanged TOAST" marker), `CommitLsn`, `CommitTimestamp`, `CommitIdx` and `BackfillRunId`.

### Implementation Guidance

- **Savepoint truncation.** `DiscardSubtransactionAsync(xid, subxid)` handles a rolled-back
  savepoint: remove the changes appended with `subxid` *and every change appended after its first
  one* (a later change can only belong to the aborted subtransaction or one nested inside it,
  which aborts with it). It must be a no-op when `subxid` never appended anything. Changes
  appended afterwards must survive and be returned by a later `ReadAsync`.
- **All-or-nothing reads.** If the backing store no longer holds everything appended for an `xid`,
  `ReadAsync` should fail rather than yield a partial buffer; a partial read that succeeded would
  be delivered and acknowledged as if complete.
- **No durability across restarts.** A streamed transaction that never commits (a crash) is
  re-streamed from the slot, so the spill need not survive a restart; `ClearAsync` drops any
  leftovers on startup.

::: warning
Do not implement an in-memory spill as you may exhaust system resources.
:::

## Publication column lists

A table you narrow with a [column selection](/providers/entity-framework-core/#declaring-consumed-columns)
is published with a matching column list - `CREATE PUBLICATION ... TABLE products (id, name, ...)` - so
the excluded columns are filtered inside Postgres: they are never decoded by the WAL sender or sent over
the wire. Dependent-only tables, which Wallaby narrows automatically to their primary key and lookup
columns, are listed for the same reason. Column lists are reconciled on every startup; drift is applied
atomically with a single `ALTER PUBLICATION ... SET TABLE`, and every column-listed table is logged with
the columns filtered at the server.

Column lists are a bandwidth and data-minimization optimization, not a correctness mechanism: what a
mapping consumes is decided client-side by the selection, which applies even with lists disabled. In
particular, a list is not the fix for a large (TOASTed) column a transform *reads* - that table needs
[`REPLICA IDENTITY FULL`](/how-it-works#unavailable-value-self-healing-reselect), and a FULL table is
never column-listed (see below). Use a selection when no transform reads the column; use full
identity when one does.

Narrowing is **opt-in per table**. A table you never narrowed publishes whole rows, even when its entity
maps only some of the physical columns, because a column list pins every column in it against schema
changes (see the warning below). Restricting that cost to the tables you deliberately narrowed keeps
ordinary migrations working everywhere else.

`PublicationColumnLists = false` disables column lists altogether, including declared selections. The
selection still governs materialization and backfill; it just stops being enforced at the server.

Tables that require `REPLICA IDENTITY FULL` (scoped destinations, custom document ids, Marten
soft-delete documents, [dependent tables](/providers/entity-framework-core/#dependent-tables) read
through a non-key column) and tables whose live replica identity is `FULL` always publish whole rows: a
column list must cover the table's replica identity, and `FULL` covers every column.
[External slots](/external-slots) are unaffected - their publications always carry whole tables for
the third-party consumer.

::: warning
**Migrating a column-listed table.** Postgres pins the columns in a publication's column list: while the
list is in place, `ALTER TABLE ... ALTER COLUMN ... TYPE` (even a widening) and `DROP COLUMN` on a listed
column are rejected, and `DROP COLUMN ... CASCADE` succeeds by removing the table from the publication
entirely - which silently stops capturing it until the next startup reconciles the publication. The
built-in fix is [publication widening](/operations/external-control#widening-publications-for-schema-migrations):
`WidenPublicationsAsync` temporarily lifts every managed column list (no capture gap, no re-backfill),
the migration runs, and `RestorePublicationsAsync` re-narrows. Tables without a declared selection are
never listed, so their migrations are unaffected.
:::

::: warning
Flipping a column-listed table to `REPLICA IDENTITY FULL` while Wallaby is running makes that table's
`UPDATE`/`DELETE` statements fail on the publisher until the next Wallaby startup reconciles it back to
whole-row publishing. Restart Wallaby (or drop the identity change) after such a flip. Tables Wallaby
itself flags for `REPLICA IDENTITY FULL` are never column-listed, so following Wallaby's own startup
guidance is always safe.
:::