---
description: "Automatic backfill of new tables, version-triggered reindexing, and gap-free merging with live changes."
---

# Backfill

Backfill loads existing rows into a destination and runs until completion. It runs concurrently with the realtime publish and merges with its stream,
 so there are no gaps and no stale overwrites.

## Automatic backfill

- **New tables** are backfilled on first run (via `AutoBackfillNewTables`, default on).
- **Version changes** re-backfill an entity when its `WithBackfillVersion` string changes
 Bump it whenever you change a transform's output shape:
- **New destinations** re-backfill a table when a mapping is added that delivers it somewhere its last
 backfill didn't reach. See [below](#new-destinations).

```csharp
sink.Map<Product>()
    .ToDestination("products")
    .WithBackfillVersion("v3")   // bump → re-backfill + reindex just this entity
    .UsingTransform(/* ... */);
```

Each entity is versioned and backfilled independently, so reindexing one doesn't disturb others or the
live stream. Version bumps are also how [embedding-model migrations](/rag#model-migrations) re-embed
a corpus: encode the model in the version string and bump it with `purgeOnChange: true`.

When an entity has **several mappings**, backfill state is still per table: bumping *any*
mapping's version re-snapshots the table, and the snapshot flows through every mapping of it.

### New destinations

Wallaby records which sink destinations each table's last completed backfill delivered to. When you add
a mapping that sends an already-backfilled table to a destination outside that set (another sink, or
another destination on the same sink), the table is backfilled again so the new destination is filled,
with no version bump. No purge runs for it, since the new destination starts empty.

- It is governed by `AutoBackfillOnVersionChange`, the same as a version bump. With that off, the new
  destination only receives live changes until you request a backfill.
- The backfill is still per table, so the snapshot is **re-delivered to every mapping of the table**, not
  just the new one. Search sinks upsert the same documents again; Kafka and HTTP consumers see the rows
  again as backfill records.
- A backfill that was interrupted and resumes with an extra destination starts over, as the new
  destination missed the chunks already delivered.
- Scoped (per-tenant) destinations count as one destination per mapping, so a new tenant index is not
  treated as new.

::: warning Upgrading from before 1.6
Destinations are not recorded for backfills that completed on an earlier version. On the first start
after the upgrade each completed table adopts its current destinations as already filled. A mapping
added in that same deploy is therefore not backfilled automatically: add it in a later deploy, or bump
its backfill version. A backfill that was still in progress during the upgrade starts over once, since
the destinations it began with were not recorded.
:::

## Manual backfill

You might want to integrate backfill management as part of a wider backoff solution and run it manually.
To do this, resolve `IWallabyBackfillManager` and request a backfill via `RequestBackfillAsync`

```csharp
public sealed class AdminController(IWallabyBackfillManager backfill)
{
    public Task Reindex() => backfill.RequestBackfillAsync<Product>();
}
```

Requests are persisted, so they survive restarts, and the requesting node signals the current leader
via `LISTEN`/`NOTIFY` so the backfill starts immediately. A request made while the table is already backfilling wins: the run's remaining progress writes are
discarded and the table re-runs from the start.

`GetStatusAsync()` is also available and returns the current state of every tracked table.

Pass `purge: true` to [empty the sink destinations first](#purging-before-a-backfill), so the backfill
converges them to exactly the current table contents:

```csharp
await backfill.RequestBackfillAsync<Product>(purge: true);
```

### Cancelling a queued request

A request the leader hasn't served yet can be withdrawn with `CancelBackfillAsync`, which also clears
any pending purge mark, so it is how you undo a mistaken `purge: true`:

```csharp
var withdrew = await backfill.CancelBackfillAsync<Product>();
```

Cancellation is best-effort and queued-requests-only: a request the leader has already begun serving
proceeds, and a backfill already running is not interrupted (cancelling while one runs withdraws the
re-run request queued behind it; the running backfill completes normally). A cancelled table reads
`Cancelled` in the status and is skipped — including on a version change — until a new request marks
it `Requested` again. The string overload (`CancelBackfillAsync("public.orders")`) skips model
validation, so it can withdraw a request for a table Wallaby doesn't capture (e.g. a mistyped
remote request).

### From outside the application

The [Wallaby.Client](/operations/external-control) package drives the same mechanism from **any process
with a connection string** — an ops console, a deployment script — with no Wallaby host reference. It
has no entity model, so tables are addressed by schema-qualified name:

```csharp
await using var control = new WallabyControlClient(connectionString);

await control.RequestBackfillAsync("public.products");
await control.RequestBackfillAsync("public.products", purge: true);   // purge destinations first

await control.CancelBackfillAsync("public.products");  // withdraw a queued request (clears its purge mark)

var status = await control.GetBackfillStatusAsync();   // every tracked table's state
```

The request behaves exactly like the in-host manager's: persisted, served instantly by the current
leader, and winning over an in-flight run. A request for a table Wallaby doesn't capture stays
`Requested` until a mapping for it deploys; the leader warns once per term about such requests, and
`CancelBackfillAsync` withdraws one that turns out to be a typo.

## Purging before a backfill

Backfill is upsert-only, so it cannot remove documents whose
source rows are gone (such as a [truncate](/how-it-works#truncate-is-not-propagated), or deletes that fell inside
a [slot-loss gap](/how-it-works#slot-loss-gap-detection)). To converge those, a backfill can **purge**
its sink destinations first so the snapshot rebuilds each destination from scratch

A purge runs before a fresh backfill when:

- a **manual request** asks for it (`RequestBackfillAsync(..., purge: true)`, in-host or via Wallaby.Client);
- **slot-gap repair** is configured to purge (`PurgeOnSlotGapRepair`, default off), making slot-loss
  recovery fully convergent;
- a **resume** asks for it (`ResumeAsync(purge: true)` via Wallaby.Client), so deletes committed while
  the installation was [suspended](/operations/external-control#suspend-and-resume) converge without
  enabling `PurgeOnSlotGapRepair` globally;
- a **version change** triggers the re-backfill and the mapping opted in
  (`WithBackfillVersion("v4", purgeOnChange: true)`), so documents whose ids or shape changed don't
  remain under old keys.

Purging is an optional sink capability (`ISinkPurger`), implemented by the Meilisearch, Elasticsearch,
OpenSearch and pgvector sinks. A sink without the capability, such as the Kafka and HTTP sinks, or a
custom sink that doesn't opt in, is skipped with a warning and its destinations keep any stale
documents.

Two caveats:

- **The destination is temporarily incomplete** between the purge and the backfill's completion.
  Don't opt in where an empty index mid-rebuild is worse than stale documents.
- **Purging is per destination, so it cascades.** When several tables deliver to the destination being
  purged, every one of them is backfilled again, not just the requested table. The others are queued
  before the purge runs (even one whose request was cancelled, or whose backfill is mid-run), the
  destination is purged once, and the leader logs each table it added. Only the shared destination is
  purged; the other tables' own destinations are left alone, though their snapshot is re-delivered there too.
- **Scoped (per-tenant) destinations** cannot be enumerated and are skipped with a warning.

### Ensuring Fresh Changes

There is one narrow race in the watermark system, being a transaction whose commit enters
the WAL just *before* the low watermark, but which is still invisible to the chunk read's snapshot. 
Such a change is on the live stream's side of the watermark, so the window doesn't record it, and the chunk read doesn't see it either.
If the backfill is racing writes to the very rows it is copying, the affected document can stay stale
until the table's next backfill. For most deployments the default (no
fence) is fine as the window is microseconds wide within an entire backfill.

However, if this is not acceptable, set `Advanced.WatermarkVisibilityFenceTimeout`. After emitting a chunk's low watermark, the
chunk read waits until no transaction in the current snapshot has already committed, polling:

```sql
SELECT NOT EXISTS (
    SELECT 1 FROM pg_snapshot_xip(pg_current_snapshot()) AS x
    WHERE pg_xact_status(x) = 'committed')
```

Once that holds, anything still invisible is genuinely in progress and will commit *after* the low
watermark, where the window records it. The cost is one extra query per
chunk. If the fence hasn't passed when the timeout elapses, a warning is logged and the chunk proceeds
without it.

Enabling the fence requires `pg_xact_status` (and `pg_current_snapshot`) to be callable
by Wallaby's role. 

## How it works

Each table is snapshotted in keyset-paged chunks
(ordered by primary key), and each chunk is bracketed by low/high watermark markers
emitted via `pg_logical_emit_message`. The live reader records any keys that change between the
watermarks, so at the high watermark the chunk's surviving rows are emitted through the **same transform and
sink path** as live changes. If a row is changed live during the window, the live version wins.

Progress is persisted per table, so a backfill resumes from its last cursor after a restart. You can
[step through a backfill](/how-it-works#flow-backfill-step-1) on the internals diagram.

A [partitioned table](/how-it-works#partitioned-tables) is snapshotted through its root, so one
backfill covers every partition. That makes a [purge backfill](#purging-before-a-backfill) the
remediation for `ATTACH`/`DETACH PARTITION`: attached rows were never streamed and detached rows
leave no delete events, so purge-then-backfill is what converges the sinks after a partition swap.

### Duplicates across failover

Chunk delivery and cursor persistence are two steps, so there is a small window where a leader could die
*after* a chunk was applied to the sinks but *before* its cursor was saved. The next leader will resume from
the last saved cursor and re-emit that chunk. This is the intended at-least-once behavior.

### Failure handling

A failing backfill (a throwing transform, a sink rejecting the snapshot rows, an unreadable table) never
stops live replication or the other tables' backfills. The failure is recorded against that table alone -
attempt count, last error, and an exponential backoff (5 s doubling to a 5 min cap) persisted in
`wallaby.backfill_state` - and the scheduler retries the table when the backoff expires, resuming from its
last saved cursor. A manual request for a table that is mid-backoff is served when the backoff expires,
not immediately.

Failures are visible in three places: the leader's log (one error per attempt), the `attempts`/`last_error`
columns surfaced through `IWallabyBackfillManager.GetStatusAsync` and the
[control client](/operations/external-control#triggering-backfills), and the
[health check](/operations/health-checks), which grades **Degraded** once the worst failing table crosses
`BackfillFailureThreshold` consecutive failures.

### Progress and ETA

When a run starts fresh, Wallaby records the planner's row estimate for the table (`pg_class.reltuples`,
summed over partitions) as `estimated_rows` and the start time as `started_at` in `wallaby.backfill_state`,
next to the `rows_copied` count every chunk advances. The estimate is null when the table has never been
analysed, so run `ANALYZE` after a bulk load if you want a denominator; it is an estimate, and the final
count can differ.

The facts surface in four places:

- `IWallabyBackfillManager.GetStatusAsync` and the [control client](/operations/external-control#triggering-backfills):
  `EstimatedRows` and `StartedAt`, plus the client's derived `Progress` (0 to 1) and `EstimatedRemaining`.
  The remaining time uses the average rate since the run started, so a run resumed after downtime reads
  pessimistic until it catches up.
- `IWallabyStatus.Current.ActiveBackfill` on the leader while a whole-table backfill runs, and the
  [health check](/operations/health-checks) `backfill*` data keys.
- The `wallaby.backfill.rows_copied` and `wallaby.backfill.rows_estimated` gauges, tagged by table and
  present only while a backfill runs (see [observability](/operations/observability)).

## Scoped (fan-out) backfill

The same engine also re-snapshots a *subset* of a table's rows on demand. When a [dependent fan-out](/providers/entity-framework-core/#dependent-tables)
is wider than one page, its enqueued as a **scoped backfill job** (filtered to the affected keys)
that runs asynchronously on the leader - so the triggering transaction is acknowledged immediately instead
of blocking on a huge re-index. These jobs are chunked and resumable just
like a full backfill, and emit through the same transform/sink path. 
See [EF Core → Scaling fan-out](/providers/entity-framework-core/#scaling-fan-out).

## Tuning & safety

- `ChunkSize` (default 500) sets the keyset page size; `MaxBatchSize` (default 1000) bounds each dispatched batch. Both are held fully in memory per chunk/batch, so both are capped at 100,000.
- Re-backfills are safe because sinks are idempotent (upsert/delete by id).
- A backfill of a large table is chunked and resumable, so it can be interrupted and will continue.
