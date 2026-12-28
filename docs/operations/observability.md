---
description: "The OpenTelemetry metrics and traces built into Wallaby and how to add them to your application's telemetry pipeline."
---

# Observability

Wallaby is instrumented with **OpenTelemetry metrics and traces** using the built-in .NET
primitives (`System.Diagnostics.Metrics.Meter` and `System.Diagnostics.ActivitySource`). You can configure OTEL for
Wallaby by adding its meter and activity source to your telemetry pipeline.

## Enabling

```csharp
services.AddOpenTelemetry()
    .WithMetrics(m => m
        .AddMeter("Wallaby")
    .WithTracing(t => t
        .AddSource("Wallaby")
        .AddNpgsql());                 // nests enrichment queries under Wallaby's transform spans
```

In an Aspire solution this belongs in ServiceDefaults; see [Aspire](/operations/aspire) for the
dashboard resource that complements it.

The meter and source names are also exposed as constants: `WallabyInstrumentation.MeterName` and
`WallabyInstrumentation.ActivitySourceName`.

## Metrics

Durations are in **seconds** (OpenTelemetry convention);

| Metric | Type | Attributes | Description |
| --- | --- | --- | --- |
| `wallaby.changes.received` | Counter | `wallaby.slot`, `wallaby.action`, `wallaby.source` | Materialized change events received (live and backfill). |
| `wallaby.ingestion.lag` | Histogram (s) | `wallaby.slot` | Delay between a source transaction's commit and Wallaby receiving it. |
| `wallaby.spill.rows` | Counter | `wallaby.slot` | Changes written to the [transaction spill](/configuration#transaction-spill) while a streamed (large) transaction is buffered before commit. A sustained rate means a large transaction is currently streaming in. |
| `wallaby.spill.flushes` | Counter | `wallaby.slot` | Spill buffer flushes (binary `COPY` batches into `wallaby.stream_buffer`) by the default database spill backend; the source-database write I/O the spill costs. Not emitted by the disk or custom backends. |
| `wallaby.dependent.synthetic` | Counter | `wallaby.table` | Synthetic parent changes emitted inline by dependent-table fan-out (a wide fan-out's offloaded tail is counted by the `backfill.*` metrics instead). |
| `wallaby.changes.reselected` | Counter | `wallaby.table`, `wallaby.reselect.outcome` | Changes [healed by re-reading the row](/how-it-works#unavailable-value-self-healing-reselect) after an unavailable (unchanged TOAST) value, by outcome (`healed`/`row_gone`). |
| `wallaby.transform.duration` | Histogram (s) | `wallaby.entity`, `wallaby.sink`, `wallaby.destination` | Time spent invoking a mapping's transform for a batch. The destination is the mapping's fixed name, `(default)` when it names none, or `(scoped)`. |
| `wallaby.sink.delivery.duration` | Histogram (s) | `wallaby.sink`, `wallaby.delivery.outcome` | Duration of a single sink delivery attempt (its count by outcome gives attempts and retries). |
| `wallaby.sink.records.delivered` | Counter | `wallaby.sink` | Records accepted by a sink. |
| `wallaby.sink.delivery.failures` | Counter | `wallaby.sink`, `wallaby.delivery.outcome` | Failed deliveries (`retryable`/`permanent`). |
| `wallaby.sink.delivery.lag` | ObservableGauge (s) | `wallaby.sink` | Seconds since each sink last accepted a batch. Rises while a sink is stuck retrying (or the pipeline is halted), so alert on it per sink. Absent until a sink's first delivery. |
| `wallaby.fanout.queue.depth` | ObservableGauge | - | Scoped fan-out jobs currently due (`Requested`/`InProgress`), sampled once per drain pass on the leader. A persistently growing depth means fan-out is falling behind its triggers. |
| `wallaby.slot.retained_wal` | ObservableGauge (By) | `wallaby.slot` | WAL bytes the server retains for the slot (its `restart_lsn` to the current write position), sampled every [`SlotLagSampleInterval`](/configuration) on the leader. Stays small on a healthy slot (the [idle heartbeat](/how-it-works#idle-slots-and-wal-retention) keeps it advancing); sustained growth means acknowledgements have stalled and the slot will be invalidated when it reaches `max_slot_wal_keep_size`, so alert well below that limit. Absent until the leader's first sample. |
| `wallaby.backfill.rows` | Counter | `wallaby.table` | Rows copied during backfill. |
| `wallaby.backfill.active` | UpDownCounter | - | Tables currently being backfilled. |
| `wallaby.backfill.chunk.duration` | Histogram (s) | `wallaby.table` | Time to read and emit one backfill chunk. |
| `wallaby.backfill.rows_copied` | ObservableGauge | `wallaby.table` | Rows the running whole-table backfill has copied so far, including rows a previous attempt persisted. Absent while no backfill runs. |
| `wallaby.backfill.rows_estimated` | ObservableGauge | `wallaby.table` | The planner's row estimate for the running backfill, so `rows_copied / rows_estimated` is its progress. Absent while no backfill runs or the table has never been analysed. |

The main questions you'll want to ask are:

- **What's our throughput?** Watch `rate(wallaby.changes.received)`.
- **Are we keeping up?** Track `wallaby.ingestion.lag`.
- **Is every sink healthy?** Track `wallaby.sink.delivery.lag` (per sink).
- **Is the slot pinning WAL?** Track `wallaby.slot.retained_wal` against `max_slot_wal_keep_size`.

.NET runtime metrics should also be monitored to ensure CPU and memory usage is acceptable.

## Traces

The activity source `Wallaby` emits one span per unit of work:

| Span | Kind | Notable attributes |
| --- | --- | --- |
| `transaction.process` | Consumer | See [its own table below](#transactionprocess-attributes); status `Error` on fault |
| `dependent.resolve` | Internal | `wallaby.table`, `wallaby.dependent.count`, `wallaby.fanout.offloaded` (bindings whose tail was queued as a scoped backfill) |
| `route` | Internal | `wallaby.batch.size`, `wallaby.source` (`live`/`fanout`/`backfill`) |
| `transform` | Internal | `wallaby.entity`, `wallaby.batch.size` |
| `sink.deliver` | Producer | `wallaby.sink`, `wallaby.destination`, `wallaby.batch.size` (retries recorded as span events; status `Error` on terminal failure) |
| `backfill` | Internal | `wallaby.table`, `wallaby.backfill.kind` (`table`/`fanout`), `wallaby.fanout.keys` (fanout only), `wallaby.backfill.rows` (one root span per backfill run; a `fanout` run carries a span link to the transaction that enqueued it, when that trigger was traced; status `Error` on fault) |
| `backfill.chunk` | Internal | `wallaby.table`, `wallaby.chunk.size` (span link to the `backfill` span of the run that produced the chunk) |
| `ack` | Internal | `wallaby.slot`, `wallaby.txn.lsn.end`, `wallaby.batch.txn_count` |
| `leader.bootstrap` | Internal | `wallaby.slot` (one per leadership term: self-config, slot-gap repair, and sink initialization before streaming; status `Error` on fault) |
| `selfconfig` | Internal | `wallaby.slot`; server validation and publication/slot/state-schema setup (child of `leader.bootstrap` when hosted); status `Error` on fault |
| `slot.repair` | Internal | child of `leader.bootstrap`: slot-loss gap detection (and re-backfill marking when one is found) |
| `sink.initialize` | Internal | `wallaby.sink`; child of `leader.bootstrap`, one per sink with one-time setup |
| `sink.purge` | Internal | `wallaby.sink`, `wallaby.table`, `wallaby.destination` (when the mapping declares one or the sink has a default); one per destination [purged before a fresh backfill](/backfill#purging-before-a-backfill). A root span preceding the run's `backfill` span; status `Error` on fault |

### `transaction.process` attributes

The root span of every live trace carries the most attributes, thus it gets its own table:

| Attribute | Meaning |
| --- | --- |
| `wallaby.slot` | The replication slot the transaction streamed from. |
| `wallaby.batch.txn_count` | Transactions coalesced into this dispatch; `1` means one-shot. |
| `wallaby.batch.flush_reason` | Why the batch closed: `idle` (nothing more buffered), `boundary` (a streamed/watermark transaction forced an edge), `txn_cap`/`size_cap` (hit `MaxTransactionsPerBatch`/`MaxBatchSize`), `disabled` (coalescing off), `ended` (stream ended). |
| `wallaby.txn.lsn.commit`, `wallaby.txn.lsn.end` | The transaction's commit and end LSNs (the batch's first and last when coalesced). |
| `wallaby.txn.size` | Number of changes processed. |
| `wallaby.txn.streamed` | `true` when the transaction was streamed in before commit (large transaction). |
| `wallaby.spill.rows` | Changes written to the [transaction spill](/configuration#transaction-spill); streamed transactions only. |
| `wallaby.ingestion.lag_s` | Delay in seconds between the source commit and Wallaby receiving it. |
| `wallaby.watermark` | `low`/`high`; only on the tiny transactions that bracket a backfill chunk. |
| `wallaby.heartbeat` | `true`; only on [idle-slot heartbeat](/how-it-works#idle-slots-and-wal-retention) transactions - filter these out in trace viewers. |
| `wallaby.truncate` | Comma-joined table names; only on transactions that [truncated captured tables](/how-it-works#truncate-is-not-propagated). |

Pipeline spans nest under the root `transaction.process`, so a single trace shows a committed transaction flowing
through routing, each transform, and each sink delivery. If you also enable Npgsql tracing, the
queries your transforms run appear nested under the `transform` (and `dependent.resolve`) spans.

Anomalies are recorded as **span events**, so they show up on the span's timeline exactly when they
happened. None of these appear on the happy path:

| Event | On span | Attributes | Emitted when |
| --- | --- | --- | --- |
| `retry` | `sink.deliver` | `attempt`, `error` | A delivery attempt failed with a retryable error and will be retried. |
| `change.reselected` | `transaction.process` | `wallaby.table`, `wallaby.reselect.outcome` | An unavailable (unchanged TOAST) value was [healed by re-reading the row](/how-it-works#unavailable-value-self-healing-reselect) (`healed`), or the row was already gone (`row_gone`). |
| `fanout.offloaded` | `dependent.resolve` | `wallaby.table` | A binding's fan-out tail was queued as a scoped backfill instead of resolving inline; one event per offloaded binding. |
| `fanout.overflowed` | `dependent.resolve` | `wallaby.table`, `wallaby.fanout.key.cap` | A transaction touched more distinct lookup keys than the cap, so the offloaded backfill scans the whole table instead of specific keys. |
| `slot.gap` | `slot.repair` | `wallaby.lsn.checkpoint`, `wallaby.lsn.consistent` | The slot was recreated with WAL missed since the checkpoint (`"none"` when no checkpoint existed); mapped tables were marked for re-backfill. |

A backfill run gets its own `backfill` root span covering the run end-to-end, from the first chunk read
until the last chunk's delivery is acknowledged. Each chunk is delivered *inside* a slot commit, so its
`backfill.chunk` span appears in that transaction's trace and carries a **span link** back to the
`backfill` root. From a slow backfill you can jump to the commits that delivered its chunks, and from
an unexpected transaction you can jump to the backfill run it was carrying. A `backfill` span that
stays open far longer than its chunks take to read means the run is waiting on the pipeline to
reach its watermarks (for example, a sink retrying).

To browse example traces locally, run `dotnet run --project tests/Wallaby.TraceDemo` (needs Docker).
It runs a scenario covering every span above and exports to an Aspire Dashboard at `http://localhost:18888/traces`.

## Cardinality

Metric attributes are deliberately low-cardinality: `wallaby.slot`, `wallaby.sink`, `wallaby.entity`,
`wallaby.table`, `wallaby.action`, `wallaby.source`, `wallaby.delivery.outcome`,
`wallaby.reselect.outcome` (`healed`/`row_gone`), and `wallaby.destination` on the transform metric.

Per-row values such as tenant/scope keys, document ids, and per-tenant destinations are **never** used as
metric attributes as they would make cardinality unbounded. As a metric attribute `wallaby.destination`
only ever holds a mapping's fixed destination, `(default)` or `(scoped)`; the destination a row actually
resolved to appears only as a **span** attribute, where sampling keeps the cost bounded.