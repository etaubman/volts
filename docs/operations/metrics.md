# Metrics & observability

## Endpoint

`GET /metrics` and `GET /stats` on the **admin** listener return JSON (`CounterSnapshot` from `crates/volts-broker/src/metrics.rs`).

Example fields:

| Field | Meaning |
|---|---|
| `received` | Client frames read from WebSocket sessions, each counted once |
| `rejected` | Frames rejected (policy / validation) |
| `deduplicated` | Idempotent duplicates suppressed |
| `committed` | Durable or logical commits |
| `eligible` | Messages eligible for delivery |
| `enqueued` | Messages queued to sessions |
| `transmitted` | Frames written to WebSocket |
| `sdk_applied` | Client-side apply counter (when instrumented) |
| `rendered` | UI render counter (console instrumentation) |
| `generation` | Active broker generation string |
| `retention_floor` | Volatile replay floor offset |
| `recovery_status` | e.g. `live`, `catch_up` |
| `gauges.replicationLagEntriesMax` | On a primary, the most entries any replica has not acknowledged (head minus acknowledged offset); on a replica, how far it is behind |
| `gauges.replicaLagEntries`, `gauges.replicaLagBytes`, `gauges.replicaLastAckAgeMs` | Worst replica stream on a primary: the maximum across every `(replica, topic, stream)`, never a sum |
| `gauges.replicasStalled` | Connected replicas that are behind and acknowledged no progress for `--replica-stall-after-ms` |
| `gauges.replicationEpoch`, `gauges.replicas[]` | Leader epoch, and one row per replica stream: `replica` (connection), `node`, `epoch`, `topic`, `stream`, `head`, `sent`, `acked`, `replicaLagEntries`, `replicaLagBytes`, `replicaAckLevel`, `replicaLastAckAgeMs`, `state` (`live`, `catching_up`, `stalled`) and the last batch's entries and byte budget |
| `checkpoints`, `checkpoint_failures` | Checkpoints written and failed; the reason is `checkpointError` per topic in `/admin/v1/stats` |
| `instrumentation` | Queue telemetry; `allocation` is `null` because the broker does not measure its allocator (use `gauges.processRssBytes` for memory) |

## Health

| Path | Use |
|---|---|
| `/healthz` | Process up |
| `/readyz` | Ready for traffic (not shutting down); `replication` lists role, epoch and stalled replicas |

## Suggested alerts

| Signal | Likely cause | First action |
|---|---|---|
| `readyz` not 200 | Shutdown or boot in progress | Check logs; verify single `data_dir` lock |
| `gauges.replicasStalled` > 0 | A replica is connected but not acknowledging | `readyz` `replication.stalled` names it; check that host's disk and `GET /admin/v1/replication` |
| `rejected` / `received` ratio spike | Policy epoch drift or bad publishers | Compare `GET /admin/v1/policy` epoch vs clients |
| `recovery_status` stuck | Durable replay backlog | Inspect partition dir; run digest CLI (see [recovery](../runbooks/recovery.md)) |
| `checkpoint_failures` rising | A topic cannot write its checkpoint, so its journal keeps growing | Read `checkpointError` and `uncheckpointedEntries` for the topic in `/admin/v1/stats`; the broker retries every 5 s |
| `enqueued` ≫ `transmitted` | Slow consumers | Inspect subscription count; enable conflation; scale consumers |
| Disk pressure hook active | `VOLTS_DISK_PRESSURE` or real ENOSPC | Free disk; verify checkpoint cadence |

## Grafana / Prometheus

The broker exports **JSON** metrics today. For Prometheus scrape, use a small JSON-to-exporter sidecar or transform in your agent. Map counter fields to Prometheus `counter` metrics with a `generation` label.

Instrument ID gates (`P01`–`P07`) write evidence under `target/evidence/<GATE>/` with histograms suitable for dashboards—re-run gates after tuning to capture fresh numbers (never copy stale values into docs).