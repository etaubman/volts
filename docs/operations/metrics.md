# Metrics & observability

## Endpoint

`GET /metrics` and `GET /stats` on the **admin** listener return JSON (`CounterSnapshot` from `crates/volts-broker/src/metrics.rs`).

Start with these read-only requests against a local broker. The probes and JSON counters are accessible even when the admin API requires a token.

```bash
curl -fsS http://127.0.0.1:9100/startupz
curl -fsS http://127.0.0.1:9100/readyz
curl -fsS http://127.0.0.1:9100/metrics | jq '{
  generation, received, rejected, committed, checkpoint_failures,
  wal, slow_clients, snapshot_overruns, replicas: .gauges.replicas
}'
```

Compare counters over the same interval, accounting for process restarts. One commit may reach many sessions. Use the authenticated [admin path](../SECURITY_AND_AUTH.md#admin-api-authentication) for per-topic detail.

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
| `recovery_status` | Replay position such as `live` or `catch_up` |
| `gauges.replicationLagEntriesMax` | On a primary, the most entries any replica has not acknowledged (head minus acknowledged offset). On a replica, how far it is behind |
| `gauges.replicaLagEntries`, `gauges.replicaLagBytes`, `gauges.replicaLastAckAgeMs` | Maximum on a primary across every `(replica, topic, stream)`, never a sum |
| `gauges.replicasStalled` | Connected replicas that are behind and acknowledged no progress for `--replica-stall-after-ms` |
| `gauges.replicationEpoch`, `gauges.replicas[]` | Leader epoch, and one row per replica stream with `replica` (connection), `node`, `epoch`, `topic`, `stream`, `head`, `sent`, `acked`, `replicaLagEntries`, `replicaLagBytes`, `replicaAckLevel`, `replicaLastAckAgeMs`, `state` (`live`, `catching_up`, `stalled`) and the last batch's entries and byte budget |
| `wal.syncRetries`, `wal.syncFailures`, `wal.fencedLanes` | Local sync retries, failed syncs and fenced write lanes |
| `checkpoints`, `checkpoint_failures` | Checkpoints written and failed. The reason is `checkpointError` per topic in `/admin/v1/stats` |
| `commitLanes[]` in `/admin/v1/stats` | One row per published topic: `queuedRuns` waiting behind the commit in progress, `lastFusedRuns` committed together, `lastQueueAgeUs` and `maxQueueAgeUs` from submission to commit start, and `failed` when the topic refuses writes until a restart |
| `instrumentation` | Queue telemetry. `allocation` is `null` because the broker does not measure its allocator (use `gauges.processRssBytes` for memory) |

## Health

| Path | Use |
|---|---|
| `/healthz` | Process liveness |
| `/livez` | Returns 503 during drain or before readiness |
| `/startupz` | Generation, topic count, profile, demo and durability |
| `/readyz` | Returns 200 when ready. The field `replication` lists role, epoch and stalled replicas |

## Suggested alerts

| Signal | Likely cause | First action |
|---|---|---|
| `readyz` not 200 | Shutdown or boot in progress | Check logs and verify single `data_dir` lock |
| `gauges.replicasStalled` > 0 | A replica is connected but not acknowledging | `readyz` `replication.stalled` names it. Check that host's disk and `GET /admin/v1/replication` |
| Rejections rise relative to received frames | Invalid requests or missing permissions | Check client error codes and `GET /admin/v1/policy` |
| `wal.syncFailures` or `wal.fencedLanes` rises | Failed storage sync | Pause writes, inspect logs and follow [recovery](../runbooks/recovery.md) |
| `checkpoint_failures` rising | A topic cannot write its checkpoint, so its journal keeps growing | Read `checkpointError` and `uncheckpointedEntries` for the topic in `/admin/v1/stats`. The broker retries every 5 s |
| Rising `slow_clients` counters | Subscribers falling behind | Inspect queue depth and subscriber throughput before tuning backlog |
| Disk pressure | `VOLTS_DISK_PRESSURE` or real ENOSPC | Check free space and checkpoint cadence. Preserve the journal |

## Grafana / Prometheus

Use the [loopback exporter and Grafana dashboards](../../deploy/observability/README.md) to collect the existing JSON snapshot with Prometheus or the OpenTelemetry Collector. The exporter runs separately and reads aggregate metrics from the admin listener.

Instrument ID gates (`P01`–`P07`) write evidence under `target/evidence/<GATE>/` with histograms suitable for dashboards—re-run gates after tuning to capture fresh numbers (never copy stale values into docs).
