# Metrics & observability

## Endpoint

`GET /metrics` and `GET /stats` on the **admin** listener return JSON (`CounterSnapshot` from `crates/volts-broker/src/metrics.rs`).

Example fields:

| Field | Meaning |
|---|---|
| `received` | Frames accepted at ingress |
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
| `instrumentation` | Allocation + queue telemetry (`volts-instrument`) |

## Health

| Path | Use |
|---|---|
| `/healthz` | Process up |
| `/readyz` | Ready for traffic (not shutting down) |

## Suggested alerts

| Signal | Likely cause | First action |
|---|---|---|
| `readyz` not 200 | Shutdown or boot in progress | Check logs; verify single `data_dir` lock |
| `rejected` / `received` ratio spike | Policy epoch drift or bad publishers | Compare `GET /admin/v1/policy` epoch vs clients |
| `recovery_status` stuck | Durable replay backlog | Inspect partition dir; run digest CLI (see [recovery](../runbooks/recovery.md)) |
| `enqueued` ≫ `transmitted` | Slow consumers | Inspect subscription count; enable conflation; scale consumers |
| Disk pressure hook active | `VOLTS_DISK_PRESSURE` or real ENOSPC | Free disk; verify checkpoint cadence |

## Grafana / Prometheus

The broker exports **JSON** metrics today. For Prometheus scrape, use a small JSON-to-exporter sidecar or transform in your agent. Map counter fields to Prometheus `counter` metrics with a `generation` label.

Instrument ID gates (`P01`–`P07`) write evidence under `target/evidence/<GATE>/` with histograms suitable for dashboards—re-run gates after tuning to capture fresh numbers (never copy stale values into docs).