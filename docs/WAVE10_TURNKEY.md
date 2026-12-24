# Wave 10 — turnkey release, E2E demo verification & polish

Wave 10 hardens the **demo cold-start** path used by control-plane compose (`127.0.0.1:19851` / `19852`) and Trader Desktop's Backend Monitor.

## Health probes

| Path | Role |
| --- | --- |
| `GET /healthz` | **Liveness** — process up (`{"status":"ok","probe":"liveness"}`) |
| `GET /livez` | **Traffic** — up only when boot finished and not draining |
| `GET /readyz` | **Readiness** — demo JSON includes `sowTopicCount`, `demoSeed`, ingest rate |
| `GET /startupz` | **Boot visibility** — generation, topic count, durable/demo flags |

## Backend Monitor snapshot

`GET /admin/v1/monitor` returns a single JSON document with:

- Throughput counters and gauges (same family as `/metrics`)
- Estimated ingress/delivery latency percentiles (from queue telemetry)
- Per-topic SOW stats and subscriber counts
- Wave 8 safety counters and Wave 7 multi-agent bus snapshot

`GET /admin/v1/diagnostics` embeds the same payload under `wave10BackendMonitor`.

## Verification

```bash
cargo run -p volts-xtask -- verify --id W10_TURNKEY
cargo test -p volts-broker wave10_
```

Golden SOW expectations: [`fixtures/demo/seed-manifest.json`](../fixtures/demo/seed-manifest.json) and `crates/volts-broker/src/demo/golden.rs`.

## Demo broker

```bash
cargo run -p volts-broker -- --demo
# or VOLTS_DEMO=1
```

Graceful shutdown: `SIGINT` / `SIGTERM` clears readiness, drains listeners, and flushes durable state when `--data-dir` is set.