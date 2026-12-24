# Demo cold-start and operator runbook

Turnkey paths for local demos, health checks, seeded showcase data, graceful shutdown, logs, and common recovery. For HA, backup, and Raft procedures see [`operations/runbooks.md`](operations/runbooks.md).

## Single-command cold start (demo profile)

No Docker required. In-memory broker, loopback binds, deterministic AI + `td.*` seed:

```bash
cargo run --locked -p volts-broker --release -- --demo
```

| Setting | Value |
|---|---|
| WebSocket | `ws://127.0.0.1:9000/v1/ws` |
| Admin HTTP | `http://127.0.0.1:9100` |
| Seed | `42` (override with `--demo-seed N`) |
| Data | Volatile (no `--data-dir`) |
| Generation | `demo-g-{seed}` |

For a different seed, use the following command. Pass `--ws-bind 127.0.0.1:19851 --admin-bind 127.0.0.1:19852` if a desktop integration expects those ports.

```bash
cargo run --locked -p volts-broker --release -- --demo --demo-seed 9001
```

### What gets seeded

On startup the broker calls `seed_demo_showcase`: showcase quotes, orders, executions, control, `stack.health`, and all topics from `demo::ai_sow_topic_names()` (see [`AI_SOW_TOPICS.md`](AI_SOW_TOPICS.md)). Gate: `demo_cold_start_e2e` integration test.

### Docker compose (broker + sim + console)

Run from the repository root with the local broker stopped.

```bash
docker compose up --build
```

- Broker: `127.0.0.1:9000` / `9100`
- Console: `http://127.0.0.1:8080`
- Simulator connects after broker `readyz` passes

## Health endpoints

| Path | Meaning |
|---|---|
| `GET /healthz` | Liveness JSON (`status: ok`) |
| `GET /livez` | Accepting traffic (not draining) |
| `GET /readyz` | Readiness; demo JSON includes `uptimeMs`, `sowTopicCount`, `aiTopicIngestRate`, `demoSeed` |
| `GET /startupz` | Boot visibility (`topicCount`, `demo`, `generation`) |
| `GET /admin/v1/monitor` | Backend Monitor snapshot (latency estimates, SOW stats, safety, multi-agent) |
| `GET /metrics` or `/stats` | JSON counters (generation label in exports) |

Demo readiness example:

```bash
curl -fsS http://127.0.0.1:9100/readyz | jq .
```

Expect `"status": "ready"` once seeding completes (usually < 1s).

Standard dev broker (no `--demo`):

```bash
curl -fsS http://127.0.0.1:9100/readyz
curl -fsS http://127.0.0.1:9100/metrics
```

## Demo admin API (only with `--demo`)

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/admin/v1/demo/reset` or `.../reset_demo` | Wipe volatile SOW and re-run showcase seed |
| `POST` | `/admin/v1/demo/chaos_drill` | Run phased chaos drill (`{"phase":"..."}`) |
| `GET` | `/admin/v1/demo/telemetry` | Demo telemetry JSON |

Reset example:

```bash
curl -fsS -X POST http://127.0.0.1:9100/admin/v1/demo/reset_demo -H 'Content-Type: application/json' -d '{}'
```

## Graceful shutdown

1. Stop publishers / simulators (`Ctrl+C` on `volts-sim`, or `docker compose stop simulator`).
2. Send **SIGTERM** to `volts-broker` (`docker compose stop broker` sends SIGTERM).
3. With `--data-dir`, the process flushes WAL, checkpoints durable lanes, and persists service state before exit.

Demo mode has no durable data; shutdown is immediate after listeners close.

## Log inspection

Default filter: `volts_broker=info` (see `volts_broker::log_filter`). WebSocket libraries are capped at `debug` so `Authorization` and `HELLO` tokens are not logged at `trace`.

```bash
RUST_LOG=volts_broker=debug,info cargo run --locked -p volts-broker -- --demo
```

Startup diagnostics (topology, WAL sync mode, hugepages) log once at boot under target `volts_broker::startup`.

## Common failures and recovery

| Symptom | Likely cause | Recovery |
|---|---|---|
| `readyz` never 200 | Port conflict on 9000/9100 | Free port or change `--ws-bind` / `--admin-bind` |
| Second broker exits on start | `data_dir` file lock | Run single writer per partition directory |
| `HELLO` fails / wrong subprotocol | Client not using `flux.json.v1` | Fix URL path `/v1/ws` and subprotocol |
| `NOT_LEADER` after failover | Stale epoch or fenced node | Reconnect using `leaderWs` from error; run promote/fence per [`protocol.md`](protocol.md) |
| `SLOW_CLIENT` disconnect | Subscriber lag | Resubscribe with `cursor` bookmark; widen backlog or fix consumer |
| `BUSY` on bookmark replay | Catch-up barrier exceeded | Retry; raise `VOLTS_SNAPSHOT_CATCHUP_BYTES` or memory profile |
| `CORRUPT_LOG` on durable topic | WAL fsync failure | Restore from checkpoint; see [`runbooks/recovery.md`](runbooks/recovery.md) |
| Demo reset 404 | Broker not started with `--demo` | Restart with `--demo` flag |
| Empty AI topics in UI | Not subscribed / wrong port | Point TD at `9000` in demo or re-run reset |

## Production single-node (non-demo)

```bash
mkdir -p /var/lib/volts/data
cargo run --locked -p volts-broker --release -- \
  --data-dir /var/lib/volts/data \
  --admin-bind 127.0.0.1:9100 \
  --ws-bind 127.0.0.1:9000 \
  --profile prod \
  --auth-file ./config/auth.json \
  --tls-cert ./tls/cert.pem \
  --tls-key ./tls/key.pem
```

See [`SECURITY_AND_AUTH.md`](SECURITY_AND_AUTH.md) and [`CONFIG_REFERENCE.md`](CONFIG_REFERENCE.md).

## Verification commands (operator)

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo doc --no-deps --locked
cargo test --workspace --locked
./examples/run rust
```

Evidence gates: [`operations/qualification.md`](operations/qualification.md).
