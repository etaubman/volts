# Demo cold-start and operator runbook

Choose `--demo` to explore seeded topics, [Compose](#docker-compose-broker--sim--console) for a live stream or a [durable node](#production-single-node-non-demo) to keep state across restarts. See [operator procedures](operations/runbooks.md) for backup, failover and upgrades.

## Single-command cold start (demo profile)

Run from the repository root with a clean environment. This starts the broker with seeded AI and `td.*` topics on loopback. Open the [Operations Console](console.md) separately.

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

Inspect `td.orders` first. The demo also seeds quotes, executions, control records, `stack.health` and AI state topics. SDK examples write to the separate default topic. A broker started with no topic flag serves `events`, and `orders` remains a deprecated alias for one release.

### Docker compose (broker + sim + console)

Run from the repository root with the local broker stopped.

```bash
docker compose up --build
```

Open `http://127.0.0.1:8080` and select `events`. Compose starts a development broker on loopback ports `9000` and `9100`. After the readiness check passes, the simulator streams orders with seed 42 and a default rate of 2,000 events per second. Use `docker compose down` to stop the stack.

## Health endpoints

| Path | Meaning |
|---|---|
| `GET /healthz` | Liveness JSON (`status: ok`) |
| `GET /livez` | Accepting traffic (not draining) |
| `GET /readyz` | Readiness. Demo JSON includes `uptimeMs`, `sowTopicCount`, `aiTopicIngestRate`, `demoSeed` |
| `GET /startupz` | Boot visibility (`topicCount`, `demo`, `generation`) |
| `GET /admin/v1/monitor` | Backend Monitor snapshot (latency estimates, SOW stats, safety, multi-agent) |
| `GET /metrics` or `/stats` | JSON counters (generation label in exports) |

Run these checks in another terminal.

```bash
curl -fsS http://127.0.0.1:9100/startupz
curl -fsS http://127.0.0.1:9100/readyz
```

For the default demo expect `"demo":true`, `"durable":false` and `"generation":"demo-g-42"` on `/startupz`. Wait for `"status":"ready"` on `/readyz`. See [metrics](operations/metrics.md) for alerts and replication checks.

## Demo admin API (only with `--demo`)

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/admin/v1/demo/reset` or `.../reset_demo` | Wipe volatile SOW and re-run showcase seed |
| `POST` | `/admin/v1/demo/chaos_drill` | Run phased chaos drill (`{"phase":"pause"}` or `{"phase":"resume"}`) |
| `GET` | `/admin/v1/demo/telemetry` | Demo telemetry JSON |

**Reset discards changes in the volatile demo.** Check `/startupz` before running this against a disposable local instance.

```bash
curl -fsS -X POST http://127.0.0.1:9100/admin/v1/demo/reset_demo -H 'Content-Type: application/json' -d '{}'
```

## Graceful shutdown

1. Stop publishers / simulators (`Ctrl+C` on `volts-sim`, or `docker compose stop simulator`).
2. Send **SIGTERM** to `volts-broker` (`docker compose stop broker` sends SIGTERM).
3. Wait for the process to exit. Review persistence errors before restarting a durable instance. Demo state disappears on shutdown.

## Log inspection

The default filter includes `volts_broker=info` (see `volts_broker::log_filter`). WebSocket libraries are capped at `debug` so `Authorization` and `HELLO` tokens are not logged at `trace`.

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
| `NOT_LEADER` after failover | Stale epoch or fenced node | Confirm [writer ownership](runbooks/multi-site-dr.md) before reconnecting |
| `SLOW_CLIENT` disconnect | Subscriber lag | Reduce consumer lag and reconnect from a saved bookmark or fresh snapshot |
| `BUSY` on bookmark replay | Catch-up barrier exceeded | Retry and review `VOLTS_SNAPSHOT_CATCHUP_BYTES` or memory profile |
| `CORRUPT_LOG` on durable topic | Journal integrity or write failure | Pause writes and follow [recovery](runbooks/recovery.md) |
| Demo reset 404 | Broker not started with `--demo` | Restart with `--demo` flag |
| Empty AI topics in UI | Not subscribed / wrong port | Verify `demo` on `/startupz` and select the intended topic |

## Production single-node (non-demo)

Follow [secure startup](SECURITY_AND_AUTH.md#broker-terminated-tls) for a single command with the data directory, TLS credentials, session principals and admin token. Verify both access paths using the [hardening checklist](SECURITY_AND_AUTH.md#production-hardening-checklist). Review [configuration precedence](CONFIG_REFERENCE.md#broker--runtime) before installing a service.

## Verification commands (operator)

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo doc --no-deps --locked
cargo test --workspace --locked
./examples/run rust
```

See [qualification](operations/qualification.md) for the release gates and evidence paths.
