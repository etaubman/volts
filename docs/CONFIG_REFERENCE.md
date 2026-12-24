# Configuration schema reference

All settings for `volts-broker` (also `voltsd` entrypoint). Sources: CLI (`main.rs`), `BrokerConfig` (`config.rs`), `VoltsMemoryProfile` (`volts-model`), and environment overrides.

## CLI flags (`volts-broker`)

| Flag | Default | Validation / notes |
|---|---|---|
| `--ws-bind` | `127.0.0.1:9000` | Client WebSocket listen address |
| `--admin-bind` | `127.0.0.1:9100` | Admin HTTP listen address |
| `--profile` | `dev` | `dev` \| `prod` \| `hardened` (`RuntimeProfile`) |
| `--data-dir` | none | Enables durable WAL; single-writer lock |
| `--cluster-dir` | none | Raft metadata directory |
| `--cluster-node-id` | `1` | u32 node id |
| `--checkpoint-interval-secs` | `30` | Durable checkpoint timer |
| `--checkpoint-every-commits` | `5000` | Checkpoint after N commits |
| `--checkpoint-retain` | `2` | Checkpoint files to keep |
| `--memory-profile` | env-driven | `desktop-8g` name |
| `--replicate-from` | none | Replica of primary `ws://host:port` admin URL |
| `--promote-after-ms` | none | Auto-promote after primary outage (split-brain risk) |
| `--replication-sync-ack` | false | Durable ACK after one replica has written the entry to its journal file (not fsynced) |
| `--replication-sync-timeout-ms` | `1000` | Sync-ack timeout (min 1 ms) |
| `--replica-stall-after-ms` | `5000` | A behind replica that acknowledges no progress this long is reported stalled (min 1 ms) |
| `--auth-file` | none | JSON principals file |
| `--tls-cert` | none | Requires `--tls-key` |
| `--tls-key` | none | Requires `--tls-cert` |
| `--demo` | false | Seed an in-memory demo on the configured ports |
| `--demo-seed` | `42` | Showcase RNG seed |

`--replicate-from` cannot combine with `--cluster-dir`. `--replication-sync-ack` requires `--data-dir`.

## `BrokerConfig` fields (library / runtime)

| Field | Default (in-memory dev) | Description |
|---|---|---|
| `ws_bind` / `admin_bind` | 9000 / 9100 | Socket addresses |
| `generation` | `g1` | Topic generation string (`demo-g-*` in demo) |
| `topic_name` / `topic_id` | `orders` / `orders-fixture` | Fixture topic defaults |
| `hello_timeout_secs` | `5` | HELLO deadline |
| `volatile_retention_entries` | `100_000` (dev applies memory profile) | Volatile log entries |
| `sow_max_keys` | `0` → uses retention | Per-topic SOW key cap |
| `delivery_queue_capacity` | `16` (profile-scaled) | Per-session queue depth |
| `checkpoint_policy` | 30s / 5000 commits / retain 2 | Durable checkpoints |
| `slow_client` | `drop_newest`, backlog 0 | Default slow-consumer policy |
| `topic_hold_max_bytes` | `DEFAULT_TOPIC_HOLD_BYTES` | Per-topic hold behind full queues |
| `join_right_topic` | join feed default | Right side of live join |
| `replication` | none | Optional replica config |
| `replication_sync_ack` | none | Optional sync duration |
| `replica_stall_after` | 5 s | Stall interval for replica lag reporting |
| `auth_principals` / `auth_file` | none | Session auth |
| `tls` | none | PEM paths |
| `transport_timeouts` | defaults | Handshake / header read |
| `reload_poll` | 2s | TLS/auth file poll (`None` in demo) |
| `admin_token` | none | Admin bearer token |
| `demo` | none | `DemoConfig` when `--demo` |

`with_profile(dev)` applies `VoltsMemoryProfile` retention and queue sizes. `validate_profile()` runs `RuntimeProfileConfig::validate()`.

## Environment variables

### Broker / runtime

| Variable | Overrides | Bounds / values |
|---|---|---|
| `VOLTS_MEMORY_PROFILE` | Base profile | `desktop-8g`, `desktop_8g` |
| `VOLTS_MEMORY_BUDGET_MB` | Budget-derived profile | usize > 0 |
| `VOLTS_VOLATILE_RETENTION_ENTRIES` | Retention | max(64, n) |
| `VOLTS_SOW_MAX_KEYS` | SOW cap | max(1, n) |
| `VOLTS_SLOW_CLIENT_POLICY` | Slow policy | `drop_newest`, `drop_oldest`, `disconnect` |
| `VOLTS_SLOW_CLIENT_BACKLOG` | Backlog size | usize |
| `VOLTS_TOPIC_HOLD_MAX_BYTES` | Topic hold | usize |
| `VOLTS_JOIN_RIGHT_TOPIC` | Join topic | string |
| `VOLTS_LIVE_VIEW_TOPICS` | Topics whose live views are built before the broker reports ready; other topics build theirs when a view is first asked for | comma-separated topic names |
| `VOLTS_SNAPSHOT_CATCHUP_BYTES` | Replay barrier | usize (via memory profile) |
| `VOLTS_RETENTION_BYTES_PER_TOPIC` | Volatile byte cap | usize |
| `VOLTS_WAL_RETAIN_ENTRIES` | WAL history | u64 |
| `VOLTS_WAL_SEGMENT_BYTES` | Segment roll | min 4096 |
| `VOLTS_WAL_SYNC_MODE` | Sync behavior | `inline`/`sync`/`always`, `deferred`/`background`/`async` |
| `VOLTS_CHECKPOINT_INTERVAL_SECS` | Checkpoint timer | u64 |
| `VOLTS_CHECKPOINT_EVERY_COMMITS` | Checkpoint commits | u64 |
| `VOLTS_CHECKPOINT_RETAIN` | Checkpoint retain | usize |
| `VOLTS_REPLICATE_FROM` | Replica primary URL | string |
| `VOLTS_PROMOTE_AFTER_MS` | Auto promote | u64 |
| `VOLTS_REPLICATION_SYNC_ACK` | Sync ack | `1`, `true`, `on`, `yes` |
| `VOLTS_REPLICATION_SYNC_TIMEOUT_MS` | Sync timeout | u64, min 1 |
| `VOLTS_REPLICA_STALL_AFTER_MS` | Replica stall interval | u64, min 1 |
| `VOLTS_AUTH_FILE` | Auth path | filesystem path |
| `VOLTS_TLS_CERT` / `VOLTS_TLS_KEY` | TLS paths | both required together |
| `VOLTS_TLS_HANDSHAKE_TIMEOUT_MS` | TLS handshake | min 1 |
| `VOLTS_HEADER_READ_TIMEOUT_MS` | Header read | min 1 |
| `VOLTS_HELLO_TIMEOUT_SECS` | HELLO | min 1 |
| `VOLTS_RELOAD_POLL_MS` | File poll | `0` disables poll |
| `VOLTS_ADMIN_TOKEN` | Admin auth | secret (prefer file) |
| `VOLTS_ADMIN_TOKEN_FILE` | Admin auth file | path |
| `VOLTS_DISK_PRESSURE` | `1` forces pressure flag | test hook |
| `RUST_LOG` | Tracing | see `log_filter()` |

### Qualification / CI

| Variable | Effect |
|---|---|
| `VOLTS_CI` | Shrink benches and some gates |
| `VOLTS_FULL` | Full-scale DESKTOP_ACCEPT / soak |
| `VOLTS_SOAK_HOURS` | P07 duration |
| `VOLTS_SOAK_FULL` | Full soak profile |
| `VOLTS_FAILPOINT` | Storage fault injection (tests) |
| `VOLTS_FORCE_SHM_ONLY` | SHM transport tests |
| `VOLTS_TRANSPORT` | `tcp` to disable SHM |
| `REFERENCE_ENDPOINT` | Optional endpoint for comparison with a reference broker |

### Docker compose (`docker-compose.yml`)

| Variable | Service | Default |
|---|---|---|
| `VOLTS_BROKER_WS` | simulator | `ws://broker:9000/v1/ws` |
| `VOLTS_SIM_SEED` | simulator | `42` |
| `VOLTS_SIM_RATE` | simulator | `2000` |

The console uses its own origin. Nginx proxies WebSocket and admin requests to the broker service.

### Simulator (`tools/sim`)

Pass `--seed` before the `stream` subcommand. The simulator image supplies `--url`, `--rate` and `--seed` from the variables above.

## Runtime profile validation (`volts-policy`)

| Check | Dev | Prod |
|---|---|---|
| Anonymous ingress | Allowed | Rejected |
| Wildcard CORS | Allowed | Rejected |
| TLS required | No | Yes in policy. Supply actual listener files separately |
| Public bind without TLS | — | Rejected |

## Memory profile presets (`VoltsMemoryProfile`)

| Preset | budget_mb | volatile_retention_entries (approx) | snapshot_catchup_bytes |
|---|---|---|---|
| `ci_defaults()` | 512 | 8_192 | 64 MiB |
| `desktop_8g()` | 8192 | 2_000_000 | 512 MiB |
| `from_budget_mb(n)` | n | scaled ~25% budget / 512 B | scaled |

## Auth file JSON schema

```json
{
  "principals": [
    {
      "id": "string",
      "tenant": "string",
      "roles": ["publisher"],
      "topics": ["orders", "agent.*"],
      "tokens": ["bearer-secret"],
      "tokenSha256": ["optional-prehashed"]
    }
  ]
}
```

Revocation and admin mutations persist under `--data-dir` (see [`SECURITY_AND_AUTH.md`](SECURITY_AND_AUTH.md)).

## Related

- [`OPERATOR_RUNBOOK.md`](OPERATOR_RUNBOOK.md)
- [`operations/deployment.md`](operations/deployment.md)
