# Configuration schema reference

Use the [broker CLI](../crates/volts-broker/src/main.rs) for a running service and [`BrokerConfig`](../crates/volts-broker/src/config.rs) when embedding it. To see flags for this checkout, run `cargo run --locked -p volts-broker -- --help` from the repository root.

The default process serves volatile state on loopback. Supply distinct numeric IP and port pairs for the WebSocket and admin listeners. Check `GET /startupz` for generation, profile, demo mode and durability before admitting traffic.

## CLI flags (`volts-broker`)

| Flag | Default | Validation / notes |
|---|---|---|
| `--ws-bind` | `127.0.0.1:9000` | Client WebSocket listen address |
| `--admin-bind` | `127.0.0.1:9100` | Admin HTTP listen address |
| `--profile` | `dev` | `dev` \| `prod` \| `hardened` (`RuntimeProfile`) |
| `--data-dir` | none | Enables the write-ahead log (WAL) and acquires a single-writer lock |
| `--cluster-dir` | none | Shared lock and leadership files for the [local cluster harness](operations/deployment.md#cluster) |
| `--cluster-node-id` | `1` | u32 node id |
| `--checkpoint-interval-secs` | `30` | Durable checkpoint timer |
| `--checkpoint-every-commits` | `5000` | Checkpoint after N commits |
| `--checkpoint-retain` | `2` | Checkpoint files to keep |
| `--memory-profile` | env-driven | `desktop-8g` name |
| `--replicate-from` | none | Replica of primary `ws://host:port` admin URL |
| `--promote-after-ms` | none | Auto-promote after primary outage (split-brain risk) |
| `--replication-sync-ack` | false | Wait for one replica to write its journal file. Remote fsync can still be pending |
| `--replication-sync-timeout-ms` | `1000` | Sync-ack timeout (min 1 ms) |
| `--replica-stall-after-ms` | `5000` | A behind replica that acknowledges no progress this long is reported stalled (min 1 ms) |
| `--auth-file` | none | JSON principals file |
| `--tls-cert` | none | Requires `--tls-key` |
| `--tls-key` | none | Requires `--tls-cert` |
| `--demo` | false | Seed an in-memory demo on the configured ports |
| `--demo-seed` | `42` | Showcase RNG seed |
| `--query-indexes` | none | Operator JSON catalog of application query indexes |
| `--read-fields` | none | Per-principal application read allowlists; requires authentication |
| `--exact-history` | false | Record exact commit times for historical reads |
| `--transactions` | false | Admit local transactions and atomic WAL shipping; requires `--data-dir` |
| `--work-queues` | none | Operator JSON catalog of named durable queues; requires authentication |
| `--topic-manifest` | none | Bind one topic to a schema manifest; repeat per topic |
| `--codec-registry` | false | Enable native WebSocket profiles; requires `native-codecs` build and matching `--codec-layout` per `--topic-manifest` |
| `--codec-layout` | none | Layout JSON sidecar for a manifest; repeatable; requires `--codec-registry` |
| `--enable-protobuf` | false | Allow experimental Protobuf profile where the layout declares it; requires `--codec-registry` |
| `--native-data-dir` | none | Dedicated journaled native root; conflicts with `--data-dir`; requires `--codec-registry` |
| `--create-native-root` | false | Initialize an empty native data root on first start only; requires `--native-data-dir` |
| `--native-mixed` | false | Authorized JSON business access on mapped native topics; requires `--codec-registry` |
| `--native-read-only` | false | Recover native state and refuse native writes; requires `--native-data-dir` |
| `--native-no-bind` | false | Recovery reader: suppress native WebSocket negotiation; requires `--native-read-only` |
| `--multi-topic-publish` | false | Experimental independent-topic staging. Off by default. When on, WELCOME advertises `dx_multi_topic_publish_v1`, and eligible volatile publisher-only publishes with `independentTopics: true` are grouped by topic. Dispatch is still serial |
| `--dx-commit-wake` | false | Ordinary `SUBSCRIBE_QUERY` and `SUBSCRIBE_CHANGES` workers drain on the commit signal instead of the 20 ms poll. Joins, windows and aggregates keep the poll |
| `--dx-view-batches` | false | Requires `--dx-commit-wake`. Reserved; exact query delivery stays in force |
| `--dx-share-plans` | false | Requires `--dx-commit-wake`. Reserved; live queries keep private evaluators unless `--dx-plan-shadow` is also on |
| `--dx-plan-shadow` | false | Requires `--dx-share-plans`. Records shadow registry attaches; private output stays authoritative |
| `--codec-registry` | none | Experimental native codecs. Off unless the broker is built with `native-codecs` and this flag loads a catalog from one or more `--codec-layout` files with matching `--topic-manifest` files |
| `--codec-layout` | none | Bind one SBE or Protobuf layout descriptor; repeat per native topic |
| `--enable-protobuf` | false | Allow `flux.protobuf.v1` on descriptors with a Protobuf mapping |
| `--native-mixed` | false | Allow authorized JSON access on native topics |
| `--native-data-dir` | none | Separate journal root for native topics; do not combine with `--data-dir` |
| `--create-native-root` | false | One-time initialization for a new `--native-data-dir` |
| `--native-read-only` | false | Recover a native root without accepting new native writes |
| `--native-no-bind` | false | Disable binary subprotocol negotiation on a read-only recovery instance |

`--replicate-from` cannot combine with `--cluster-dir`. `--replication-sync-ack` requires `--data-dir`. A timeout can follow a local commit. See [replication and promotion](runbooks/multi-site-dr.md).

Run [demo mode](OPERATOR_RUNBOOK.md) separately. It switches to volatile state and disables reload polling. Startup can still acquire a data directory lock before applying demo settings.

## `BrokerConfig` fields (library / runtime)

| Field | Default (in-memory dev) | Description |
|---|---|---|
| `ws_bind` / `admin_bind` | 9000 / 9100 | Socket addresses |
| `generation` | `g1` | Topic generation string (`demo-g-*` in demo) |
| `topic_name` / `topic_id` | `events` / `events-fixture` | Default topic. `orders` remains a deprecated alias for one release |
| `hello_timeout_secs` | `5` | HELLO deadline |
| `volatile_retention_entries` | `100_000` (dev applies memory profile) | Volatile log entries |
| `sow_max_keys` | `0` → uses retention | Per-topic SOW key cap |
| `delivery_queue_capacity` | `16` (profile-scaled) | Per-session queue depth |
| `checkpoint_policy` | 30s / 5000 commits / retain 2 | Durable checkpoints |
| `slow_client` | `drop_newest`, backlog 0 | Default slow-consumer policy |
| `topic_hold_max_bytes` | 256 MiB | Per-topic hold behind full queues |
| `join_right_topic` | `securities` | Right side of live join |
| `replication` | none | Optional replica config |
| `replication_sync_ack` | none | Optional sync duration |
| `replica_stall_after` | 5 s | Stall interval for replica lag reporting |
| `auth_principals` / `auth_file` | none | Session auth |
| `tls` | none | PEM paths |
| `transport_timeouts` | defaults | Handshake / header read |
| `reload_poll` | 2s | TLS/auth file poll (`None` in demo) |
| `admin_token` | none | Admin bearer token |
| `demo` | none | `DemoConfig` when `--demo` |
| `transactions` | false | Local transactions and atomic WAL shipping |
| `work_queues` | empty | Named durable queues |
| `query_indexes` | empty | Application query indexes |
| `exact_history` | false | Exact commit-time history |
| `topic_manifests` | empty | Per-topic schema manifests |
| `codec_registry` | false | Native WebSocket profiles enabled |
| `codec_layouts` | empty | Per-topic layout sidecars |
| `enable_protobuf` | false | Protobuf profile allowed |
| `native_data_dir` | none | Separate native journal root |
| `create_native_root` | false | First-start native root init |
| `native_mixed` | false | JSON reads on native-mapped topics |
| `native_read_only` | false | Native recovery without writes |
| `native_no_bind` | false | Suppress native WS on recovery reader |
| `read_fields` | empty | Application read allowlists |

These library defaults precede CLI sizing. A default CLI process applies the [memory profile](#memory-profile-presets-voltsmemoryprofile) and starts with 8,192 retained entries, 8,192 keys and 256 queue slots.

## Environment variables

### Broker / runtime

- Explicit CLI values take precedence for auth and TLS paths, upstream URL and promotion delay.
- Valid checkpoint, replication timeout and stall interval environment values override their CLI flags. Invalid numeric environment values can silently fall back to defaults.
- Either the CLI flag or the corresponding truthy environment value enables demo mode or synchronous replication acknowledgements.

| Variable | Overrides | Bounds / values |
|---|---|---|
| `VOLTS_DEMO` | Demo mode | `1`, `true`, `on`, `yes` |
| `VOLTS_MEMORY_PROFILE` | Base profile | `desktop-8g`, `desktop_8g` |
| `VOLTS_MEMORY_BUDGET_MB` | Budget-derived profile | usize > 0 |
| `VOLTS_VOLATILE_RETENTION_ENTRIES` | Retention | max(64, n) |
| `VOLTS_SOW_MAX_KEYS` | SOW cap | max(1, n) |
| `VOLTS_SLOW_CLIENT_POLICY` | Slow policy | `drop_newest`, `drop_oldest`, `disconnect` |
| `VOLTS_SLOW_CLIENT_BACKLOG` | Backlog size | usize |
| `VOLTS_TOPIC_HOLD_MAX_BYTES` | Topic hold | Bytes, 0 removes the limit |
| `VOLTS_JOIN_RIGHT_TOPIC` | Join topic | Empty disables the feed |
| `VOLTS_LIVE_VIEW_TOPICS` | Build these live views before readiness. Other views build on demand | comma-separated topic names |
| `VOLTS_SNAPSHOT_CATCHUP_BYTES` | Replay barrier | Bytes, 0 removes the limit |
| `VOLTS_RETENTION_BYTES_PER_TOPIC` | Volatile byte cap | 0 removes the byte limit |
| `VOLTS_WAL_RETAIN_ENTRIES` | WAL history | 0 keeps all entries |
| `VOLTS_WAL_SEGMENT_BYTES` | Segment roll | min 4096 |
| `VOLTS_WAL_SYNC_MODE` | Sync behavior | Deferred by default. `inline`/`sync`/`always`, `deferred`/`background`/`async` |
| `VOLTS_REQUIRE_REPLICA_DURABLE` | Sync mode validation | Rejects inline WAL sync with `--replication-sync-ack` when enabled |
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
| `VOLTS_ADMIN_TOKEN_FILE` | Admin auth file | Takes precedence. A blank token disables the check |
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

Choose `--memory-profile desktop-8g` for the named desktop preset. Otherwise `VOLTS_MEMORY_PROFILE` can select it. A positive `VOLTS_MEMORY_BUDGET_MB` derives a scaled profile when no preset is selected. Setting the budget to 8192 can give different limits from the named preset.

| [Preset](../crates/volts-model/src/memory_profile.rs) | Budget (MiB) | Retained entries | Queue slots | Snapshot catch-up | WAL entries |
|---|---:|---:|---:|---:|---:|
| `ci_defaults()` | 512 | 8,192 | 256 | 64 MiB | 1,000,000 |
| `desktop_8g()` | 8,192 | 2,000,000 | 65,536 | 512 MiB | 4,000,000 |

Treat the budget as a sizing input. Track actual memory with `gauges.processRssBytes`. Set `VOLTS_SOW_MAX_KEYS` separately when changing volatile retention.

## Auth file JSON schema

```json
{
  "principals": [
    {
      "id": "string",
      "tenant": "string",
      "roles": ["writer"],
      "topics": ["orders", "agent.*"],
      "tokens": ["replace-with-long-random-secret"]
    }
  ]
}
```

Supply precomputed fingerprints in `tokenSha256` if preferred. Revocation and admin mutations persist under `--data-dir` (see [`SECURITY_AND_AUTH.md`](SECURITY_AND_AUTH.md)).

## Application CLI (`volts` from `volts-cli`)

Built separately from `volts-broker`. Streaming watch requires `--endpoint` and `--format jsonl`.

| Flag | Default | Notes |
|---|---|---|
| `watch --stream` | off | Topic-level JSONL; conflicts with non-stream `watch --limit` |
| `watch --follow` | off | Requires `--stream`; continues after snapshot/replay init |
| `watch --resume PATH` | none | Processed bookmark JSON; requires `--follow` |
| `watch --changes N` | none | Stop after N live changes; requires `--follow` |
| `watch --max-pages` | 4096 | Initialization frame budget; requires `--stream` |
| `watch --max-bytes` | 16777216 | Init serialization budget and max live frame size |
| `--deadline-ms` (global) | 10000 | Applies to watch and other operations; max 300000 |

## Related

- [`OPERATOR_RUNBOOK.md`](OPERATOR_RUNBOOK.md)
- [`operations/deployment.md`](operations/deployment.md)
