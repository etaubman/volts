# Wire protocol & client reference

See [wire examples](wire-examples.md) for complete messages and [live SDK examples](../examples/README.md) for programs you can run.

Frozen v1 schemas live under [`spec/v1/`](../spec/v1/). Frozen subprotocol strings intentionally retain the historical `flux.*` prefix per [ADR 0001](decisions/0001-project-naming-volts.md) and requirements §6.

## Transports

| Transport | Subprotocol / framing | Default path |
|---|---|---|
| JSON WebSocket | `flux.json.v1` | `/v1/ws` on broker WS listener (default `127.0.0.1:9000`) |
| Binary codec | `flux.bin.v1` | 40-byte big-endian header, extension block and payload. The live examples use JSON. |
| Fixed SBE WebSocket | `volts.sbe.v1` | Same `/v1/ws` path, experimental [fixed SBE controls and metadata](../spec/sbe/v1/fixed.md) |
| Experimental native WebSocket | `flux.sbe.v1`, `flux.protobuf.v1` | Same `/v1/ws` path, explicit broker opt-in and [verified profile and schema binding](../spec/sbe/v1/README.md) |

JSON remains the default live profile. See the [conformance notes](../spec/v1/wire-conformance.md) for codec fixtures.

## JSON session lifecycle

1. Client opens WebSocket with subprotocol `flux.json.v1`.
2. Send `HELLO` with a unique `rid`, `versions:[1]`, a `client` name and, when required, a `token`. Optional fields include `capabilities` and the highest leader `epoch` seen. The broker [echoes capabilities](COMPATIBILITY.md#wire-protocol-json-websocket).
3. Server responds with `WELCOME` (limits, generation, policy epoch, leader `epoch`, `role`,
   `leaderWs`).
4. Send commands with distinct `rid` values. Read replies and deliveries continuously. Heartbeats, other replies and other subscriptions can interleave with a snapshot or replay.
5. For `snapshot_live`, wait for `ACCEPTED`, then build a temporary map between `SNAPSHOT_BEGIN` and `SNAPSHOT_END`. There can be zero or more `ROWS` batches. Install the map only at the end marker. Unsubscription or revocation can interrupt the snapshot.
6. Apply `UPSERT` and `REMOVE` for that subscription after the boundary. A row that stops matching produces `REMOVE` with reason `FILTER_EXIT`. Save progress only after applying the data.

Check `WELCOME.limits` before allocating buffers or submitting work. Typical defaults are 1,048,576 bytes per frame, 262,144 bytes per payload, depth 32, 128 subscriptions per session and 256 entries per batch. See the [message schema](../spec/v1/message.schema.json) and [error catalog](../spec/v1/errors.json).

### Identifiers and ordering

| Field | Scope | Client rule |
|---|---|---|
| `rid` | Request | Match each reply to its command. A publish receipt can arrive before or after a live change. |
| `sid`, `ACCEPTED.epoch` | Subscription | Route frames to this subscription instance. Ignore stale epochs after replacing it. |
| `WELCOME.epoch` | Leader | Remember the highest leader epoch across connections. |
| `generation` | Topic history | Save with the rows and cut. Rebuild on a generation change. |
| `dseq` | Sequenced subscription frames | Check for gaps within a delivery stream, including boundary frames. |
| `offset`, `version` | Partition commit, row revision | Keep decimal strings losslessly. Other keys and filtering can cause jumps. |

### Commands

| Command | Request fields beyond `op` and `rid` | Reply or effect |
|---|---|---|
| `PING` | None | `PONG` |
| `PUBLISH` | `topic`, `key`, `data` object or `delete:true`. Optional `expectedVersion` as a decimal string. | [Write outcome and local persistence](RECEIPT_LEVELS.md) |
| `PATCH` | `topic`, `key`, `baseVersion` decimal string, `ops`, optional `expectedVersion` | Check the reply before advancing a local revision. Omitted `expectedVersion` is allowed; blank or non-integer `baseVersion` / `expectedVersion` returns `BAD_SCHEMA`. An undecodable operation rejects the whole patch. |
| `SUBSCRIBE_VIEWPORT` | `subId`, `topic` or `topics[]`, `where`, `orderBy` or `sort`, `offset`, `limit`, optional `conflationScope` / `conflationMs` | Sorted window snapshot, then `VIEWPORT_DELTA` on `MOVE_VIEWPORT`. `orderBy` is `{field, direction}`. `sort` is a documented alias: one `{field, dir}` object or a one-element array of that shape. Raw viewports order by a single key. Unknown fields are rejected. |
| `MOVE_VIEWPORT` | `subId`, new `offset` and `limit` | Overlap-preserving delta for the same viewport subscription. |
| `BATCH` | `entries` containing individual publishes with distinct request IDs | Per-entry replies, then `ACK` with `level:"RECEIVED"`. Entries can succeed independently. |
| `SUBSCRIBE` | `sid`, `topic`, optional `where` and options below | `ACCEPTED`, initial snapshot or replay when requested, then live deliveries |
| `UNSUBSCRIBE` | `sid` and numeric `epoch` from `ACCEPTED` | `END` for the subscription and a command `ACK` |
| `BOOKMARK_ACK` | `topic`, `name`, `bookmark` | Store a [processed position](#bookmarks). |
| `RESUME` | Existing `sid`, `generation`, `cursor` such as `{"0":"42"}` | Repair an existing subscription from the in-memory window. On a new connection, use `SUBSCRIBE` with a bookmark. |
| `CLOSE` | Optional `reason` | `END`, then connection close |

For retry-safe publishing, supply both `producerId` and `producerSeq` on the first write. Keep the pair and payload unchanged on retries. Advance the sequence for each new write. The request ID correlates a reply and has no deduplication role.

### Subscription options

- Start with `mode:"snapshot_live"` and an optional filter such as `"where":"/status = 'WORKING'"`. Use `snapshot:false` for future changes alone, or a [bookmark](#bookmarks) to recover a saved state.
- Use `delta:true` only with a versioned local map. See [Deltas](#deltas).
- Use `mode:"latest"` or `mode:"conflated"` for a latest-value display. The default window is 50 ms. `conflationMs`, `conflationKey` and `conflationMaxKeys` configure the window, grouping paths and key bound.
- Set `conflationScope:"replaceable_state"` on a subscription or viewport for **timed wire conflation** (default `conflationMs` 250 when omitted). This is separate from queue-full backpressure coalescing. Fills, cancels, rejects and terminal removals bypass the open window immediately.
- Name several topics with `topics:["md.AAPL","md.MSFT"]` or a prefix such as `topic:"md.*"` (expanded against the broker catalog). Combine with `where` for partitioned market-data ingest and fan-out.
- Use `SUBSCRIBE_VIEWPORT` / `MOVE_VIEWPORT` for a shared incremental sorted index: the broker reuses row overlap between windows and streams `VIEWPORT_DELTA` updates.
- Choose a [slow-consumer policy](#slow-consumers) explicitly when gaps matter. `select` negotiates top-level field projection; the broker echoes accepted paths on `ACCEPTED` and applies them on snapshot, replay and live delivery. Unsupported paths fail when `selectStrict` is true (the default).

## Leadership, fencing and sync-ack

Each broker persists its leader-epoch history in `replication_epoch.json` under `--data-dir`.
Promoting a replica opens a new epoch and fences the old primary over its replication
stream. When a former primary or replica rejoins with a **diverged local log**, affected topics enter **re-seed**: subscriptions return `NOT_SERVING` until a replacement snapshot installs; the replica cannot promote or serve unacknowledged diverged state.

- Writes to a replica, or to a fenced former primary, get
  `ERROR code:"NOT_LEADER" retryable:true leaderWs:<client URL> epoch:<n>`. A fenced broker
  also refuses `HELLO` with that error, and it sends the error (with `rid:"0"`) to every
  open session before closing it.
- A broker whose epoch is below the `HELLO` `epoch` refuses the session with `NOT_LEADER`
  (`leaderWs: null`), so a client never falls back to a stale primary.
- With `--replication-sync-ack` (`VOLTS_REPLICATION_SYNC_ACK=1`, timeout
  `--replication-sync-timeout-ms` / `VOLTS_REPLICATION_SYNC_TIMEOUT_MS`, default 1000), an
  `ACK level:"APPLIED"` on a durable topic means one replica has applied that offset and
  written it to its journal file (`syncAck.level: "written"`). This waits for one file write. A quorum and replica fsync are outside that guarantee. Only replicas running with `--data-dir` can confirm. The primary rejects peers unable to advertise durable storage with `REPL_ERROR code:"REPLICA_NOT_DURABLE"`. Upgrade replicas first.
- On `ERROR code:"REPLICATION_TIMEOUT" retryable:true offset:<n>`, the primary committed the write but lacks confirmation. Retry with the original producer identity and sequence to avoid another mutation.

The [broker replication stream](../crates/volts-broker/src/replication.rs) uses the following messages.

| Direction | Messages | Purpose |
|---|---|---|
| Primary → replica | `REPL_HELLO`, `REPL_TOPICS`, `REPL_HEAD` | Advertise epoch, history, fencing state, topics and committed positions. |
| Replica → primary | `REPL_FROM` | Request a topic after an offset or request a snapshot. Advertise `durable`. |
| Primary → replica | `REPL_ENTRIES`, `REPL_SNAPSHOT`, `REPL_ERROR` | Transfer records or state with sender epoch, or report an error. |
| Replica → primary | `REPL_ACK`, `REPL_QUORUM_FENCE` | Report topic, applied `offset`, `written`, `synced` and `level`. Older peers can report progress via `level` alone. A journal failure fences the replica from confirmations. |
| Primary → replica | `REPL_BOOKMARKS`, `REPL_BOOKMARK_CHANGES` | Send the whole set or changes after `since`, with `epoch`, `version` and `topics`. |
| Replica → primary | `REPL_BOOKMARKS_ACK` | Confirm `version`. Set `changes:true` for incremental updates. Older peers continue receiving the whole set. |
| Promoted node → former primary | `REPL_FENCE` | Send `epoch`, `leaderWs`, `leaderAdmin`, `leaderNode`. Expect `REPL_FENCED`. |

`GET /admin/v1/replication` lists each connected replica's `applied`, `written` and `synced`
offsets per topic under `replicas`, with what this broker has `sent`, the `unsentEntries` it
still holds for that replica and, with sync-ack, the `unconfirmedEntries` sent but not reported
applied. The gauge `replicationLagEntriesMax` in `/metrics` is the largest `unsentEntries` on a
primary and the replica's own lag on a replica. Each `REPL_ENTRIES` carries up to 2,048
entries and at most 8 MiB, unless a single entry is larger. Topics take turns, and each replica is sent to independently.

## Slow consumers

Set `SUBSCRIBE.slowClient` to a policy name or `{"policy": <name>, "backlog": <messages>}`.
Messages that do not fit the session queue wait in a per-subscription backlog (oldest first,
delivered ahead of newer messages). The policy applies once the backlog is full.

| Policy | When the backlog is full |
|---|---|
| `drop_newest` (default, backlog 0) | Discard the incoming message. The subscriber sees a `dseq` gap |
| `drop_oldest` (default backlog 1024) | Discard the oldest backlogged message, so the newest messages survive |
| `disconnect` | Send `ERROR code:"SLOW_CLIENT" sid:<sid> retryable:true cursor:{"0":"<offset>"}` and close the session (close code 1008) |

The broker default is `VOLTS_SLOW_CLIENT_POLICY` / `VOLTS_SLOW_CLIENT_BACKLOG`. Per-subscription
policy, backlog depth and peak, held bytes peak, catch-up depth, the offset delivered through
and any disconnect cause appear under `slowClient` in `/admin/v1/stats`. Find broker-wide totals
under `counters.slow_clients`. `counters.egress` tracks `writes`,
`short_writes` (the socket took only part), `copied_bytes` (gathered in a session's buffer
first) and `referenced_bytes` (large bodies written straight from the copy sessions share).

The `SLOW_CLIENT` cursor identifies the last offset sent. Resume from the last **processed** offset stored with your application state. These positions can differ when data remains buffered at disconnect.

Protected topics (`td.orders`, `td.executions`, `td.control`, `td.control_ack`) reject lossy `slowClient` policies or a conflation window with `BAD_SCHEMA`. The broker uses `disconnect` with a backlog of at least 4,096. Protected topics have priority on a shared session.

`td.quotes` keeps the latest quote per key for a subscriber that falls behind (bounded by
keys and the topic memory budget) instead of a message backlog, so a stalled reader converges
on the current book.

## Deltas

A delta `UPSERT` carries `delta:true` and `prev:"<version>"`, the version it applies to.
A key's versions can skip commit offsets. Apply a delta only when
`prev` equals the version held, and repair (or resubscribe) otherwise. A delta is never sent
while an earlier change for the key is held for a slow subscriber. If one would replace a held
change the subscriber is disconnected with `SLOW_CLIENT` (cause `DeltaResync`) and resumes from
a saved state. The broker assigns `dseq` after filtering and conflation. A gap between sequenced frames signals a lost delivery.

## Snapshot and replay limits

Snapshots and bookmark replays are streamed in steps while live updates for the subscription
queue behind a catch-up barrier. The barrier is bounded by `VOLTS_SNAPSHOT_CATCHUP_BYTES`
(64 MiB in CI, 512 MiB on desktop). Beyond that limit or the topic memory
budget, the subscription fails with `ERROR code:"BUSY" retryable:true`. At most 8 bookmark
replays run at once per broker. A replay that cannot start within 5 s gets the same retryable
`BUSY`. If retention moves past a replay's position mid-stream it ends with `CURSOR_EXPIRED
retryable:true`.

A replay that reaches back past the in-memory window reads the journal 16 MiB at a time, apart
from the topic and from the connection's other requests. `UNSUBSCRIBE` ends it between reads.

## Durable write failures

A durable lane whose background WAL fsync fails (after one retry) is fenced. Further publishes
fail with `ERROR code:"CORRUPT_LOG" retryable:false` until the broker reopens the lane from
disk. Per-lane `walSync` (appended, written, submitted and synced offsets, oldest unsynced age,
inline and background syncs, failures, fence reason) appears under `durable` in
`/admin/v1/stats`. See `counters.wal` for totals. In the default deferred mode a publish can receive an `APPLIED` reply after the journal write while group fsync is pending. The [`achieved` field](RECEIPT_LEVELS.md) reports local progress for that offset at reply time, including on retry.

With **strict pipelined durable receipts** (`receipt:"durable"` or the session strict-receipt mode), the broker answers each pipelined publish only after its floor is met, up to the configured pipeline depth. Unsynced WAL batches are flushed with **demand-driven group sync**: the fsync scheduler prioritizes partitions that strict receipts are waiting on, in FIFO order per session.

The fsync starts as soon as a group-commit batch (64 KiB, or 4 MiB in the desktop
memory profile) fills, or at the next
flush interval. When three batches are waiting for the disk, publishers to that topic wait for
their `ACK` until it catches up. The topic itself stays available to subscribers and queries.

If the journal write that ends a run of publishes fails, the publishers get the error but
subscribers may already have been sent those changes. The topic is fenced, and once reopened
serves only what the journal holds, so subscribers should take a fresh snapshot after a
`CORRUPT_LOG`.

## Checkpoints

Every durable topic with journal entries that no checkpoint covers is checkpointed on the
schedule set by `--checkpoint-interval-secs` and `--checkpoint-every-commits`, on replicas as on
a primary, and also after the topic has gone quiet. At most two checkpoints are written at a
time. A failed one is retried after 5 s without holding up other topics. `durable` in
`/admin/v1/stats` has `checkpointOffset`, `uncheckpointedEntries`, `msSinceCheckpoint` and
`checkpointError` (why the last attempt failed, until one succeeds). `/metrics` counts
`checkpoints` and `checkpoint_failures`. At shutdown every topic is flushed and checkpointed
once, and all failures are reported together.

## Bookmarks

`SUBSCRIBE` `bookmark` replays the transaction log after a position, then streams live.

| Bookmark | Replays |
|---|---|
| `"EPOCH"`, `"NOW"`, `"<offset>"`, `{"0": "<offset>"}` | From the start / nothing / after the offset |
| `"MOST_RECENT"` with `bookmarkName` | After the bookmark stored under that name (`EPOCH` when none) |
| `"TS:<time>"`, `"<compact date and time>"`, `{"timestamp": "<time>"}`, `{"timestampNs": <ns>}` | Every message committed at or after the time |

Times are RFC 3339 (`2026-12-21T20:00:00.5Z`, `±HH:MM` offsets accepted) or compact ISO 8601
(`20261221T200000.5Z`), UTC when no zone is given. Inside the in-memory replay window the
lookup has 1 ms resolution and may include messages from less than 1 ms before the time.
Older times on a durable topic are resolved exactly from the WAL. A time before everything
retained replays from `EPOCH`. A future time replays nothing.

Send [`BOOKMARK_ACK`](wire-examples.md#bookmarks-and-replay) only after saving the corresponding rows and cut. The broker tracks a monotonic position per name and topic generation. A volatile broker holds it in memory. With `--data-dir`, the broker writes `bookmarks.json` with fsync and atomic rename before returning `ACK` with `level:"PERSISTED"` and the stored `bookmark`. See [replica confirmation](RECEIPT_LEVELS.md#replication) for sync-ack deployments.

## Admin HTTP (default `127.0.0.1:9100`)

When `VOLTS_ADMIN_TOKEN` is configured, include `Authorization: Bearer <token>` on `/admin/` and `/replication/` routes. Health and metrics remain open. Restrict access to this listener. The broker's `--tls-cert` and `--tls-key` protect the client WebSocket listener.

| Method | Path | Purpose |
|---|---|---|
| GET | `/healthz`, `/livez` | Liveness |
| GET | `/startupz` | Startup state |
| GET | `/admin/v1/monitor`, `/admin/v1/multi-agent/monitor`, `/admin/v1/copilot/snapshot` | Monitoring snapshots |
| GET | `/admin/v1/safety`, `/admin/v1/auth`, `/admin/v1/tls` | Safety, authentication and TLS status |
| POST | `/admin/v1/auth/principals`, `/admin/v1/auth/revoke`, `/admin/v1/auth/reload` | Manage principals and reload configuration |
| POST | `/admin/v1/tls/reload` | Reload TLS material |
| GET | `/admin/v1/demo/telemetry` | Demo telemetry with `--demo` |
| POST | `/admin/v1/demo/reset`, `/admin/v1/demo/reset_demo`, `/admin/v1/demo/chaos_drill` | Reset or exercise a demo broker |
| GET | `/readyz` | Readiness (respects shutdown) |
| GET | `/metrics`, `/stats` | JSON counter snapshot |
| GET | `/admin/v1/policy` | Policy revision / epoch |
| GET | `/admin/v1/audit` | Audit chain |
| GET | `/admin/v1/queues` | Queue / DLQ snapshot |
| GET | `/admin/v1/diagnostics` | Broker diagnostics bundle |
| GET | `/admin/v1/cluster` | Cluster leadership view |
| GET | `/admin/v1/topics` | Topic catalog |
| GET | `/admin/v1/replication` | Replication role, connection, per-topic applied offset / primary head / lag |
| POST | `/admin/v1/replication/promote` | Promote a replica to primary |
| POST | `/admin/v1/replication/fence` | Step down and refuse writes in favour of a leader (`{"epoch","leaderWs","leaderAdmin"}`, all optional) |
| GET | `/replication/v1/stream` | Replica log-shipping WebSocket (`REPL_*` messages) |
| GET | `/admin/v1/stats?topic=` | Counters, per-topic SOW / eviction / expiry / WAL / checkpoint state, per-subscription queue depth, drops, slow-client backlog, coalescing and conflation |
| GET | `/admin/v1/bookmarks` | Stored named bookmarks by topic |
| GET | `/admin/v1/sow?topic=` | SOW rows for topic |
| GET | `/admin/v1/views/status?topic=` | Passive view maintenance metadata (does not activate views) |
| GET | `/admin/v1/views?topic=` | Grouped views / joins metadata (activates views); optional `joinedLimit` (max 2,000) |
| POST | `/admin/v1/sql` | Read-only SQL (`{"sql":"..."}`) |
| POST | `/admin/v1/generation/bump` | Operator generation reset |
| POST | `/admin/v1/disk-pressure` | Test hook for disk fencing |

CORS allowlist follows `RuntimeProfileConfig` (dev allows local console origins, prod rejects `*`).

## TypeScript client

```typescript
import { VoltsSession } from "@volts/client";

const session = new VoltsSession({
  url: "ws://127.0.0.1:9000/v1/ws",
  hello: { rid: "app-1", client: "my-app" },
});
try {
  await session.open();
  const [end, accepted] = await Promise.all([
    session.waitFor(frame => frame.sid === "working" && frame.op === "SNAPSHOT_END"),
    session.subscribe("working", "orders", "/status = 'WORKING'"),
  ]);
  console.log(accepted.generation, end.cut);
} finally {
  session.close();
}
```

Register the delivery waiter before sending the request so an immediate snapshot cannot race it. `open()` validates `WELCOME` and `subscribe()` validates `ACCEPTED`. A low-level `send()` resolves with the first correlated reply, including `ERROR`. See the [TypeScript SDK](../clients/typescript/) for continuous handlers.

```bash
(cd clients/typescript && npm ci && npm run build && npm test)
```

## Rust client

The failover-aware JSON session (`volts_client::failover`) follows `NOT_LEADER` to the current
leader, refuses brokers behind the newest epoch it has seen, and re-subscribes from the last
delivered offset. Check for `Diverged` after a failover to a shorter history.

The [first order example](../examples/rust/first_order.rs) uses `Start::Now` for future updates. Use `Start::After(offset)` for [replay](../examples/rust/replay.rs), with zero for the oldest retained history.

```rust
use std::time::Duration;
use volts_client::failover::{Event, FailoverClient, FailoverConfig, Start};

let config = FailoverConfig::new(["ws://127.0.0.1:9000/v1/ws"]);
let mut client = FailoverClient::connect(config).await?;
let id = format!("order-{}", client.producer_id());
let filter = format!("/key = '{id}'");
client.subscribe("screen", "orders", Some(&filter), Start::Now).await?;
let ack = client.publish("orders", &id, serde_json::json!({"status": "WORKING"})).await?;
match client.next_event(Duration::from_secs(5)).await? {
    Some(Event::Upsert { key, offset, .. }) if key == id && offset == ack.offset => {
        println!("Applied {key} at {offset}");
    }
    other => return Err(format!("Unexpected delivery {other:?}").into()),
}
```

`publish` waits for each acknowledgement. `submit` pipelines writes. It returns the write's sequence
at once and waits only while `max_outstanding` writes (256) or `max_outstanding_bytes` (4 MiB)
are unanswered. Every submitted write ends as exactly one `WriteOutcome` with its offset or
refusal, whether the leader had already applied it, how often it was sent and its age. After a
disconnect, or when the oldest unanswered write has waited `request_timeout`, unanswered writes
are sent again in their original order under their original `producerSeq`. Uncollected outcomes
and more than `max_events` undelivered events refuse new writes with `Backlogged`. Drain both queues before submitting more writes.

See the [pipeline example](../examples/rust/pipeline.rs) for a bounded group of submissions. Match each `next_outcome` to the submitted sequence and drain pending results before shutting down.

The binary decoder also exposes the [golden frame](../fixtures/binary/golden-welcome.bin) checked by `V15`.

```rust
use volts_client::{decode_golden_payload, golden_welcome_frame};

let payload = decode_golden_payload()?;
let frame = golden_welcome_frame();
```

## Additional client libraries

See the [SDK table](../README.md#choose-a-client) for live Python, C, C++, Java and C# clients. The separate [binary fixture checks](../spec/v1/wire-conformance.md) run through `volts-xtask verify --id R6_SDK`.
