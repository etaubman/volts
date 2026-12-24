# Wire protocol & client reference

See [wire examples](wire-examples.md) for complete messages and [live SDK examples](../examples/README.md) for programs you can run.

Frozen v1 schemas live under [`spec/v1/`](../spec/v1/). Subprotocol strings intentionally retain the historical `flux.*` prefix per [ADR 0001](decisions/0001-project-naming-volts.md) and requirements §6.

## Transports

| Transport | Subprotocol / framing | Default path |
|---|---|---|
| JSON WebSocket | `flux.json.v1` | `/v1/ws` on broker WS listener (default `127.0.0.1:9000`) |
| Binary codec | `flux.bin.v1` | 40-byte big-endian header, extension block and payload. The live examples use JSON. |

Starter conformance notes: [`spec/v1/wire-conformance.md`](../spec/v1/wire-conformance.md).

## JSON session lifecycle

1. Client opens WebSocket with subprotocol `flux.json.v1`.
2. Client sends `HELLO` with `versions`, `client`, optional `capabilities`, optional `epoch`
   (highest leader epoch the client has seen).
3. Server responds with `WELCOME` (limits, generation, policy epoch, leader `epoch`, `role`,
   `leaderWs`).
4. Client may `SUBSCRIBE` with `mode` (`snapshot_live`, etc.), `where` (a filter), `bookmark` / `RESUME` cursors.
   A snapshot or replay is sent in steps. Heartbeats, replies, and live frames of the
   connection's other subscriptions may arrive between its frames, so match replies by `rid`
   and frames by `sid`. A subscription's own live changes always follow its end marker.
   `UNSUBSCRIBE` or a revocation ends it early, without an end marker.
5. Snapshot batches arrive as `ROWS`. After `SNAPSHOT_END`, process `UPSERT` and `REMOVE` for that `sid`. A filtered row that stops matching produces `REMOVE` with reason `FILTER_EXIT`.

Message JSON schema: [`spec/v1/message.schema.json`](../spec/v1/message.schema.json).  
Error codes: [`spec/v1/errors.json`](../spec/v1/errors.json).

## Leadership, fencing and sync-ack

Each broker persists its leader-epoch history in `replication_epoch.json` under `--data-dir`.
Promoting a replica opens a new epoch and fences the old primary over its replication
stream.

- Writes to a replica, or to a fenced former primary, get
  `ERROR code:"NOT_LEADER" retryable:true leaderWs:<client URL> epoch:<n>`. A fenced broker
  also refuses `HELLO` with that error, and it sends the error (with `rid:"0"`) to every
  open session before closing it.
- A broker whose epoch is below the `HELLO` `epoch` refuses the session with `NOT_LEADER`
  (`leaderWs: null`), so a client never falls back to a stale primary.
- With `--replication-sync-ack` (`VOLTS_REPLICATION_SYNC_ACK=1`, timeout
  `--replication-sync-timeout-ms` / `VOLTS_REPLICATION_SYNC_TIMEOUT_MS`, default 1000), an
  `ACK level:"APPLIED"` on a durable topic means one replica has applied that offset and
  written it to its journal file (`syncAck.level: "written"`). It does not mean either side
  has fsynced it, and it is not a quorum. Only replicas running with `--data-dir` can
  confirm: the primary refuses any other with `REPL_ERROR code:"REPLICA_NOT_DURABLE"`, which
  includes replicas too old to say, so upgrade replicas before the primary. Otherwise the
  publisher gets `ERROR code:"REPLICATION_TIMEOUT" retryable:true offset:<n>`. The write is committed on the primary but unconfirmed, so a blind retry
  writes it again.

Replication stream messages: `REPL_HELLO` (epoch, history, fence), `REPL_TOPICS`,
`REPL_HEAD`, `REPL_ENTRIES` / `REPL_SNAPSHOT` (with the sender's epoch), `REPL_BOOKMARKS {epoch,
version, topics}` (the whole set), `REPL_BOOKMARK_CHANGES {epoch, since, version, topics}` (what
changed after version `since`), `REPL_ERROR`, and
from the replica `REPL_FROM {topic, after, snapshot, durable}`, `REPL_ACK {topic, offset,
written, synced, level}` (applied, in the journal file, on stable storage; `level` is the
receipt reached at `offset`, and stands in for `written` and `synced` from a replica that
sends neither; only what is written confirms a sync-ack), `REPL_QUORUM_FENCE` (this replica
could not write its journal and must stop counting toward confirmations),
`REPL_BOOKMARKS_ACK {version, changes}` (`changes: true` asks for `REPL_BOOKMARK_CHANGES` from
then on; older replicas leave it out and keep getting the whole set) and
`REPL_FENCE {epoch, leaderWs, leaderAdmin, leaderNode}` (answered by `REPL_FENCED`).

`GET /admin/v1/replication` lists each connected replica's `applied`, `written` and `synced`
offsets per topic under `replicas`, with what this broker has `sent`, the `unsentEntries` it
still holds for that replica and, with sync-ack, the `unconfirmedEntries` sent but not reported
applied. The gauge `replicationLagEntriesMax` in `/metrics` is the largest `unsentEntries` on a
primary and the replica's own lag on a replica. Each `REPL_ENTRIES` carries up to 2,048
entries and at most 8 MiB, unless a single entry is larger. Topics take turns, and each replica is sent to independently.

## Slow consumers

`SUBSCRIBE` accepts `slowClient`: a policy name or `{"policy": <name>, "backlog": <messages>}`.
Messages that do not fit the session queue wait in a per-subscription backlog (oldest first,
delivered ahead of newer messages); the policy applies once the backlog is full.

| Policy | When the backlog is full |
|---|---|
| `drop_newest` (default, backlog 0) | Discard the incoming message; the subscriber sees a `dseq` gap |
| `drop_oldest` (default backlog 1024) | Discard the oldest backlogged message, so the newest messages survive |
| `disconnect` | Send `ERROR code:"SLOW_CLIENT" sid:<sid> retryable:true cursor:{"0":"<offset>"}` and close the session (close code 1008) |

The broker default is `VOLTS_SLOW_CLIENT_POLICY` / `VOLTS_SLOW_CLIENT_BACKLOG`. Per-subscription
policy, backlog depth and peak, held bytes peak, catch-up depth, the offset delivered through
and any disconnect cause appear under `slowClient` in `/admin/v1/stats`; broker-wide totals
under `counters.slow_clients`. `counters.egress` shows how frames reach the sockets: `writes`,
`short_writes` (the socket took only part), `copied_bytes` (gathered in a session's buffer
first) and `referenced_bytes` (large bodies written straight from the copy sessions share).

The `SLOW_CLIENT` cursor is the last offset the subscriber was sent before the close:
resubscribing with it as the bookmark replays exactly what was not delivered.

Protected topics (`td.orders`, `td.executions`, `td.control`, `td.control_ack`) never lose a
message: an explicit lossy `slowClient` or a conflation window on them is refused with
`BAD_SCHEMA`, and the broker default is applied to them as `disconnect` with a backlog of at
least 4096. Protected topics are delivered ahead of other topics on a shared session.

`td.quotes` keeps the latest quote per key for a subscriber that falls behind (bounded by
keys and the topic memory budget) instead of a message backlog, so a stalled reader converges
on the current book.

## Deltas

A delta `UPSERT` carries `delta:true` and `prev:"<version>"`, the version it applies to.
Versions are commit offsets, so a key's versions are not consecutive; apply a delta only when
`prev` equals the version held, and repair (or resubscribe) otherwise. A delta is never sent
while an earlier change for the key is held for a slow subscriber; if one would replace a held
change the subscriber is disconnected with `SLOW_CLIENT` (cause `DeltaResync`) and resumes from
its cursor. `dseq` numbers every frame delivered to a subscription with no holes, after
filtering and conflation, so a jump in `dseq` is always a lost frame.

## Snapshot and replay limits

Snapshots and bookmark replays are streamed in steps while live updates for the subscription
queue behind a catch-up barrier. The barrier is bounded by `VOLTS_SNAPSHOT_CATCHUP_BYTES`
(memory profile default: 64 MiB CI, 512 MiB desktop); past it, or past the topic memory
budget, the subscription fails with `ERROR code:"BUSY" retryable:true`. At most 8 bookmark
replays run at once per broker; a replay that cannot start within 5 s gets the same retryable
`BUSY`. If retention moves past a replay's position mid-stream it ends with `CURSOR_EXPIRED
retryable:true`.

A replay that reaches back past the in-memory window reads the journal 16 MiB at a time, apart
from the topic and from the connection's other requests. `UNSUBSCRIBE` ends it between reads.

## Durable write failures

A durable lane whose background WAL fsync fails (after one retry) is fenced: publishes to it
fail with `ERROR code:"CORRUPT_LOG" retryable:false` until the broker reopens the lane from
disk. Per-lane `walSync` (appended, written, submitted and synced offsets, oldest unsynced age,
inline and background syncs, failures, fence reason) appears under `durable` in
`/admin/v1/stats`; totals under `counters.wal`. `ACK level:"APPLIED"` on a durable topic is
sent after the journal write, before its group fsync. `achieved` in the `ACK` says how far the
write had got by then on this broker (see [RECEIPT_LEVELS.md](RECEIPT_LEVELS.md)); a retry is
answered with how far the original has got.

The fsync starts as soon as a group-commit batch (64 KiB, or 4 MiB in the desktop
memory profile) fills, or at the next
flush interval. When three batches are waiting for the disk, publishers to that topic wait for
their `ACK` until it catches up; the topic itself stays available to subscribers and queries.

If the journal write that ends a run of publishes fails, the publishers get the error but
subscribers may already have been sent those changes. The topic is fenced, and once reopened
serves only what the journal holds, so subscribers should take a fresh snapshot after a
`CORRUPT_LOG` rather than resume from their bookmark.

## Checkpoints

Every durable topic with journal entries that no checkpoint covers is checkpointed on the
schedule set by `--checkpoint-interval-secs` and `--checkpoint-every-commits`, on replicas as on
a primary, and also after the topic has gone quiet. At most two checkpoints are written at a
time. A failed one is retried after 5 s without holding up other topics. `durable` in
`/admin/v1/stats` has `checkpointOffset`, `uncheckpointedEntries`, `msSinceCheckpoint` and
`checkpointError` (why the last attempt failed, until one succeeds); `/metrics` counts
`checkpoints` and `checkpoint_failures`. At shutdown every topic is flushed and checkpointed
once, and all failures are reported together.

## Bookmarks

`SUBSCRIBE` `bookmark` replays the transaction log after a position, then streams live:

| Bookmark | Replays |
|---|---|
| `"EPOCH"`, `"NOW"`, `"<offset>"`, `{"0": "<offset>"}` | From the start / nothing / after the offset |
| `"MOST_RECENT"` with `bookmarkName` | After the bookmark stored under that name (`EPOCH` when none) |
| `"TS:<time>"`, `"<reference broker time>"`, `{"timestamp": "<time>"}`, `{"timestampNs": <ns>}` | Every message committed at or after the time |

Times are RFC 3339 (`2026-12-21T20:00:00.5Z`, `±HH:MM` offsets accepted) or reference-broker-style
(`20261221T200000.5Z`), UTC when no zone is given. Inside the in-memory replay window the
lookup has 1 ms resolution and may include messages from less than 1 ms before the time;
older times on a durable topic are resolved exactly from the WAL. A time before everything
retained replays from `EPOCH`; a future time replays nothing.

`BOOKMARK_ACK {"rid", "topic", "name", "bookmark": "<offset>"}` records that the subscriber
processed everything through the offset. Stored bookmarks never move backwards, are kept per
topic generation, and are written to `bookmarks.json` under `--data-dir` (fsync + atomic
rename) before the reply `ACK level:"PERSISTED" bookmark:<stored offset>`, so they survive
client and broker restarts. `GET /admin/v1/bookmarks` lists them.

## Admin HTTP (default `127.0.0.1:9100`)

| Method | Path | Purpose |
|---|---|---|
| GET | `/healthz` | Liveness |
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
| POST | `/admin/v1/replication/fence` | Step down: refuse writes in favour of a leader (`{"epoch","leaderWs","leaderAdmin"}`, all optional) |
| GET | `/replication/v1/stream` | Replica log-shipping WebSocket (`REPL_*` messages) |
| GET | `/admin/v1/stats?topic=` | Monitoring: counters, per-topic SOW / eviction / expiry / WAL / checkpoint state, per-subscription queue depth, drops, slow-client backlog, coalescing and conflation |
| GET | `/admin/v1/bookmarks` | Stored named bookmarks by topic |
| GET | `/admin/v1/sow?topic=` | SOW rows for topic |
| GET | `/admin/v1/views?topic=` | Grouped views / joins metadata |
| POST | `/admin/v1/sql` | Read-only SQL (`{"sql":"..."}`) |
| POST | `/admin/v1/generation/bump` | Operator generation reset |
| POST | `/admin/v1/disk-pressure` | Test hook for disk fencing |

CORS allowlist follows `RuntimeProfileConfig` (dev allows local console origins; prod rejects `*`).

## TypeScript client

```typescript
import { VoltsSession } from "@volts/client";

const session = new VoltsSession({
  url: "ws://127.0.0.1:9000/v1/ws",
  hello: { rid: "app-1", client: "my-app" },
});
const welcome = await session.open();
await session.send({
  op: "SUBSCRIBE",
  rid: "sub-1",
  sid: "orders-emea",
  topic: "orders",
  mode: "snapshot_live",
  where: "/region = 'EMEA'",
});
```

Build and test:

```bash
(cd clients/typescript && npm ci && npm run build && npm test)
```

## Rust client

```rust
use volts_client::{decode_golden_payload, golden_welcome_frame};

let payload = decode_golden_payload()?;
let _frame = golden_welcome_frame();
```

Golden fixture: `fixtures/binary/golden-welcome.bin` (gate `V15`).

Failover-aware JSON session (`volts_client::failover`): follows `NOT_LEADER` to the current
leader, refuses brokers behind the newest epoch it has seen, and re-subscribes from the last
delivered offset. Check for `Diverged` after a failover to a shorter history.

```rust
use volts_client::failover::{Event, FailoverClient, FailoverConfig, Start};

let mut client = FailoverClient::connect(FailoverConfig::new([primary_ws, replica_ws])).await?;
client.subscribe("orders-all", "orders", None, Start::After(0)).await?;
let ack = client.publish("orders", "K1", serde_json::json!({"px": 1})).await?;
while let Some(event) = client.next_event(std::time::Duration::from_secs(1)).await? {
    if let Event::Upsert { key, offset, .. } = event { /* ... */ }
}
```

`publish` waits for each acknowledgement. `submit` pipelines: it returns the write's sequence
at once and waits only while `max_outstanding` writes (256) or `max_outstanding_bytes` (4 MiB)
are unanswered. Every submitted write ends as exactly one `WriteOutcome` with its offset or
refusal, whether the leader had already applied it, how often it was sent and its age. After a
disconnect, or when the oldest unanswered write has waited `request_timeout`, unanswered writes
are sent again in their original order under their original `producerSeq`. Uncollected outcomes
and more than `max_events` undelivered events refuse new writes with `Backlogged`; nothing is
dropped.

```rust
for order in orders {
    client.submit("orders", &order.id, order.json()).await?;
    while let Some(done) = client.next_outcome(std::time::Duration::ZERO).await? {
        let offset = done.result?;
    }
}
```

## Additional client libraries

See the [SDK table](../README.md#choose-a-client) for live Python, C, C++, Java and C# clients. The separate [binary fixture checks](../spec/v1/wire-conformance.md) run through `volts-xtask verify --id R6_SDK`.
