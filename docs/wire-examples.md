# Volts wire examples and framing

Canonical schemas: [`spec/v1/`](../spec/v1/). Historical subprotocol prefix `flux.*` is frozen per [ADR 0001](decisions/0001-project-naming-volts.md).

Use the [JavaScript walkthrough](../examples/javascript/first-order.mjs) to run a complete exchange or consult the [protocol reference](protocol.md) for the HTTP API and client details.

## Architecture snapshot

```mermaid
sequenceDiagram
  participant C as Client (flux.json.v1)
  participant B as volts-broker Engine
  participant O as volts-model oracle
  C->>B: HELLO
  B->>C: WELCOME (limits, epoch, policy)
  C->>B: SUBSCRIBE (mode, where, bookmark)
  B->>C: SNAPSHOT_BEGIN / ROWS / SNAPSHOT_END
  B->>C: UPSERT / REMOVE (live)
  C->>B: PUBLISH
  B->>C: ACK
  B-.->O: conformance gates compare behavior
```

| Layer | Crate | Role |
|---|---|---|
| Wire limits | `volts-protocol` | Frame sizes, subprotocol `flux.json.v1`, binary `flux.bin.v1` |
| Live engine | `volts-broker` | Sessions, SOW, delivery, admin HTTP |
| Truth model | `volts-model` | Sequential oracle for filters, bookmarks, eviction |
| Persistence | `volts-storage` | Durable journal, checkpoints, queues (optional `--data-dir`) |

## Transports and framing

| Transport | Subprotocol | Path / framing |
|---|---|---|
| JSON WebSocket | `flux.json.v1` | `ws://host:9000/v1/ws` — one UTF-8 JSON object per text frame |
| Binary codec | `flux.bin.v1` | 40-byte big-endian header + extensions + payload (see `volts-protocol::HEADER_LEN`) |

### JSON frame rules

- Every frame has `"op"` (command or response name from [`spec/v1/ops.json`](../spec/v1/ops.json)).
- Request correlation uses `"rid"`; subscription id uses `"sid"`.
- Delivery order within a subscription is tracked with `"dseq"` (stringified integer, no gaps after filtering/conflation).
- Limits in `WELCOME.limits` come from `volts-protocol::DEFAULT_LIMITS` (`maxFrameBytes`, payload caps, etc.).

### Binary header (summary)

The big-endian header contains total length, version, command, flags, topic and subscription handles, source offset, ingest time and correlation. A four-byte extension length follows. Payload starts at byte `44 + extension_length`. See the [Rust decoder](../crates/volts-protocol/src/binary.rs) and [golden frame](../fixtures/binary/golden-welcome.bin).

## Session lifecycle (JSON)

### 1. Handshake

Client opens WebSocket with subprotocol `flux.json.v1` and sends `HELLO`:

```json
{"op":"HELLO","rid":"1","versions":[1],"client":"my-app","capabilities":["snapshot","progress","resume"]}
```

Server responds with `WELCOME` (fixture: [`fixtures/wire/hello-accepted.jsonl`](../fixtures/wire/hello-accepted.jsonl)):

```json
{"op":"WELCOME","rid":"1","version":1,"sessionId":"sess-fixture","generation":"g1","limits":{"maxFrameBytes":1048576}}
```

Rejected handshake example: [`fixtures/wire/hello-rejected.jsonl`](../fixtures/wire/hello-rejected.jsonl).

Optional `HELLO.epoch` carries the highest leader epoch the client has seen; brokers behind that epoch answer `NOT_LEADER` (see leadership below).

### 2. Publish

```json
{"op":"PUBLISH","rid":"pub-1","topic":"orders","key":"K1","data":{"region":"EMEA","status":"WORKING","filled":0}}
```

Successful commit:

```json
{"op":"ACK","rid":"pub-1","level":"APPLIED","achieved":"APPLIED","offset":"42"}
```

Durable topics with `--replication-sync-ack` return `level":"APPLIED"` only after one replica has written the offset to its journal file (written, not fsynced; one replica, not a quorum).

### 3. Subscribe (SOW + live)

```json
{
  "op": "SUBSCRIBE",
  "rid": "sub-1",
  "sid": "s-orders-emea",
  "topic": "orders",
  "mode": "snapshot_live",
  "where": "/region = 'EMEA' AND /status = 'WORKING'"
}
```

Typical server stream:

1. `ACCEPTED` with subscription metadata.
2. `SNAPSHOT_BEGIN`, zero or more `ROWS` batches matching the filter at the cut, then `SNAPSHOT_END`.
3. Live `UPSERT` and `REMOVE` frames. A publisher can receive the corresponding `ACK` before or after delivery.

Hand-worked oracle trace for filter + resume semantics: [`fixtures/hand-worked/f0-accepted.jsonl`](../fixtures/hand-worked/f0-accepted.jsonl).

## SOW topic model

A **topic** is a partitioned stream of keyed documents. The broker maintains a **State of the World (SOW)** per topic:

| Concept | Meaning |
|---|---|
| Key | Stable row identity within the topic |
| Version | Commit offset for that key's current row (not contiguous across keys) |
| Snapshot cut | Point in the log where a `snapshot_live` subscription's initial image is taken |
| OOF (`FILTER_EXIT`) | Row removed from a live subscription because it no longer matches the filter |
| Expire / Evict | Row removed by TTL or key-cap policy (`volts-model`) |

Keyed mutations flow: `PUBLISH` → engine → SOW row update → fan-out to matching subscriptions. Conformance tests compare broker output to `volts-model` (not to external reference broker unless parity reference is attached).

### Subscription options

| Option | Behavior |
|---|---|
| `mode: "snapshot_live"` | SOW image at cut, then live updates |
| `delta: true` | `UPSERT` frames with `delta:true` and `prev:"<version>"` (apply only when `prev` matches held version) |

### Delta subscribe

Merge a delta `UPSERT` into the current row only when its version matches `prev`. Request a fresh snapshot if the base is missing or stale. If a delta would skip past a change still held for a slow consumer, the broker disconnects with `SLOW_CLIENT` (`DeltaResync`) so the client resumes from its cursor.

### Protected Trader Desktop topics

Topics `td.orders`, `td.executions`, `td.control`, and `td.control_ack` are **lossless**: lossy `slowClient` policies and conflation windows are rejected (`BAD_SCHEMA`). The broker upgrades defaults to `disconnect` with backlog ≥ 4096.

`td.quotes` uses **latest-by-key** coalescing when a reader falls behind (bounded by keys and memory budget), not an unbounded message backlog.

## Bookmarks and replay

`SUBSCRIBE` may include `bookmark` to replay then go live:

| Bookmark | Replays from |
|---|---|
| `"EPOCH"` | Beginning of retained history |
| `"NOW"` | No replay (live only) |
| `"<offset>"` or `{"0":"<offset>"}` | After that commit offset |
| `"MOST_RECENT"` + `bookmarkName` | Named bookmark offset |
| `"TS:…"` / RFC 3339 / reference broker time | Commits at or after wall time |

While replay catches up, live changes queue behind a **catch-up barrier** sized by `VOLTS_SNAPSHOT_CATCHUP_BYTES` (default 64 MiB CI, 512 MiB desktop). Exceeding the barrier or topic memory budget yields retryable `BUSY`. Mid-replay retention loss ends with `CURSOR_EXPIRED`.

Persist named bookmarks with `BOOKMARK_ACK`; stored in `bookmarks.json` under `--data-dir`. List via `GET /admin/v1/bookmarks`.

## Backpressure and slow consumers

Per-subscription `slowClient` policy when the session queue is full:

| Policy | Backlog full behavior |
|---|---|
| `drop_newest` (default, backlog 0) | Drop incoming frame; subscriber sees `dseq` gap |
| `drop_oldest` (default backlog 1024) | Drop oldest held message |
| `disconnect` | `ERROR` `SLOW_CLIENT` with `cursor`, then close (WebSocket 1008) |

Broker-wide defaults: `VOLTS_SLOW_CLIENT_POLICY`, `VOLTS_SLOW_CLIENT_BACKLOG`. Metrics: `slowClient` section of `GET /admin/v1/stats`.

Snapshot/replay limits: at most **8** concurrent bookmark replays per broker; wait > 5s → retryable `BUSY`.

## Leadership and replication (summary)

- Leader epoch in `replication_epoch.json`; fenced primaries refuse `HELLO` and active writes (`NOT_LEADER`).
- Replica stream: `/replication/v1/stream` with `REPL_*` ops (detail in [`protocol.md`](protocol.md)).
- Optional `VOLTS_REPLICATION_SYNC_ACK=1` holds durable `APPLIED` ACKs until one `--data-dir` replica has written the entry to its journal.

## Admin observability

Default admin bind `127.0.0.1:9100`. Liveness `GET /healthz`, readiness `GET /readyz` (includes demo fields when `--demo` is set). Topic SOW: `GET /admin/v1/sow?topic=`. Full table: [`protocol.md`](protocol.md#admin-http-default-1270019100).

## Further reading

- Starter conformance: [`spec/v1/wire-conformance.md`](../spec/v1/wire-conformance.md)
- Error codes: [`spec/v1/errors.json`](../spec/v1/errors.json)
- Message schema: [`spec/v1/message.schema.json`](../spec/v1/message.schema.json)
- AI / desk SOW catalogs: [`AI_SOW_TOPICS.md`](AI_SOW_TOPICS.md)
