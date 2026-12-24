# Volts wire examples and framing

Follow one order from its first publish through a partial fill and a filter exit. Then rebuild the same screen from a saved offset. The examples use a fresh, local broker. On a shared topic, expect different offsets and use a unique key.

Run the [JavaScript walkthrough](../examples/javascript/first-order.mjs) from the repository root to see a snapshot and a live update on an isolated broker.

```sh
./examples/run javascript
```

See the [protocol reference](protocol.md) for command options and admin HTTP. The [v1 contracts](../spec/v1/) keep the `flux.*` subprotocol names for [wire compatibility](decisions/0001-project-naming-volts.md).

## Architecture snapshot

```mermaid
sequenceDiagram
  participant C as Client (flux.json.v1)
  participant B as Volts broker
  C->>B: HELLO
  B->>C: WELCOME
  C->>B: PUBLISH working order
  B->>C: ACK
  C->>B: SUBSCRIBE working orders
  B->>C: ACCEPTED
  B->>C: SNAPSHOT_BEGIN, ROWS, SNAPSHOT_END
  C->>B: PUBLISH partial fill
  B->>C: UPSERT and ACK
  C->>B: PUBLISH final fill
  B->>C: REMOVE (FILTER_EXIT) and ACK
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
- Match command replies by `rid`. Track subscription deliveries by `sid` and the subscription `epoch` in `ACCEPTED`.
- Check `dseq` on sequenced frames within that subscription. Filtering and conflation can skip topic offsets while preserving consecutive delivery numbers. Keep large integers as decimal strings or use a lossless integer type.
- Limits in `WELCOME.limits` come from `volts-protocol::DEFAULT_LIMITS` (`maxFrameBytes`, payload caps, etc.).

### Binary header (summary)

The big-endian header contains total length, version, command, flags, topic and subscription handles, source offset, ingest time and correlation. A four-byte extension length follows. Payload starts at byte `44 + extension_length`. See the [Rust decoder](../crates/volts-protocol/src/binary.rs) and [golden frame](../fixtures/binary/golden-welcome.bin).

## Session lifecycle (JSON)

### 1. Handshake

Open `ws://127.0.0.1:9000/v1/ws` with subprotocol `flux.json.v1`. Send each command as a separate text message. The broker generates session and topic identifiers. Replies below show the fields to watch.

```json
{"op":"HELLO","rid":"hello","versions":[1],"client":"volts-guide"}
```

Wait for `WELCOME` before sending commands. Read its negotiated limits. On reconnect, include the highest leader `epoch` seen in `HELLO` so an older broker can reject the connection with `NOT_LEADER`.

```json
{"op":"WELCOME","rid":"hello","version":1,"sessionId":"guide-1","generation":"g1","role":"primary","heartbeatSecs":2}
```

Compare the [accepted](../fixtures/wire/hello-accepted.jsonl) and [rejected](../fixtures/wire/hello-rejected.jsonl) handshake fixtures.

### 2. Publish

Send a working order. Reuse its key for later fills.

```json
{"op":"PUBLISH","rid":"seed","topic":"orders","key":"P-1048","data":{"symbol":"VOD.L","region":"EMEA","status":"WORKING","qty":120000,"filled":"0"}}
```

The broker applied the mutation at offset 1. Check [`achieved`](RECEIPT_LEVELS.md) for local persistence.

```json
{"op":"ACK","rid":"seed","level":"APPLIED","offset":"1","achieved":"APPLIED"}
```

### 3. Subscribe (SOW + live)

Ask for this key while the order is working. The extra key predicate isolates this example from other working orders.

```json
{"op":"SUBSCRIBE","rid":"watch","sid":"screen-1","topic":"orders","mode":"snapshot_live","where":"/key = 'P-1048' AND /status = 'WORKING'","delta":false}
```

Build a temporary map keyed by `rows[].key`. Accumulate every `ROWS` batch between the markers. At `SNAPSHOT_END`, install the map and save the cut together. A valid empty snapshot can have no `ROWS` frames.

```jsonl
{"op":"ACCEPTED","rid":"watch","sid":"screen-1","epoch":1,"topicId":"orders-fixture","generation":"g1","partitions":[0]}
{"op":"SNAPSHOT_BEGIN","sid":"screen-1","epoch":1,"dseq":"1","cut":{"0":"1"}}
{"op":"ROWS","sid":"screen-1","epoch":1,"dseq":"2","rows":[{"key":"P-1048","version":"1","data":{"orderId":"P-1048","symbol":"VOD.L","region":"EMEA","status":"WORKING","qty":120000,"filled":"0"}}]}
{"op":"SNAPSHOT_END","sid":"screen-1","epoch":1,"dseq":"3","cut":{"0":"1"},"count":"1"}
```

### 4. Apply a partial fill

Publish the full replacement row.

```json
{"op":"PUBLISH","rid":"partial","topic":"orders","key":"P-1048","data":{"symbol":"VOD.L","region":"EMEA","status":"WORKING","qty":120000,"filled":"54000"}}
```

The command reply and live delivery may arrive in either order. Match `rid` to the write and `sid` to the screen. Update the screen from the delivery once, even when this session published the change.

```jsonl
{"op":"ACK","rid":"partial","level":"APPLIED","offset":"2","achieved":"APPLIED"}
{"op":"UPSERT","sid":"screen-1","epoch":1,"dseq":"4","p":0,"offset":"2","key":"P-1048","version":"2","data":{"orderId":"P-1048","symbol":"VOD.L","region":"EMEA","status":"WORKING","qty":120000,"filled":"54000"}}
```

### 5. Remove a completed order from the screen

Change the status to `FILLED`.

```json
{"op":"PUBLISH","rid":"finish","topic":"orders","key":"P-1048","data":{"symbol":"VOD.L","region":"EMEA","status":"FILLED","qty":120000,"filled":"120000"}}
```

The row still exists on `orders`. Remove it from this screen because it has left the filter.

```jsonl
{"op":"ACK","rid":"finish","level":"APPLIED","offset":"3","achieved":"APPLIED"}
{"op":"REMOVE","sid":"screen-1","epoch":1,"dseq":"5","p":0,"offset":"3","key":"P-1048","reason":"FILTER_EXIT"}
```

To stop the subscription, echo the numeric epoch from `ACCEPTED`. Look for `END` on the subscription and `ACK` for the request.

```json
{"op":"UNSUBSCRIBE","rid":"stop","sid":"screen-1","epoch":1}
```

The [worked oracle trace](../fixtures/hand-worked/f0-accepted.jsonl) covers filtering and resume behavior.

## SOW topic model

A **topic** is a partitioned stream of keyed documents. The broker maintains a **State of the World (SOW)** per topic.

| Concept | Meaning |
|---|---|
| Key | Stable row identity within the topic |
| Version | Commit offset for that key's current row (versions for a key can skip offsets) |
| Snapshot cut | Point in the log where a `snapshot_live` subscription's initial image is taken |
| OOF (`FILTER_EXIT`) | Row removed from a live subscription because it no longer matches the filter |
| Expire / Evict | Row removed by TTL or key-cap policy (`volts-model`) |

Each `PUBLISH` updates the keyed row and drives delivery to matching subscriptions. Conformance tests compare broker output with `volts-model`.

### Subscription options

| Option | Behavior |
|---|---|
| `mode: "snapshot_live"` | SOW image at cut, then live updates |
| `delta: true` | `UPSERT` frames with `delta:true` and `prev:"<version>"` (apply only when `prev` matches held version) |

### Delta subscribe

Merge a delta `UPSERT` into the current row only when its version matches `prev`. Request a fresh snapshot if the base is missing or stale. If a delta would skip past a change still held for a slow consumer, the broker disconnects with `SLOW_CLIENT` (`DeltaResync`) so the client can rebuild from its last processed state.

### Protected Trader Desktop topics

Topics `td.orders`, `td.executions`, `td.control`, and `td.control_ack` use `disconnect` with a backlog of at least 4,096. The broker rejects lossy overrides and conflation windows with `BAD_SCHEMA`. Save a recovery point so the client can replay after a disconnect.

`td.quotes` keeps the latest quote per key when a reader falls behind, bounded by key count and memory budget.

## Bookmarks and replay

Suppose the last state saved to disk was the snapshot at offset 1. Reopen the session, complete the handshake, then subscribe with that cut and the original filter.

```json
{"op":"SUBSCRIBE","rid":"restore","topic":"orders","sid":"screen-2","where":"/key = 'P-1048' AND /status = 'WORKING'","bookmark":{"0":"1"},"slowClient":"disconnect"}
```

On the same history, expect this sequence on `screen-2`. The example assumes the two fills above were the only later commits.

| Frame | Check | Action |
|---|---|---|
| `ACCEPTED` | Topic generation matches the saved one | Start a new subscription epoch |
| `REPLAY_BEGIN` | `from["0"]` is `"1"` | Load the saved working order |
| `UPSERT` | Offset 2 | Set the filled quantity to 54,000 |
| `REMOVE` | Offset 3, `FILTER_EXIT` | Remove the order from this screen |
| `REPLAY_END` | `through["0"]` is `"3"` | Save the empty screen and its new cut, then continue live |

A bookmark stores a position. Your application owns the matching rows, filter and topic generation. If these are missing or the broker reports a shorter or different history, discard the partial result and request a fresh snapshot.

After saving the state, optionally record the position on the broker. Give independent consumers distinct bookmark names.

```json
{"op":"BOOKMARK_ACK","rid":"save","topic":"orders","name":"working-screen","bookmark":"3"}
```

Wait for `ACK` with `level:"PERSISTED"` and check the returned bookmark. A broker with `--data-dir` keeps these positions in `bookmarks.json`. Inspect them with `GET /admin/v1/bookmarks`.

| Bookmark | Replays from |
|---|---|
| `"EPOCH"` | Beginning of retained history |
| `"NOW"` | No replay (live only) |
| `"<offset>"` or `{"0":"<offset>"}` | After that commit offset |
| `"MOST_RECENT"` + `bookmarkName` | Named bookmark offset |
| `"TS:…"` / RFC 3339 / compact ISO 8601 | Commits at or after wall time |

While replay catches up, live changes queue behind a **catch-up barrier** sized by `VOLTS_SNAPSHOT_CATCHUP_BYTES` (default 64 MiB CI, 512 MiB desktop). Exceeding the barrier or topic memory budget yields retryable `BUSY`. Mid-replay retention loss ends with `CURSOR_EXPIRED`.

## Backpressure and slow consumers

Choose `slowClient` according to how the application recovers when the session queue fills.

| Policy | Backlog full behavior |
|---|---|
| `drop_newest` (default, backlog 0) | Drop incoming frame, causing a `dseq` gap |
| `drop_oldest` (default backlog 1024) | Drop oldest held message |
| `disconnect` | `ERROR` `SLOW_CLIENT` with `cursor`, then close (WebSocket 1008) |

Set broker defaults with `VOLTS_SLOW_CLIENT_POLICY` and `VOLTS_SLOW_CLIENT_BACKLOG`. Look at `slowClient` in `GET /admin/v1/stats` for the effective policy and queue depth.

| Symptom | Recovery |
|---|---|
| `dseq` jumps, or a delta's `prev` differs from the stored version | Stop applying changes and rebuild from a known good state. |
| `SLOW_CLIENT` | Reconnect from the last **processed** offset. The server cursor describes what it sent. |
| `BUSY` | Retry with backoff. Up to eight bookmark replays run concurrently, with a five-second wait to start. |
| `CURSOR_EXPIRED` | Start a fresh snapshot. The required history has expired. |

## Leadership and replication (summary)

Durable nodes keep their leader epoch in `replication_epoch.json`. Fenced primaries refuse `HELLO` and writes with `NOT_LEADER`. The [replication stream](protocol.md#leadership-fencing-and-sync-ack) uses `REPL_*` messages over `/replication/v1/stream`. With `VOLTS_REPLICATION_SYNC_ACK=1`, a durable publish waits for one eligible replica to write the entry to its journal.

## Admin observability

Inspect the completed row on a local broker. The SOW still includes `P-1048` with status `FILLED` after the filtered screen becomes empty.

```sh
curl -fsS http://127.0.0.1:9100/healthz
curl -fsS http://127.0.0.1:9100/readyz
curl -fsS 'http://127.0.0.1:9100/admin/v1/sow?topic=orders'
```

See the [admin routes and authentication](protocol.md#admin-http-default-1270019100). Readiness includes extra fields when `--demo` is enabled.

## Further reading

- Starter conformance · [`spec/v1/wire-conformance.md`](../spec/v1/wire-conformance.md)
- Error codes · [`spec/v1/errors.json`](../spec/v1/errors.json)
- Message schema · [`spec/v1/message.schema.json`](../spec/v1/message.schema.json)
- AI / desk SOW catalogs · [`AI_SOW_TOPICS.md`](AI_SOW_TOPICS.md)
