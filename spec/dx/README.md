# Negotiated JSON commands

The [request catalog](extension.schema.json), [offers](capabilities.json) and [example frames](../../fixtures/dx/) carry the supplied implementation kit into this checkout. The catalog contains later proposals as well as active commands. Use the session's negotiated registry for availability. The [broker dispatch table](../../crates/volts-broker/src/server/dx/mod.rs) and [live tests](../../crates/volts-broker/tests/dx_integration.rs) define the current response shapes. The catalog takes precedence over the early wire sketch where operation or capability names differ.

The transport stays on the existing JSON subprotocol. Send the root and each desired capability in HELLO. An offered name in the legacy echo proves nothing about server support. Admit a call only on a matching numeric version under WELCOME.extensions. Do this again on every new connection. A client requesting strict writes must also offer strict_receipt and check its floor. A client can use a legacy session by omitting the root.

| Negotiated version 1 | Commands on an authorized application socket |
|---|---|
| dx_read_v1 | GET, GET_MANY, COUNT, DESCRIBE_TOPIC |
| dx_query_v1 | QUERY, QUERY_NEXT, QUERY_CANCEL, EXPLAIN_QUERY |
| dx_index_v1 | EXPLAIN_QUERY for configured fields, requires dx_query_v1 |
| dx_history_v1 | QUERY_AS_OF by generation and offset or advertised timestampNs, requires dx_query_v1 |
| dx_live_query_v1 | SUBSCRIBE_QUERY, MODIFY_QUERY |
| dx_query_reset_v1 | Atomic replacement snapshot after a large query edit or a requested recovery |
| dx_rank_updates_v1 | Optional moves on QUERY_DIFF_END |
| dx_viewport_v1 | MODIFY_VIEWPORT for a registered live plan |
| dx_aggregate_v1 | SUBSCRIBE_AGGREGATE |
| dx_changefeed_v1 | SUBSCRIBE_CHANGES |
| dx_join_v1 | SUBSCRIBE_JOIN |
| dx_window_v1 | SUBSCRIBE_WINDOW |
| dx_rpc_v1 | REQUEST, SUBSCRIBE_REQUESTS, RESPOND, CANCEL_REQUEST |
| dx_queue_v1 | ENQUEUE, CLAIM, COMPLETE, RELEASE and EXTEND_LEASE against a declared standalone journal |
| dx_txn_v1 | TRANSACT on an explicitly enabled local journal, changefeed commit boundaries |
| dx_conditional_insert_v1 | PUBLISH with ifAbsent true |

A client generates a new rid per pending command. A read returns exactly one matching reply or an ERROR with code and retryable. A stream uses a unique sid, a numeric epoch, queryRevision, and a positive decimal dseq on every sequenced delivery. The position is {topic, generation, partition: "0", offset}. Use decimal strings for offsets, versions, producer sequences, exact counts and exact monetary inputs.

## Reads and pages

GET_RESULT contains key, found and row only when found. The row has key, version and data. GET_MANY_RESULT.items retains order, duplicate keys and missing results. Every response contains a cut. COUNT_RESULT includes exact true. TOPIC_DESCRIPTION returns actions, mode, limits and schema metadata. An unregistered schema has null identifiers. A read needs subscribe access to the topic. The topic must already be open. The engine rejects reads from replicas and generation changes invalidate minimum positions and cursors.

QUERY_PAGE contains queryId, cut, rows, done and a cursor only while another page exists. QUERY_NEXT consumes its cursor. A cursor is a single-use random handle to materialized rows in one authorized session. The retained cut survives later writes. Expiration, disconnect or policy change requires a fresh query. QUERY_CANCEL acknowledges the cancellation separately. The first request ID also identifies the query. EXPLAIN_QUERY returns QUERY_EXPLAIN with planHash, strategy, sourceWatermark, budget, reason and warnings. The strategy is primary, scan or index. Exact string equality on /orderId uses the engine key. The engine writes that field from the owner key on every materialized document. An equality inside an AND can narrow candidates. OR and NOT retain their original semantics. The broker rechecks the complete predicate after the lookup. The broker falls back to the bounded primary scan when it cannot prove complete membership at the current cut. The internal plan hash covers the supplied plan, parameters, topic and policy revision.

The top-level expression carries v=1. Nested operators omit v. Supported fields are top-level JSON pointers. Use scalar tags and bind named parameters. Decimal and integer comparisons use exact digits. Ordinary comparisons with null, missing and incompatible values yield unknown. Only true selects a row. Sort uses native document values with the primary key as final ascending tie-breaker. Store exact values as canonical strings where the host cannot represent the original number. String sorting is lexicographic. A scan takes immutable image references in batches of up to 128. A changed source offset between batches returns BUSY. Page encoders release the engine lock before encoding.

QUERY_AS_OF accepts the same plan, parameters and page size as QUERY. Pass asOf with generation and offset from the desired topic. QUERY_PAGE returns resolvedOffset equal to cut.offset and retentionFloor "0" on every historical page. The broker budgets 100,000 entries and 32 MiB. If volatile images are insufficient, a journaled topic can load a checkpoint at or below the cut and verify a contiguous journal suffix. The floor of zero names the initial empty state. Availability of intermediate positions depends on retained images. NOT_COMMIT_BOUNDARY rejects a cut inside a transaction. HISTORY_UNAVAILABLE means a required image is absent or exact timestamp resolution is unavailable. FUTURE_OFFSET rejects a position above the current head. The broker materializes the result before exposing a cursor, so retention can advance safely between pages.

The optional --exact-history setting adds timestampNs to dx_history_v1.positions. Set asOf to {generation, timestampNs} using a signed decimal string. The selected offset is the largest offset committed at or before that server timestamp, including all ties at the boundary. The default sampled bookmark index does not qualify. The exact index is local to the running topic generation. It fails closed on a missing prefix or a backward clock. When more than 100,000 entries have committed, it can still resolve a timestamp proven to precede the last indexed commit. Offset pages enforce the same replay, byte, permission and generation limits in either mode.

## Operator query indexes

The optional [catalog](../../crates/volts-broker/src/server/dx/index.rs) accepts one top-level pointer per definition. Names must be unique per topic. The configuration allows 32 definitions, 1,024 to 536,870,912 charged bytes and up to 1,000,000 keys per index, and an overall 1 GiB limit. Budgeted bytes count 1,536 per primary key plus twice the lengths of the primary key and indexed scalar. This is a quota estimate. Actual process memory depends on tree occupancy and the allocator.

EXPLAIN_QUERY reports index and candidateRows along with the selected strategy. The diagnostic includes name, kind, state, buildCut, watermark, entries, chargedBytes and keyChanges. During BUILDING a scan sees the primary image. READY requires a complete build and a matching watermark. STALE excludes an index at a different head. FAILED prevents future use after quota exhaustion. Replacement of stored state resets the build. The drop operation takes the topic write lock. Existing cursors carry their own materialized rows. There is no client DDL.

## Views and change delivery

SUBSCRIBE_QUERY requires an explicit plan limit. ACCEPTED binds the sid to an epoch, revision, plan hash and source cut. SNAPSHOT_BEGIN, ROWS and SNAPSHOT_END form the initial image. Stage QUERY_DIFF_BEGIN, REMOVE and UPSERT, then validate the sequence, count, ranks and cut at QUERY_DIFF_END before publishing the next image.

Latest-state delivery is a separate opt-in. The proposed capability is `dx_view_batch_v1` under `dx_extensions_v1` and `dx_live_query_v1`. A client treats the mode as negotiated only when `WELCOME.extensions.dx_view_batch_v1.version` is 1. An echoed HELLO name is not proof. The request must set `delivery: "latest"`, `scope: "replaceable_state"` and an advertised `periodMs` of 50, 100, 250 or 500. The topic must appear on the server's positive replaceable-topic list. Changefeeds, aggregates, joins, windows and unapproved topics keep exact delivery and refuse the latest-state fields. Snapshot recovery, edit ACK and legacy `QUERY_DIFF_*` framing stay unchanged. Same-revision periodic updates may later use `QUERY_DIFF_BATCH` groups identified by the first `dseq`. A client stages every part and publishes the window only after the last part validates. This revision does not advertise the capability or emit those frames. MODIFY_QUERY and MODIFY_VIEWPORT compare expectedRevision. A mismatch returns REVISION_CONFLICT. Successful updates advance one revision. A command ACK and an applied view are separate events. Use UNSUBSCRIBE with the active epoch. END terminates that epoch.

Negotiate dx_rank_updates_v1 to avoid resending unchanged documents that move in the ranking. The optional moves array on QUERY_DIFF_END contains pairs of [primary key, new zero-based rank] for retained images. A key appears exactly once across removals, updates and moves. Apply moves to the private staged map. Every final rank from zero through count minus one must occur exactly once. A no-op modification still has both boundary frames. A missing key, repeated key, duplicate rank, unexpected generation, incomplete frame group or sequence gap invalidates the display. A row that stops matching emits REMOVE with FILTER_EXIT. An eligible row displaced by a new leader emits WINDOW_EXIT. Legacy sessions receive complete upserts for rank changes.


SUBSCRIBE_AGGREGATE accepts groupBy, measures and optional filter, params and having. Count and sum use checked counters. Min and max retain multiplicities. Average rounds ties to even at the requested scale. An empty group disappears. Each accepted source change retracts its previous contribution before installing the next. The first implementation retains all contributing images and renders a bounded collection on change.

SUBSCRIBE_CHANGES starts at the current cut or after the supplied position. It emits CHANGE with the key, offset, generation and kind. The before and after images obey the filter and selected fields. Replay requires the retained source suffix and enough older images to reconstruct the requested start. A missing segment or generation change ends the stream. Discard staged state on END or any delivery gap. Keep application checkpoints only after applying the corresponding images.

## Resource limits

- Up to 256 lookup keys, up to four pending queries or retained pages per connection, 60 seconds of cursor lifetime. A page contains at most 256 rows and fits one negotiated frame. A full query retains at most 8 MiB of serialized output. Scans stop at 100,000 rows or 32 MiB of source images.
- The default request deadline is two seconds. Requests that accept deadlineMs allow 1 through 10,000. Deadline expiry on a minimum position returns a retryable error.
- Four extended streams per connection, 4,096 source rows and 4 MiB of retained source images per stream. Session queues hold up to four frame groups. Live processing checks the existing volatile retention log every 20 ms and yields between source changes. With `--dx-commit-wake`, ordinary query and changefeed workers wait on a complete-cut signal and drain immediately while behind. Joins, windows and aggregates keep the 20 ms poll. A lost prefix requires a fresh snapshot. The application must reconnect after policy changes.
- Extension names outside this table are reserved. The catalog includes later operations to keep client-side validation and planning reproducible. See the [status and test record](../../docs/developer-experience.md) for current constraints.


## Single-partition transactions

Offer dx_extensions_v1 and dx_txn_v1. Start the owner with --transactions and --data-dir. For asynchronous replication, upgrade each durable receiver first and enable the same option there. The first transaction changes the journal format. Read the [storage decision](../../docs/adr/0006-transaction-journal.md) before opening an existing directory. The application must have write permission for the one topic. A receipt may request memory, journaled or local-durable. The broker waits for local sync in all three cases and rejects stronger replication floors before admission.

```json
{"op":"TRANSACT","rid":"t1","topic":"orders","txnId":"pair-19","producerId":"desk","producerSeq":"1","receipt":"local-durable","entries":[{"kind":"put","key":"A","expectedVersion":"1","data":{"qty":300}},{"kind":"put","key":"B","expectedVersion":"2","data":{"qty":400}}]}
```

Send 1 to 64 distinct keys. Each put uses the existing publish merge and row validation. A delete takes a key. A patch requires baseVersion and 1 to 128 typed patch operations. Each entry may set expectedVersion. Keep versions and producer sequences as decimal strings. All keys share one owner lock for validation, journal sync, installation, index updates and visibility. A failed condition returns TXN_RESULT with outcome aborted, index and code. Other admission failures can return ERROR. Applied results include duplicate, entries with consecutive version and offset strings, a final cut and achieved DURABLE. Reuse the same producer, sequence, transaction ID and ordered payload after a missing response. A changed request conflicts within the producer window. An outcome that has aged out returns OUTCOME_UNKNOWN.

The live query path computes its diff at the final row. A historical cut or changefeed resume point inside a retained transaction is invalid. For a changefeed session that negotiated dx_txn_v1, stage matching CHANGE events between TXN_BEGIN and TXN_END. The begin carries txnId, firstOffset and lastOffset. The end carries txnId and cut. Check every delivery sequence, subscription ID and epoch and drop the staged data on a gap, mismatch or disconnect. Advance a consumer checkpoint only with the complete batch. A filter can hide every member. Legacy streams keep individual deliveries. The negotiated REPL_TXN message transfers a complete decision under one leader epoch. See [atomic transfer and promotion](../../docs/adr/0006-transaction-journal.md#rollout).

## Named work queues

The [operator](../../docs/developer-experience.md#run-a-leased-worker) declares each queue in advance. Offer dx_extensions_v1 and dx_queue_v1. Authorize queue.NAME using the authenticated tenant and principal. ENQUEUE requires write permission. Lease operations require subscribe permission. Every command includes rid and queue. A QUEUE_RESULT includes rid, queue and achieved DURABLE. Errors carry a stable code. Replication floors are rejected at admission.

| Command | Required fields and behavior |
|---|---|
| ENQUEUE | jobId, producerId, producerSeq as a canonical positive uint64 string, payload object up to 16 KiB and receipt. The same principal, job, producer, sequence and payload return duplicate true. Changed identities or payloads can produce SEQUENCE_CONFLICT. |
| CLAIM | max from 1 to 32, leaseMs from 1 through the declared cap up to 300000. Each returned job carries jobId, payload, attempt, leaseToken and decimal leaseUntil in Unix milliseconds. |
| COMPLETE | jobId and leaseToken. Optional resultHash accepts up to 128 UTF-8 bytes. Repeating the same successful completion is safe. A changed result returns RESULT_CONFLICT. |
| RELEASE | jobId and leaseToken. Optional delayMs ranges from 0 to 300000. Returns released or dead-lettered. |
| EXTEND_LEASE | jobId, leaseToken and leaseMs. The new deadline advances from current owner time and preserves a longer active lease. |

An owner serializes mutations and bounds outstanding calls at 128. It checks principal, job ID and token before settling a lease. Deadlines use a monotonic clock anchored to wall time on open. On restart, prior leases expire or enter the local dead-letter list before the next admission. Access processes elapsed timers. Recovery uses the recorded time and nonce. Keep the queues-v1 directory with the broker data. Each journal contains a versioned image followed by length and CRC32C framed events. An incomplete final append can be discarded. A bad checksum, incompatible declaration or unknown image version stops startup. After 32 MiB of events, a new synced image replaces the old journal. A failed sync fences the queue until replay. Delivery is at least once. Persist a unique effect per job in the external system before settling its lease.

### Query edit and recovery boundaries

Negotiating dx_query_reset_v1 alongside dx_live_query_v1 caps a modification at 256 REMOVE and UPSERT frames in total. Compact moves are part of the end boundary. If an edit exceeds the cap, ACK establishes its revision and cut. QUERY_RESET consumes the next dseq of the previous epoch and names newEpoch, reason DIFF_BUDGET and the same cut. The replacement SNAPSHOT_BEGIN uses dseq "1", the new epoch and the acknowledged queryRevision. The client builds an empty working map, validates the cut and count through SNAPSHOT_END, then swaps the visible view. Frames from retired epochs cannot change the replacement. A gap or terminal event discards staged rows. The broker can terminate and purge a view whose entire source or output exceeds its hard byte or memory limit.

SUBSCRIBE_QUERY may send start "after" with a checkpoint containing topic, partition "0", generation and an unsigned decimal offset. The server reauthorizes the request and returns ACCEPTED with recovery.mode "snapshot" and a fresh sourceCut. GENERATION_CHANGED, POSITION_CHANGED and PLAN_NOT_PINNED identify the reason. A position alone lacks the old projection, parameter bindings and membership at that position. Recovery always takes a new snapshot, including when the new predicate happens to use the same position. A checkpoint for a different topic or partition fails. SUBSCRIBE_CHANGES retains its distinct replay contract.
