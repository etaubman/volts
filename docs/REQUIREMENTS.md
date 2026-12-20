# Flux | Rust messaging and live state engine

**Technical requirements, architecture and implementation plan**  
Draft 1.1 · 20 December 2026 · Engineering handoff · Working product name

## 1. Mandate and reading guide

Build a standalone, open-source Rust alternative to commercial messaging brokers. Deliver the broker, SDKs, first-party operations UI, self-contained seeded demo, conformance suite, differential reference broker adapter and reproducible performance laboratory in one independent repository. No trader desktop, external application, external database, sibling checkout or licensed service may be needed to build, run, test native behavior or demonstrate Flux. Only the separate side-by-side qualification job requires access to an authorized reference reference broker installation.

Start with [the release contract](#2-release-contract), [the transaction path](#4-transaction-path), [the protocol](#6-wire-contract), [the verification matrix](#16-verification-matrix) and [the implementation plan](#19-implementation-plan). The [first assignment](#21-first-assignment) can be pasted into a coding agent.

**Authority.** This document specifies proposed engineering decisions. Preserve existing owner-approved constraints in the target repository. Record conflicts in a decision log. MUST denotes a release condition once its phase is selected. SHOULD requires a documented exception. MAY is optional. Later milestones cannot silently weaken earlier guarantees. Numbers other than the demo rate and zero-loss requirement are proposed engineering budgets. No benchmark has been run.

| Release | Included | Explicit exclusions |
|---|---|---|
| R0 · executable contract | Deterministic reference engine, schemas, traces, benchmark accounting | Network or performance claims |
| R1 · standalone preview | Single node, JSON over WebSocket, synthetic generator, live state, filters, atomic snapshot, bounded memory replay, TS client, inspector, built-in console and seeded demo | Survival of broker restart, trusted external traffic, high availability |
| R2 · durable single node | Journal, restart, indexed queries, deltas, conflation, versioned history, binary transport and operational controls | Distributed correctness |
| R3 · analytics and service operation | Incremental views, queues, policy enforcement, hardened deployment and recovery drills | Multi-node failover |
| R4 · replicated service | Consensus, failover, migration and native qualification | Automatic production approval |
| R5 · comparative release | Reproducible reference parity matrix, gap closures, head-to-head evidence and independent rerun | Unmeasured configurations or versions |

R4 is the native engineering milestone. R5 is the mandatory comparative release. See [standalone delivery](#23-standalone-product-and-seeded-demo) and [parity qualification](#24-reference-parity-and-improvement-program) before starting F0. Functional parity means matching observable behavior under a named version and configuration. No drop-in wire compatibility is presumed. Record every unsupported surface. No external trading connectivity or real data.

## 2. Release contract

### Standalone product constraints

| ID | Requirement | Acceptance evidence |
|---|---|---|
| APP-01 | Use stable Rust for the engine, fully open-source runtime components and a host browser. Run every demo service in Docker Compose. | Clean-machine test V01 and dependency inventory |
| APP-02 | Sustain at least 10,000 unique logical events/s at backend publication and UI application over the same continuous interval. Zero valid steady-state loss. | P01, including independent identity reconciliation |
| APP-03 | Support filtered topics, gapless current state plus live updates, bounded replay, timestamps, sequence numbers, reconnect, explicit gaps and stale status. | V04–V10 |
| APP-04 | Feed actual server messages into a dockable diagnostic inspector, separate from the business tape. Keep analytics running during pause. | V11–V12 |
| APP-05 | Ship an independent operations UI served by the broker and an interactive demo powered by the actual broker. | U01–U08 and P01 |
| APP-06 | Own a dedicated private GitHub repository, lockfiles, images, CI, docs, releases and versioned interfaces. No parent workspace required. | V01, U01 and clean-room build |

The operations UI and demo are required product deliverables. All data flows through public broker interfaces. A headless harness cannot qualify APP-02. No other project specification is normative.

### Decisions agents may start with

| Decision | Default | Revisit trigger |
|---|---|---|
| Packaging | Cargo workspace, separately packaged TypeScript client, admin UI and simulator in the same repository | Owner chooses extraction or independent publication |
| License | Apache-2.0 proposed for original code. Inventory each dependency and its license. | Owner decides project license and publication. Do not publish packages or grant a license on the owner's behalf. |
| Ordering | One partition per topic for R1. Partition order everywhere. | Cross-topic order required by a named workflow |
| Protocol | JSON text WebSocket first, binary framing later | Measured encoding or bandwidth cost |
| Durability | Explicitly volatile R1, locally durable R2, quorum profile R4 | Recovery objectives change |
| Storage | Local filesystem and NVMe for durable tests. No mandatory external database. | Retention exceeds local capacity |
| Optimization | Safe Rust, ordinary bounded channels, single writer, portable builds | Reproducible profile demonstrates a bottleneck |
| Identity | Local synthetic principal for loopback demo only | Remote or multi-user use requires authenticated mode |
| Delivery | Every event by default. Explicit current-state optimization per subscription. | Consumer opts into a different documented contract |

Product decisions still requiring owner ratification include name, license, release visibility, final hardware and SLOs, geographic topology, tenant isolation requirements, archive obligations and production risk approval. Development may proceed on the local defaults. Track decisions as ADRs with date, alternatives, consequences, rollback and tests.

## 3. Runtime and component ownership

```text
publishers -> transport -> admission -> partition mailbox -> single writer
                               |                            |     |
                          policy epoch                 history   state + indexes
                                                            |     |
                                                        ordered transitions
                                                               |
                                           filter -> projection -> delivery queue
                                                               |
                                      socket writer -> SDK worker -> UI store -> paint

control API -> immutable configuration epochs -> partition barriers
query pool  <- pinned snapshots               -> bounded result streams
log workers <- ordered append requests        -> contiguous commit watermarks
```

### Process model

- One executable supports standalone mode with embedded administration assets. Also expose the deterministic engine as a Rust library. The simulator, benchmark driver and clients use the public interface. Do not reach into engine internals to manufacture results.
- Tokio owns listeners, TLS, framing and asynchronous connection handling. Each connection has one logical reader and one ordered writer. An independent control runtime serves health and metrics. Bound connection count, unfinished handshakes, in-flight commands and bytes per peer.
- Each physical state worker is a dedicated OS thread with exclusive ownership of multiple logical partitions. Deliver commands through bounded queues. Process up to 256 commands or 100 µs per active partition per turn, then rotate. Recheck timers and completion queues each turn. These are starting values. Measure scheduling delay and idle CPU.
- Use immutable shared payloads such as `bytes::Bytes`. Copy compact slices out of oversized backing allocations when long-lived records would retain unrelated frames. Intern bounded configuration names only. Never intern unbounded user strings globally.
- A worker cannot await socket writes, block on disk, execute an unbounded scan, call a plugin or acquire a global state lock. Poll journal completions and deliver committed prefixes in order. On a full downstream queue invoke the policy in section 14, never silently skip.
- Query and snapshot workers read immutable roots. Cap concurrency and cancellation latency. Partition-local version chains or persistent maps are acceptable if the same cut and reclamation tests pass. Start with persistent roots and measure write amplification.
- Keep configuration, authorization and schema versions immutable for a command. Validate a replacement off-path, distribute it at a barrier, report its effective epoch and reject partial activation. Revocation has priority over delivery of buffered records.
- Start portable. CPU pinning, NUMA placement, busy polling, specialized allocators, io_uring and unsafe rings require profiles, a documented fallback and a correctness review.

### Suggested workspace and boundaries

| Path under repository | Owns | Forbidden dependencies |
|---|---|---|
| `crates/flux-types` | IDs, checked numeric types, errors, immutable events, offsets | Network, disk, wall clock |
| `crates/flux-model` | Independent sequential test oracle using maps and full scans | Production matcher, planner, journal and reducers |
| `crates/flux-protocol` | Framing, codec, negotiation, wire fixtures | State ownership |
| `crates/flux-engine` | Sequencer, state, timers, history, transitions | Async I/O and UI |
| `crates/flux-query` | Grammar, plan, indexes, evaluator | Per-client sockets |
| `crates/flux-delivery` | Match transitions, projections, credits, batching | Mutable access to state records |
| `crates/flux-storage` | Log format, recovery, checkpoints, time indexes | Subscription evaluation |
| `crates/flux-server` | Runtime wiring, transport, config, observability | Business schema assumptions |
| `crates/flux-views`, `flux-queues`, `flux-cluster` | Later release features behind explicit capability flags | Cycles into server |
| `clients/rust`, `clients/typescript` | Protocol sessions, recovery, typed bindings | Private broker memory |
| `apps/console`, `packages/inspector` | Operations app and reusable dockable inspector | Unrestricted raw admin access in trader UI |
| `tools/sim`, `tools/bench`, `tests/conformance` | Seeded generator, open-loop driver, black-box tests | Special broker fast paths |

Split crates only when functionality exists. Use stable toolchains pinned in source, committed lockfiles, reproducible images and dependency review. Candidate libraries include Tokio, socket2, rustls, Axum, tungstenite, serde, bytes, hashbrown, slab, ArcSwap, roaring, crc32c, tracing, proptest, Loom and HDR Histogram. Treat Arrow, DataFusion, prost, LZ4 and Zstandard as later optional integrations. Record exact versions and supported targets in the implementation repository.

## 4. Transaction path

### Identity and ownership

Use opaque topic UUID plus generation, fixed logical partition ID and monotonically increasing committed offset starting at 1. Zero denotes the empty prefix. An ordinary event ID is the tuple of all four. Recreating a topic or losing volatile history on server restart changes generation. Never reuse an acknowledged offset within a generation. A replicated leadership term fences writers but does not change a valid committed cursor.

Use a canonical length-prefixed, type-tagged byte encoding for each key component in schema order. UTF-8 text is case-sensitive with no implicit normalization. Disallow missing or null key parts, non-integral floating keys and unbounded arrays. Limit encoded keys to 256 bytes. In R1 the partition is zero. Later compute the unsigned big-endian first eight bytes of BLAKE3 over canonical partition bytes modulo a fixed partition count. Commit cross-language vectors before enabling it. Require partition fields to be part of the immutable primary key or maintain an authoritative key-to-partition mapping. An attempted in-place key move returns `IMMUTABLE_KEY`.

### Write sequence

1. Read length, enforce limits, negotiate capabilities, verify principal and command permission, validate schema, key, topic and generation. Apply admission credit before allocating large buffers.
2. Route to the owner. Verify active epoch and producer fencing token. Resolve duplicate producer sequence before checking a stale compare-and-set precondition on a retry.
3. Against the latest **staged** version, validate expected version and apply a pure mutation to produce old/new images. Reject invalid operations with no published offset, index change, notification or partial state. Reserve space for the prepared change before acceptance.
4. For volatile topics commit in the owner turn. For durable topics append the normalized mutation, assigned offset, producer identity and outcome to the journal. Later changes may depend on staged changes. They remain invisible until all predecessors reach the configured durability boundary.
5. Advance only the contiguous commit prefix. Atomically expose the state root, primary and secondary indexes, record version, event history and deduplication outcome. Produce an immutable transition. A failed earlier write fences the partition and invalidates the entire uncommitted suffix.
6. Match old and new records, maintain downstream dependencies, enqueue delivery or explicitly detach lagging consumers. Return the requested acknowledgment with its actual level, record version and event identity. Prioritize correctness over waiting for client receipt.
7. Record separate counters for received, rejected, deduplicated, committed, eligible, enqueued, transmitted, SDK-applied and rendered changes.

```rust
// Illustrative interface. Keep I/O behind the runtime boundary.
struct Cursor { generation: [u8; 16], partition: u32, offset: u64 }
struct Change {
    cursor: Cursor,
    key: RecordKey,
    before: Option<SharedRecord>,
    after: Option<SharedRecord>,
    reason: MutationKind,
}
trait PartitionMachine {
    fn prepare(&mut self, command: ValidatedWrite) -> Result<Prepared, Reject>;
    fn commit_through(&mut self, offset: u64, sink: &mut dyn ChangeSink);
    fn pin_snapshot(&self) -> Result<SnapshotHandle, ResourceLimit>;
}
```

### Producer retries and acknowledgments

Require stable producer ID, session epoch and per-partition sequence for retry-safe mode. A new authorized epoch fences older sessions. Serialize initially with one in-flight write per producer partition. Accept sequence 1 then successive values. Cache the last 4,096 accepted outcomes per active producer partition within a configured total byte budget. Store a canonical request digest including options. An identical replay returns the original outcome, conflicting content returns `SEQUENCE_CONFLICT`, a jump returns `SEQUENCE_GAP` and older evicted requests return `OUTCOME_UNKNOWN` without reapplying. Retain high-water marks beyond response eviction. Retire identities only through a fenced administrative procedure. Reject new identities at the configured bound.

A rejected precondition does not consume the producer sequence. A transport timeout leaves outcome unknown. Retry with identical identity and bytes or query status. A batch is an ordered list of independent results. On failure stop that producer lane and label remaining items `NOT_ATTEMPTED`. No cross-partition atomicity is implied.

| Requested receipt | Meaning | Failure exposure |
|---|---|---|
| RECEIVED | Accepted into bounded ingress | Volatile, cannot be used as commit evidence |
| APPLIED | Visible at an in-memory commit boundary | Lost after volatile restart |
| WRITTEN | Complete journal entry accepted by OS | Unflushed tail may disappear. Progress receipt only for durable topics |
| DURABLE | Synchronized local prefix and recoverable outcome | Host or disk loss remains possible |
| REPLICATED | Specified peers received bytes | Diagnostic progress only |
| QUORUM_DURABLE | Consensus-committed prefix on a durable majority | Survives failures within declared quorum model |

Reject unsupported combinations before admission. The authoritative final receipt is APPLIED for volatile, DURABLE for local durable and QUORUM_DURABLE for consensus topics. Never downgrade automatically. No receipt proves an external business side effect.

## 5. Data model and state

| Topic kind | Canonical data | Operations |
|---|---|---|
| Stream | Append-only event | Append, filter, subscribe, bounded replay |
| State | One live record per key | Replace, patch, compare-and-set, delete, expire, query, subscribe |
| Durable stream or state | Same logical model backed by WAL | Recovery, history, bookmark replay |
| Live view | Read-only materialized rows | Query and subscribe with declared source watermarks |
| Queue | Work items and lease transitions | Enqueue, claim, acknowledge, retry, browse |
| Conflated projection | Latest visible value per key | Explicitly lossy state delivery |

### Type and update rules

- Schema-optional JSON still requires a declared key and type for indexed fields. Typed topics declare field IDs, required flags, scale, max length, nullability and schema revision. Reject duplicate JSON property names, invalid UTF-8, non-finite numbers, unknown required extensions and arithmetic overflow.
- Use signed 64-bit scaled integers for price and quantity with checked 128-bit products and sums. Declare currency, scale and rounding in schema. Use integer nanoseconds UTC for event and ingest times and monotonic clocks for local elapsed time. Wire JSON represents 64-bit counters, scaled values and timestamps as canonical decimal strings. SDK exposes bigint or decimal, never lossy JS numbers.
- Replace discards omitted optional fields. Patch applies explicit SET, UNSET and checked INCREMENT operations in order to a copy, validates the entire result and commits once. SET null differs from UNSET. Replace arrays as a unit initially. Patch of an absent row fails. Compare-and-set version zero means create only. Delete of absent row returns unchanged without emitting an offset.
- Use the committed partition offset of the latest mutation as the record version. Delete and reinsert cannot repeat an old version. Expirations enqueue a conditional tombstone carrying the scheduled version. A later replace invalidates the old timer. Log expiration as a committed event. Replay uses recorded transitions, never the replay machine's current clock.
- Persist schema IDs with history. Allow additive nullable fields by default. Reject reused field IDs, incompatible type changes, key changes and scale changes without an explicit new generation and migration. Retain old decoders until all dependent snapshots and logs have expired.
- Primary map resolves key to stable slot plus slot generation. Do not let stale bitmap IDs match reused slots. Maintain hash indexes for equality, bitmaps for categorical values, ordered indexes for ranges. Build online against a pinned cut, apply subsequent changes then switch atomically. Abort a rebuild on budget exhaustion and keep the previous plan valid.

## 6. Wire contract

### Session and framing

R1 uses WebSocket endpoint `/v1/ws` with subprotocol `flux.json.v1`. One text frame after WebSocket reassembly contains one JSON object. Allow an explicit BATCH object, never concatenate unframed JSON. Cap decompressed logical frames at 1 MiB, a single payload at 256 KiB, 256 entries per batch, nesting at 32 and subscriptions at 128 per demo connection. Reject oversized frames before unbounded expansion. Compression off by default. R1 does not require native TCP.

Session states are CONNECTING → NEGOTIATING → ACTIVE → DRAINING → CLOSED. HELLO must arrive within 5 seconds. WELCOME returns version, capabilities, session ID, server generation, negotiated limits, heartbeat and policy epoch. No data before authorization. Heartbeat every 2 seconds. Mark link suspect after 3 missed intervals and reconnect with randomized exponential backoff from 100 ms to 10 s. Track feed staleness separately from link health. A quiet filtered query can be healthy if progress heartbeats advance.

Use uppercase command names, unique connection-local request ID `rid`, stable subscription ID `sid` and changing subscription epoch `epoch`. Every command has a correlated terminal response or a transport failure. Continuous subscriptions return ACCEPTED, then stream until END or ERROR. Per-subscription delivery sequence `dseq` starts at 1 and advances for each logical data or progress message. Snapshot rows within a batch use row index. A fresh epoch invalidates queued work from old epochs. Topic identity in compact messages is bound by ACCEPTED.

```json
{"op":"HELLO","rid":"1","versions":[1],"client":"console-01","capabilities":["snapshot","progress","resume"]}
```

```json
{"op":"SUBSCRIBE","rid":"2","sid":"working","topic":"orders","mode":"snapshot_live","where":"/region = 'EMEA' AND /status = 'WORKING'","select":["orderId","filled","status"],"delivery":"every","oof":true,"delta":false}
```

The following JSON Lines represent separate logical messages. Fixture assumes a single partition and a topic generation alias `g1` for readability. Real identifiers are canonical UUID strings. Wire schema must expand fixture aliases before conformance tests.

```jsonl
{"op":"ACCEPTED","rid":"2","sid":"working","epoch":1,"topicId":"orders-fixture","generation":"g1","partitions":[0]}
{"op":"SNAPSHOT_BEGIN","sid":"working","epoch":1,"dseq":"1","cut":{"0":"41"}}
{"op":"ROWS","sid":"working","epoch":1,"dseq":"2","rows":[{"key":"O7","version":"39","data":{"orderId":"O7","filled":"10","status":"WORKING"}}]}
{"op":"SNAPSHOT_END","sid":"working","epoch":1,"dseq":"3","cut":{"0":"41"},"count":"1"}
{"op":"UPSERT","sid":"working","epoch":1,"dseq":"4","p":0,"offset":"42","key":"O7","version":"42","data":{"orderId":"O7","filled":"20","status":"WORKING"}}
{"op":"REMOVE","sid":"working","epoch":1,"dseq":"5","p":0,"offset":"45","key":"O7","reason":"FILTER_EXIT"}
{"op":"PROGRESS","sid":"working","epoch":1,"dseq":"6","through":{"0":"47"}}
```

Offsets 43, 44, 46 and 47 are outside this result. The client can checkpoint through 47 after all preceding changes are applied. A gap in global source offsets alone is insufficient evidence of a missing filtered message. Verify dseq and source commitments independently. The full-feed benchmark uses a separate independent source ID ledger.

### Command catalogue

| Request | Required data and semantics | Result |
|---|---|---|
| HELLO, PING, CLOSE | Versions, negotiated identity, nonce or shutdown reason | WELCOME, PONG, END |
| PUBLISH, PATCH, DELETE | Topic, key when stateful, write body, optional expectedVersion and producer tuple | ACK with final level or ERROR |
| PUBLISH_BATCH | Ordered writes and individual IDs | Per-item outcome, never one ambiguous success |
| QUERY | Topic, filter, projection, sort, finite limit, optional page token or historical cut | BEGIN, ROWS*, END with count and cut |
| SUBSCRIBE | Topic, sid, live/snapshot_live/resume mode, optional where, projection and delivery options | ACCEPTED and ordered stream |
| MODIFY | sid, expected epoch, full replacement definition | Fresh snapshot in new epoch, old epoch fenced |
| UNSUBSCRIBE | sid and epoch | END after which no further frames for that epoch may appear |
| RESUME | Canonical subscription definition, generation, cursor vector and subscription fingerprint | Replay then LIVE or explicit refusal |
| REPLAY, PAUSE, SEEK, CONTINUE | Start inclusive, stop exclusive, speed, target, stream epoch | Historical stream, seek creates a new epoch |
| FETCH_KEY | Topic, key and at-least version | Authorized full value or an authorized absence at a declared cut |
| CREDIT, CHECKPOINT | Additional byte/message allowance or last applied cursor | Bounded flow control, application progress |
| CLAIM, ACK_LEASE, NACK, EXTEND | Queue, lease identity, epoch and requested duration | Idempotent outcome or STALE_LEASE |
| CREATE_VIEW, DROP_VIEW, EXPLAIN | Authenticated control endpoint, definition revision and resource budget | Validated plan or revision-specific failure |

R1 implements session, publish, replace, delete, bounded query, subscribe, unsubscribe, progress and resume. Advertise later commands only after conformance passes. Validate capability combinations at subscription creation. A stream has no current-state snapshot. Reject delta on a stream, replay of absent history, and latest-only delivery for a declared lossless consumer.

```json
{"op":"ERROR","rid":"7","sid":"working","code":"CURSOR_EXPIRED","retryable":false,"details":{"p":0,"requested":"40","earliest":"60","latest":"100"}}
```

| Error family | Required SDK action |
|---|---|
| INVALID_FRAME, UNSUPPORTED_VERSION, TOO_LARGE | Reject locally where possible. Close framing violations. No automatic retry of invalid data. |
| BAD_SCHEMA, BAD_FILTER, IMMUTABLE_KEY, OVERFLOW | Surface field path or expression position without echoing secrets. Preserve last valid state. |
| DENIED, AUTH_EXPIRED, POLICY_CHANGED | Stop affected delivery. Purge affected visible state and reauthorize before fresh snapshot. |
| VERSION_CONFLICT, SEQUENCE_CONFLICT, SEQUENCE_GAP | Return current authorized metadata and require reconciliation. |
| CURSOR_EXPIRED, GENERATION_CHANGED, PLAN_CHANGED | Mark unavailable interval. Rebuild state. Do not claim missing event history was recovered. |
| LAGGED, BUSY, NO_SPACE, NOT_LEADER | Back off, refresh owner if applicable and retry only with safe identity or last applied cursor. |
| OUTCOME_UNKNOWN, CORRUPT_LOG, NO_QUORUM | Do not invent success. Fence or reconcile as appropriate. |

### R2 binary protocol

Use a 40-byte network-order header. Publish a golden frame and independent Rust and TypeScript decoders before switching traffic. WebSocket binary and length-prefixed TCP share the same logical body. The first length field includes the header. No additional TCP prefix.

| Byte offset | Width | Field |
|---:|---:|---|
| 0 | 4 | Total frame bytes, 40 through negotiated maximum |
| 4 | 1 | Major version |
| 5 | 1 | Command code |
| 6 | 2 | Flags including extensions and compression |
| 8 | 4 | Session topic handle |
| 12 | 4 | Session subscription handle |
| 16 | 8 | Source offset or zero when absent |
| 24 | 8 | Ingest UTC ns or zero |
| 32 | 8 | Correlation number |

With extensions, follow the header by a u32 extension byte count and repeated u16 type, u16 length, value fields. Reserve the high type bit for required extensions. Reject duplicate singleton fields and unknown required fields. Carry generation, partition, epoch, dseq, schema and key where applicable. Validate all arithmetic before slicing. Compress payload only and declare expanded length. Test fragmented/coalesced reads at every boundary. Treat numeric handles as session-local and never reuse them across reconnects. Add Protobuf via a versioned codec registry after JSON equivalence. Opaque bytes may route on metadata only. Arrow IPC is a separate analytical output capability.

## 7. Query and subscription semantics

### Filter language

```text
expr       := or
or         := and ("OR" and)*
and        := unary ("AND" unary)*
unary      := "NOT" unary | "(" expr ")" | predicate
predicate  := path (comparison literal | "IN" "(" literal ("," literal)* ")"
              | "IS" ["NOT"] ("NULL" | "MISSING"))
comparison := "=" | "!=" | "<" | "<=" | ">" | ">="
path       := "/" identifier ("/" identifier)*
identifier := [A-Za-z_][A-Za-z0-9_]*
```

Keywords are ASCII case-insensitive. Strings use single quotes with doubled quote escaping. Literals support booleans, signed integers and fixed decimals within declared range. Reject mixed incompatible typed comparisons. In schema-optional mode a mismatched runtime comparison yields UNKNOWN. Missing and null are distinct. IS NULL and IS MISSING are two-valued identity tests. Ordinary comparisons against either return UNKNOWN. Apply SQL three-valued AND, OR and NOT. Deliver only TRUE. Compare text by UTF-8 byte order. No implicit numeric coercion of arbitrary strings. Typed schema decoding precedes evaluation.

Cap expressions at 4 KiB, 128 AST nodes, 16 nesting levels and 256 IN values. Compile once to typed instructions or a bounded evaluator. Validate field use against policy before planning. R2 adds bounded regex with a linear-time engine, prefix matching, checked arithmetic and allowlisted pure functions. SQL-like syntax lowers into the same typed plan. Reject unsupported clauses explicitly.

### Matching and indexes

1. Begin with full-scan correctness. Intern equivalent normalized predicates inside compatible schema and policy epochs. Cache immutable plans by normalized expression, schema, projection, policy and delivery semantics.
2. For optimized routing, keep candidate subscription IDs by equality, range and category. Complex OR, negation or unindexed branches must retain a conservative fallback. For AND an indexed necessary predicate is a safe superset. For OR take the union of every branch, including universal candidates where required.
3. Union candidate IDs from the old and new images. Include prior visible members for deletion and policy invalidation. Deduplicate candidate IDs, evaluate the full predicate once per equivalent plan, then apply per-client projection and entitlement. The optimized output must equal the reference scan.
4. Sort finite queries by declared fields and append canonical key as a stable tie-breaker. Use NULL after values and MISSING last for either direction. Page tokens bind cut, predicate, direction, last tuple and principal. Expire after 30 s by default. A missing pinned root yields SNAPSHOT_EXPIRED. A live top-N view must emit departures and replacements when rank changes.
5. EXPLAIN reports plan family, candidate count, scanned count, index names, elapsed time and reason for fallback. Redact unauthorized information. Limit expensive diagnostics per principal.

### Membership and delivery

| Before visible | After visible | Every-state output |
|---|---|---|
| No | No | None |
| No | Yes | Complete UPSERT |
| Yes | Yes | Complete UPSERT or valid PATCH |
| Yes | No | REMOVE with authorized key and reason only |

Use EXIT, DELETE, EXPIRE, WINDOW_EXIT or revocation semantics. Serialize filter exit as FILTER_EXIT. A maintained filtered dataset requires OOF enabled. Raw event stream subscriptions do not fabricate removals. A subscription cannot assume a prior image on first delivery.

Each patch carries key, baseVersion, version and explicit operations. On mismatch pause that key, retain bounded later changes, fetch an authorized image with a cut, discard covered changes and resume from the next valid version. If the buffer or history is insufficient, start a new snapshot. Lossless event consumers must replay missing events before clearing the gap. A fetched latest row alone cannot restore analytics.

### Conflation algorithm

For each subscription or safely shareable group, keep the last promised ordered output and latest eligible state per dirty key. Compare the two at flush. An unseen key entering and exiting within an interval produces nothing. A visible key exiting produces one removal. Delete and recreate using the same key requires a full replacement when incarnation changes. Merge changes relative to the last ordered baseline, never the last global mutation. Invalidate baselines after disconnect unless the SDK presents matching state and cursor. Flush before a progress marker crosses retained changes.

Support every-event and latest-per-key first. Fixed 20/50/250 ms intervals, threshold, debounce with maximum wait and adaptive rates are opt-in extensions. Track collapsed intermediate events. Adaptive delivery must stay inside negotiated bounds and expose effective rate. Never auto-enable it for a lossless subscription.

## 8. Snapshot, resume and history

### Atomic handoff

For one partition, enqueue OPEN beside writes. In a single owner turn register a tail at offset C+1 and pin an immutable state root at committed C. The query worker reads only that root. Stream BEGIN, rows and END with count and cut. Stage rows under a new SDK epoch and expose the completed dataset atomically. Drain buffered transitions strictly above C, then switch to direct dispatch inside the owner loop when caught up. No write can enter between checking an empty tail and activating live mode.

For multiple partitions return a vector of independently consistent cuts. Do not claim a single instant. A strong cross-partition snapshot requires a sequenced barrier across all involved owners, including completion acknowledgments from idle partitions. A globally ordered group must mark processed-but-filtered offsets so the merger can advance. Stall or fail explicitly on an unknown gap. No global ordering guarantee for independently calculated views.

Default R1 snapshot limits are 30 s, 64 MiB per tail and 256 MiB of pinned history per worker. When live tail capacity is exhausted, switch to retained replay at the exact next offset if possible. Otherwise terminate the epoch with LAGGED and discard partial state. On cancellation release pins within one second. Snapshot completion must never be sent for a truncated query.

### Replay contract

- A resume cursor is the last **applied inclusive** offset per partition. Replay starts exclusively after the cursor. Track a fingerprint of filter, projection, policy, delivery mode and schema. Reject incompatible resumes. A disconnected client without its matching materialized dataset must take a fresh snapshot. Store dataset and cursor atomically if persisted in the browser.
- Translate time requests to a half-open ingest interval [start, end). Use sparse indexes to seek conservatively and filter exact timestamps. Source event time can regress. Preserve committed order. Support zero-delay catch-up, real-time and positive speed factors. Seek invalidates previous buffered output.
- Retain normalized old and new images or reconstruct a baseline from a checkpoint plus mutations. Re-evaluating only the new image loses removals. On replay enforce current access rights. Never replay historical permissions to restore revoked access.
- At resume start capture high-water H, register tail H+1, replay through H and drain as for snapshot. A resume from 40 with earliest retained event 41 is valid. With earliest 42, offset 41 is unavailable. Return CURSOR_EXPIRED identifying the interval. A future cursor fails CURSOR_AHEAD.
- R1 uses an in-memory per-partition ring bounded by age and bytes, whichever is reached first. R2 uses retained WAL segments. When an event stream has a gap, show incomplete windows until repaired or until a complete new window is available. Preserve an audit of the gap.
- Pause of a diagnostic view freezes its display only. Pause of a replay session stores a cursor subject to retention. Resuming a paused consumer never silently skips expired records.

## 9. Durable storage and recovery

### Journal layout

Use one logical append sequence per partition. Group physical flushes when safe. Each partition directory contains a generation manifest, numbered immutable segments, one active segment, sparse indexes and validated snapshots. R2 defaults are 256 MiB segments, a seek entry every 1,024 records and group commit after 1 ms or 1 MiB, whichever arrives first. Measure throughput and sync tail latency before tuning.

| Structure | Required fields and integrity checks |
|---|---|
| Segment header | Magic, format version, generation, partition, first offset, creation time, header checksum |
| Entry | Length, version, flags, offset, ingest/event time, producer and sequence, request digest, schema ID, key, mutation, outcome, CRC32C |
| Segment footer | Last offset, count, sparse index reference and checksum |
| Snapshot | Cut, state rows and versions, expiries, schema references, producer high-water marks and outcomes, queue state and view source positions if applicable |
| Manifest | Active generation, recoverable snapshot paths, segment bounds, retention floor and verified digests |

Freeze byte order, lengths, alignment and CRC coverage in a versioned format ADR with golden vectors before writing the first durable entry. Use checksums for corruption detection. Bound all reads. Journal writes must handle short writes and interrupted calls. Synchronize new filenames and parent directories according to the supported platform's crash model before acknowledging dependence on them.

### Checkpoint procedure

1. Pin a committed root at C and the metadata necessary to resume at C+1. Continue writes without copying the full map on the owner thread.
2. Serialize into a temporary file, write a footer, synchronize, reopen and validate the checksum and record counts. Rename on the same filesystem and synchronize the directory.
3. Atomically install the new manifest only after its dependencies are safe. Preserve the prior valid checkpoint and required logs until fallback recovery has been tested.
4. Reclaim only segments below every applicable floor for recovery, retention, replicas, active leases and archived-history commitments. Expose the oldest pin and cap its lifetime. Do not let abandoned readers exhaust storage.
5. Recover by validating metadata, restoring the newest valid cut and replaying a contiguous suffix. Rebuild indexes and deduplication state. Verify a canonical logical state digest, then mark the partition ready. Never serve incomplete state as live.

Tolerate a demonstrably incomplete uncommitted final record. Quarantine ambiguous damage, checksum failures inside committed history or unexpected sequence holes. Never automatically truncate an acknowledged prefix. Restore from a verified replica or backup. An acknowledged write must be present after the specified failure. An unacknowledged write may survive and must deduplicate on retry. A crash test must distinguish SIGKILL from loss of volatile device caches. Require separate power-failure evidence for any power-loss claim.

At 80% disk usage alert, at 90% restrict optional jobs and at 95% fence new durable writes before exhausting reserved recovery space. A failed sync immediately fences affected writers. Never acknowledge at a weaker level. For a 512-byte payload at 10,000/s the raw payload alone is 442.368 GB per 24 hours. Size retention from measured encoded bytes, indexes, snapshots, replicas and safety margin. Report both GB and GiB correctly.

### Historical state and archive

Support per-key history and state at an ingest cut by loading a checkpoint at or before the target and replaying to it inside the query pool. State and event history have separate retention guarantees. Reject impossible historical requests instead of returning current values. Later seal compressed segments and indexes into S3-compatible storage, verify object length and digest on readback and publish a manifest before local eviction. Parquet exports are derived artifacts. Restore must be demonstrated with an empty local disk.

## 10. Incremental views and analytical queries

Compile a revisioned view into a directed acyclic graph. Resolve field types, key uniqueness, policy inheritance, dependency order, group cardinality limits and memory cost before activation. Reject cycles. Build from pinned cuts and replay tails into a shadow revision. Compare checksums at a common cut before switching subscribers to the new revision. Expose source offsets and lag with every view.

```sql
CREATE LIVE VIEW desk_totals AS
SELECT desk, currency, COUNT(*) AS orders,
       SUM(filled_qty * avg_price) AS executed_value
FROM orders
GROUP BY desk, currency
```

- Every mutation retracts the eligible old contribution and adds the eligible new one. Handle key deletion, group change, filter exit and null transitions. Drop an empty group. Use checked sums. Never aggregate mixed currencies without an explicit conversion source and time convention.
- Maintain COUNT and SUM directly, AVG as sum and non-null count, MIN/MAX with counted ordered values, distinct counts with reference counts. Document supported retractions. Defer approximate sketches until error bounds, deletion behavior and rebuild policy are specified.
- First join is a many-to-one left join from orders to securities on instrument ID. Maintain source-to-right and right-to-left dependency maps. Missing reference emits a null enrichment. Duplicate right keys fail validation. A right-side delete must restore the left row with null enrichment.
- Price changes affecting many rows run on budgeted workers. Split fan-out into resumable chunks. Publish a completed source watermark only after all dependent results for the cut are committed. Expose stale status during backlog. Never silently skip dependencies. Allow latest-only coalescing solely for views declared approximate in time.
- Deduplicate shared views only across compatible policy scopes. Apply row and column restrictions before grouping, projection or join. A user's aggregate cannot reveal a restricted population through counts.
- Use a read-only Arrow/DataFusion adapter for bounded exploratory SQL over pinned projections. Default two concurrent queries, 256 MiB each and 10 s timeout. Disable arbitrary filesystem access, external URLs, extension loading and write statements. Cancellation releases pins and memory. Keep the SQL worker separate from ingestion.
- Subsequent capability packs may add rolling variance, weighted averages, ranks, quantiles, exact distinct and as-of joins. Every function specifies its null, overflow, expiry, ordering, correction and memory behavior before release.

## 11. Queue subsystem

Persist a work item and every state transition in the owning partition. Default to at-least-once delivery. Use the lifecycle AVAILABLE → LEASED → ACKED, with LEASED → DELAYED → AVAILABLE for retry and exhausted retries → DEAD_LETTER. A browse operation never claims work.

| Operation | Rule |
|---|---|
| CLAIM | Select eligible authorized items by priority then enqueue offset. Cap outstanding leases per consumer. Commit lease before dispatch. |
| ACK_LEASE | Require queue, item ID, consumer, lease nonce and epoch. Repeated identical ACK returns its prior outcome. A superseded lease cannot remove the item. |
| NACK | Increment delivery attempts by claim count, schedule bounded exponential backoff or durably move to dead letter. |
| EXTEND | Only current holder before expiry. Bound cumulative lease duration. |
| Expiry | Owner serializes timeout against ACK. Whichever commits first wins. Failover must fence old lease epochs. |
| Recovery | Reconstruct lease state, account for clock uncertainty, reclaim or safely reissue with a new token and preserve attempt history. |

Proposed demo defaults are 30 s lease, 10 active leases per worker, five claims before dead letter, backoff of 1, 2, 4 and 8 seconds. Use virtual time in tests. Queue depth equals available + leased + delayed. Reconcile total accepted against depth, acknowledged, expired under policy and dead-lettered. Consumers must supply idempotency for external effects.

## 12. SDK, inspector and operations UI

### Client responsibilities

Expose connect, query, subscribe, replace, patch, delete, checkpoint, resume, replay, health and graceful close. Rust returns typed errors and bounded streams. TypeScript exposes an async iterator or callback subscription with explicit dispose, recovery state and a stable snapshot store. Generated bindings must share schema fixtures. A disconnected UI cannot display a green live badge simply because a socket reopened.

```typescript
type Position = Readonly<{ generation: string; partition: number; offset: bigint }>
type Delivery = { kind: "every" } | { kind: "latest"; intervalMs: number }
type FeedState = "opening" | "snapshot" | "catching_up" | "live"
               | "stale" | "gap" | "denied" | "closed"
interface LiveDataset<T> {
  getSnapshot(): ReadonlyMap<string, T>
  subscribe(onChange: () => void): () => void
  positions(): readonly Position[]
  state(): FeedState
  close(): Promise<void>
}
```

Use a dedicated worker to validate frames, apply every logical event to the authoritative client reducer, update analytics, maintain offsets and batch changed row IDs. React subscribes to stable snapshots through an external store. Transfer compact arrays where beneficial. Keep row identity stable for unchanged keys. Never serialize the full dataset per update. A background tab may throttle rendering. Report foreground qualification separately and force a freshness check on return.

Client lifecycle rules:

1. Maintain a connection pool by endpoint and principal, and ref-count identical authorized subscriptions. Mount/unmount cycles cannot double-register a feed. Empty reference count cancels work and drops caches according to policy.
2. The worker processes every required event before advancing the cursor. For P01, a UI application is a committed event effect in the browser's authoritative model and analytics, visible to the UI through its committed revision. Socket receipt, decoding and queue insertion do not count. Record the main-thread consumed revision independently.
3. On dseq discontinuity stop the affected epoch, mark stale and recover from the last contiguous applied cursor. Drop exact duplicates with a counter. Reject conflicting duplicates. Bound any out-of-order buffer to 256 items and 100 ms before forced recovery.
4. On policy change cancel old subscriptions and clear affected caches, DOM references, inspector rows and queued deliveries. Open a fresh authorized epoch. Changing selection cannot expose stale results from a previous symbol.
5. Dispose timers, listeners, transferable buffers, worker subscriptions and diagnostic taps on close. Reconnect only if there is a remaining consumer.

### Simulator and data dictionary

Use an independent, seedable generator with a pinned PRNG algorithm, fixed synthetic epoch and logical time derived from event ordinal. Example baseline uses ChaCha8, seed 42, UTC start 2026-01-05T08:00:00Z. Commit first 100 events and digest of first million as reviewed test vectors. Generate the same logical data offline and over the network. Wall-clock pacing, ingest timestamp and transport batch boundaries are excluded from the deterministic digest.

| Field | Encoding and constraints |
|---|---|
| runId, sourceSeq | Unique run and consecutive source ordinal starting at 1. Preserve across transport retries. |
| symbol, eventType | One of configured symbols and TRADE or QUOTE |
| eventTimeNs, ingestTimeNs | Source logical clock and broker UTC clock respectively |
| price, quantity | Decimal strings of positive integers, price scaled by 10,000, quantity in shares |
| currency | ISO currency code, fixed per symbol |
| simulated | Always true in prototype |
| scenario, schemaVersion | Reproducible dataset and schema revision |

Provide configurable seed, rate, symbols, distribution, event mix, bursts, pauses, reset and invalid-input injection. Source pause stops new generation only. Resume continues the same sequence. Reset creates a new run and clears dependent windows explicitly. Default full-feed topic is `market.events`, a stream. A separate `orders` state fixture exercises filtering and snapshots. Latest quotes and tape are derived independently in the UI.

### Windowed analytics

For each selected symbol use valid TRADE events in (T−W, T], using source event time and an explicit advancing evaluation clock T. Quotes never contribute. Track volume, high, low and VWAP = sum(price × quantity) / sum(quantity). Maintain integer numerator and denominator. Round only the displayed result to four decimal places, ties to even. Empty windows show volume zero and unavailable high, low and VWAP. Reject missing mandatory fields and nonpositive quantities. Deduplicate source identities before calculation.

Support 1 s, 10 s and 60 s windows. Track the high-water timestamp and accept corrections up to 2 s late within retained data. Count and label later arrivals as excluded from live analytics, retain event history and offer explicit recomputation where available. Use ordered time buckets or an ordered multiset for late corrections. Expire records even when no eligible trade arrives. Switching windows recomputes from retained data and reports incomplete coverage.

| Event time relative to T | Symbol | Type | Price | Shares | Expected at W = 10 s |
|---|---|---|---:|---:|---|
| −10 s | A | TRADE | 90 | 5 | Lower boundary excluded |
| −9 s | A | TRADE | 100 | 10 | Included |
| −5 s | B | TRADE | 500 | 20 | Other symbol |
| −3 s | A | QUOTE | 200 | 10 | Excluded |
| 0 s | A | TRADE | 103 | 20 | Included |

For A expect 30 shares, high 103, low 100 and VWAP 102.0000. At W = 1 s expect 20 shares at 103.0000. Inject a duplicate of the last trade and expect no change. Move T forward 10 s without new trades and expect an empty 10 s window. Add a distinct late trade at T−1 s to the original fixture with price 99 and 10 shares. Corrected VWAP is 101.2500.

### Inspector and console

The trader inspector taps actual authorized messages before display coalescing. It shows topic, partition, sequence, source and ingest time, key, operation, payload, correlation, previous/current fields and decode errors. Bound the demo ring to 10,000 entries or 16 MiB, evict oldest first. A separately bounded frozen viewport holds at most 100 rows. Pause freezes only that viewport. Continue processing and recording. Resume at latest and show evictions since pause. Distinguish filtered-out, overwritten, invalid, deduplicated, conflated and genuinely missing counts.

The operations console adds topic explorer, SOW query, schema details, client backlogs, resource graphs, record history, replay controls, explain plans, diagnostics and a workload generator available only on explicitly enabled simulated namespaces. Default read-only. Filter and redact exports. Stream large exports off the hot path and audit their scope.

## 13. Security and operations

R1 binds published ports to loopback, uses synthetic data, an allowlist of browser origins and an explicitly enabled development profile. Reject wildcard origins and accidental public exposure. R3 requires TLS and authenticated endpoints outside that profile. Use maintained libraries for TLS and identity verification. Validate issuer, audience, expiry and signature for configured identity tokens. Service principals may use mTLS. Never store private credentials in fixtures, traces, browser logs or repository configuration.

Authorization is deny-by-default by principal, tenant, topic, action, record predicate, field, time range and resource budget. Verify both old and proposed new records for writes. Policy combines server predicate AND client predicate. Prevent hidden fields from influencing unauthorized filters, sort, join, grouping, error details and projections. Check rights again when enqueuing and when draining output after a policy barrier. Remove previously delivered records by authorized key or reset the affected epoch. Already transmitted bytes cannot be recalled. Record the exact revocation boundary.

Administrative changes require an authenticated operation, expected config revision, actor, reason, audit record and redacted diff. Use mutating HTTP verbs for changes. Browser sessions need origin and request-forgery protection. Never accept user-supplied network locations for query execution. Resource-limit filters, exports, diagnostics and decompression. No dynamic native code from clients.

| Endpoint | Contract |
|---|---|
| `GET /health/live` | Process can respond. No dependency checks. |
| `GET /health/ready` | Config valid, required partitions recovered and required durability available. Return 503 and bounded reasons otherwise. |
| `GET /metrics` | Low-cardinality counters, gauges and histograms. Protect outside demo. |
| `GET /admin/v1/topics` | Authorized paged topic summary with generation, offsets, retention floor and storage |
| `GET /admin/v1/subscriptions` | Authorized paged lag, delivery options, plan ID and epoch |
| `POST /admin/v1/explain` | Bounded dry-run plan with no data mutation |
| `POST /admin/v1/config/validate` | Parse, validate and show redacted changes without applying |
| `PUT /admin/v1/config` | Apply expected revision at safe barrier or reject in full |

Log structured component, severity, trace ID, partition, operation, outcome, duration and safe resource identifiers. Avoid per-symbol, client ID or subscription ID metric labels. Provide scoped diagnostics instead. Export counters for all transition stages, lag age, memory by pool, admission failures, WAL sync, active snapshots, replay speed, replication lag, stale views, pending leases, invalid data and unplanned drops. A telemetry outage cannot block commits. Bound telemetry queues and count discarded telemetry separately.

## 14. Capacity and overload

The following are starting caps for the console run. Enforce both item and byte limits where supplied. Apply a process-wide reservation in addition to per-client maxima. Track referenced, retained and actually allocated bytes separately. Include allocator overhead in measured RSS.

| Resource | Proposed cap | On limit |
|---|---|---|
| Ingress per partition | 65,536 commands or 64 MiB | Withhold credits, pause reads, return BUSY before acceptance |
| Egress per connection | 32,768 events or 32 MiB | Pause durable lane at safe cursor or terminate with LAGGED |
| All connection buffers | 512 MiB per process | Reject admission or shed lagging sessions explicitly |
| Volatile history | 120 s or 1 GiB total for demo | Evict oldest eligible entries, advance retention floor |
| Snapshot tail | 64 MiB per reader | Fall back to retained log or invalidate epoch |
| View state | 256 MiB per demo view | Reject plan or mark failed at last complete cut |
| State store | 1 GiB demo primary records plus indexes | Reject new growth with RESOURCE_LIMIT, preserve committed state |
| Worker to UI | 8 outstanding display batches or 8 MiB | Merge dirty keys after application. Force bounded repaint if needed |
| Inspector | 10,000 rows or 16 MiB | Evict oldest and report exact omissions |

Never interpret a subscription filter as packet loss. Never treat coalescing as successful processing of an event that was discarded before the required application stage. Keep an independent control reserve for disconnect/error messages. If the reserve cannot flush, terminate the connection. Client must treat an unclean close as uncertain delivery.

### Deployment contract

Provide Compose services `broker`, `simulator` and `web` plus optional `bench`, `metrics` and `archive` profiles. Host opens the web app on 127.0.0.1:8080. Proxy WebSocket traffic to broker port 9000 or use an explicit origin allowlist. Bind admin port 9100 locally. Use named volumes for durable data. Provide health checks, bounded logs, non-root execution, per-service CPU and memory budgets, pinned images and graceful SIGTERM behavior. No cloud credentials required.

```bash
docker compose config --quiet
docker compose up --build --wait
docker compose --profile bench run --rm bench verify --profile smoke
docker compose down
```

These are required future interfaces. Document reset separately with an explicit disposable-volume guard. Normal stop must preserve persistent data. On shutdown disable readiness, stop admitting writes, drain or reject pending work, synchronize promised durable receipts, persist checkpoints where useful and close connections with recoverable cursors. Time out after 30 s and report remaining work. Recovery must work without a clean shutdown.

## 15. Replication and distributed operation

R4 uses a maintained consensus implementation for metadata and replicated partitions. Select it through an ADR covering persistence, membership changes, snapshot install, compatibility and fault testing. Do not write a new consensus algorithm. Use three voting members on independent hosts for qualification. A three-container laptop demonstration is functional evidence only.

- Metadata owns topic generations, partition placement, schema revisions, voter configuration, policy epochs and routing versions. Each partition has one fenced leader. Multiple nodes can lead different partitions. Send writes to the current leader. A stale route returns NOT_LEADER with an authorized hint.
- Commit a replicated command only when the consensus engine has committed it under the current membership and required storage is synchronized. Apply committed entries in log order. Map consensus positions to application offsets explicitly so elections and configuration entries cannot manufacture missing events.
- On election retain the committed prefix, discard conflicting uncommitted suffixes and restore deduplication before retry acceptance. A minority partition must refuse authoritative writes and strong reads. Expose stale follower reads only on explicit request with observed watermark and age.
- Move a partition by adding a learner, transferring a verified snapshot, catching up the suffix, changing membership through the consensus library and fencing old ownership. Resume interrupted transfers idempotently or discard them. Never activate an unverified snapshot.
- A subscription gateway holds independent applied cursors for every partition. On ownership change reconnect to the current leader and replay missing outcomes. No duplicate client effects. Alert on lag, leadership churn, under-replication, failed snapshot installation and disk pressure.
- For topic/global order, assign a sequence before fan-out through one ordered group and deliver only through the minimum safe processed watermark. Include filtered and aborted positions in progress. Fail closed when the sequence service loses quorum. Measure head-of-line delay separately. Cross-region federation is asynchronous and requires explicit RPO, source authority and conflict policy. No simultaneous uncoordinated writers to the same key.

## 16. Verification matrix

Every row is a required automated or documented operator test at its named phase. In each case retain input, expected oracle output, observed output, environment and evidence path. Any unexplained discrepancy fails the gate. Tests must be independently runnable by ID. Use a fake clock for unit semantics and real clocks for capacity tests.

| ID | Phase | Procedure | Pass condition |
|---|---|---|---|
| V01 | F1 | Fresh checkout, no credentials or previous volumes, start Compose twice and inspect ports, service limits and health. | First run builds all required services. Warm start ready within 60 s on reference host. Host browser connects. No public binds or hidden dependencies. |
| V02 | F0 | Two independent generator runs with identical seed and one changed seed. Compare first million logical records and first 100 golden rows. | Identical canonical digests for same seed, changed digest for different seed, contiguous unique source IDs. |
| V03 | F1 | Send 100,000 events to two full subscribers, one filtered subscriber and one unsubscribed session. Fragment input and vary frame batches. | Exact ordered IDs per oracle. Zero post-END frames, no cross-session mutations. |
| V04 | F2 | Generate 1,000,000 mixed replacements, deletes, conditional writes and expirations across 10,000 keys. | Reference state and event digest match after every 10,000 operations. Stale timer never removes newer record. |
| V05 | F2 | Evaluate 10,000 generated expressions against 1,000 rows containing nulls, missing fields, escaped strings and boundary numeric values. | Exact reference matches, no parser panic. Invalid expression returns bounded location. Repeat with indexes in F5. |
| V06 | F2 | Pin 100,000 rows, hold snapshot after first batch, then perform 20,000 insert/update/delete operations before release. Repeat at 100 deterministic cut positions. | Snapshot exactly equals cut. Each subsequent eligible transition occurs once in order. Final digest equals oracle. No partial successful snapshot. |
| V07 | F2 | Create outside filter, enter, remain, exit, re-enter, expire. Repeat with delete and partition-local key reuse. | Outputs none, full, update, remove, full, remove. No stale row or unauthorized payload. |
| V08 | F3 | Disconnect at applied offset 40, resume through 100 with retention starting at 41 then 42. Inject duplicate, conflicting duplicate and out-of-order frames separately. | First run applies 60 missing events once, second reports missing 41. Conflicts stop progress. No inflated analytics. |
| V09 | F3 | Stop publisher for 6 s while link heartbeats continue, then separately stop heartbeats. Reconnect to a new volatile generation. | Feed marked stale after configured 3 s plus ≤500 ms observation delay. Link suspect by 6.5 s without heartbeat. Generation change forces recovery. |
| V10 | F3 | Reject a malformed required field between valid events. Force queue overflow using a 16-item queue and an unread socket. | One schema rejection, no invalid state mutation, next valid event applies. Queue never exceeds either bound. Healthy client stays current. |
| V11 | F3 | Ring capacity 100, 1,000 matching small records, freeze after record 50. Apply a separate filter selecting even IDs. | Frozen view unchanged, underlying ring ends at 901–1000, 900 evictions. Filtered run retains 802–1000 even IDs, 400 evictions and 500 exclusions. Verify actual payloads. |
| V12 | F3 | Execute section 12 window fixtures, switch symbols and windows, pause inspector and test tenfold row growth. | Exact fixture values, no leakage, missing and zero cases handled. Rendered grid rows ≤ visible + 2 × configured overscan + documented pinned rows. |
| V13 | F4 | Patch base 42 when client holds 41. Apply concurrent replacement during fetch. Test SET null, UNSET, overflow and conditional conflict. | No patch against wrong base, eventual exact authorized row. Invalid multi-op patch changes no fields. |
| V14 | F4 | Virtual clock, 50 ms flush, 1,000 updates to one visible key in one interval. Repeat unseen enter/exit and visible delete/recreate. | One latest output with correct baseline, 999 collapsed. Unseen transient emits zero. Recreated row is full. Every-event control receives all 1,000. |
| V15 | F5 | Decode golden frames in Rust and TS. Split at every byte, concatenate frames and fuzz lengths, flags, extensions and compression. | Identical values including integers above 2^53, bounded errors and no panic, hang or unbounded allocation. |
| V16 | F5 | Add and drop indexes during updates. Query tied sort fields across pages, expire page token, test filter modification. | Same results as pinned scan, unique rows across pages, explicit expiry, no stale epoch commits. |
| V17 | F6 | Inject crashes before/after append, sync, state publication, receipt, checkpoint rename and segment rotation. At least 100 seeded runs across these boundaries. | Every acknowledged durable write survives exactly once in logical state. Retried unknown outcome never duplicates. Recovery matches valid committed prefix. |
| V18 | F6 | Inject short writes, ENOSPC, sync failure, torn active tail, bad interior checksum and invalid newest snapshot. | No false durable ACK. Interior damage quarantined. Safe fallback only when validated logs cover missing suffix. |
| V19 | F7 | Query states at 100 historical cuts, replay at 1×, 10× and unthrottled, pause/seek, delete local data in isolated restore fixture. | Exact event order and state at every cut. Timing within ±5% for 30 s paced tests with adequate capacity. Verified backup restores declared cut. |
| V20 | F8 | Run 100,000 source changes with corrections, group changes, missing references, right deletes and one key with 10,000 dependents. | Exact full recomputation at each 1,000-event barrier, no mixed currencies, completed watermark never ahead of results. |
| V21 | F9 | 1,000 items, three consumers, kill a holder, issue stale ACK, exhaust five attempts for one item and restart mid-lease. | No simultaneous valid leases, stale ACK rejected, exactly one designated dead letter, all counts reconcile. |
| V22 | F9 | Two tenants, restricted columns and rows, historical queries, unauthorized sort, join, export and policy revocation with queued data. | Zero prohibited fields, keys, derived counts or payloads after effective barrier. Denial and administrative audit present. |
| V23 | F10 | Three voters, 30 forced leadership changes under continuous writes, isolate a minority, migrate one partition and interrupt snapshot installation. | No lost quorum receipts or divergent committed state. Minority accepts zero authoritative writes. Restore majority service within 10 s for ≥29/30 single-leader failures under declared LAN conditions. |
| V24 | F11 | Upgrade from previous supported release, restore backup on clean hosts, attempt incompatible downgrade, run 72 h soak. | Supported upgrade preserves digest. Unsafe downgrade refused. Recovery runbook succeeds. P07 passes. |

### Invariants enforced continuously

- A committed offset applies at most once to each materialized consumer. Transport retries may duplicate delivery.
- A state snapshot at C followed by the qualifying suffix produces the same result as an independent scan at the final cut.
- A visible row after a completed cut satisfies the active filter and authorization epoch. A missing required contribution cannot be hidden by matching final state.
- An acknowledgment never exceeds achieved durability. Cursor advancement never outruns application. Unauthorized data cannot enter the UI or logs.
- Resource exhaustion causes bounded, observable behavior. Every omitted event belongs to exactly one classified reason at its stage.
- A disabled option must return UNSUPPORTED, never a simulated successful result.

## 17. Performance qualification

### Frozen reference profile

Use the development PC with i9-13900KF, 32 GB RAM and local NVMe as the proposed reference. Capture actual CPU topology, power mode, OS, WSL2/kernel if present, Docker version, browser build, display refresh, foreground status, commit, image digests, lockfile hashes, effective limits, dataset digest and configuration. A different machine produces a separately labeled profile. Run native Linux broker comparisons separately. Never compare a local VM run against native results without labeling the difference.

| Parameter | P01 default |
|---|---|
| Services | Simulator 2 vCPU / 1 GiB, broker 6 vCPU / 4 GiB, web 1 vCPU / 512 MiB, bench 2 vCPU / 1 GiB |
| Browser | One foreground Chromium desktop at 2560×1440, 60 Hz, 100% scaling, inspector open, market grid, tape and windowed analytics active |
| Input | One full-feed stream, 1,000 symbols, 80% quotes and 20% trades, 50% of events on 20 hot symbols, deterministic seed 42 |
| Encoding | JSON, uncompressed, target 512 bytes/event including defined padding, exclude framing. Report actual min/median/p99/max. |
| Pacing | Open loop 10,200 logical events/s for headroom. Also run exactly 10,000/s as a boundary diagnostic. No producer throttling in response to client lag. |
| Batching | Up to 128 logical events or 2 ms, whichever occurs first. No upstream conflation, no sampling of required events. |
| Schedule | 30 s warm-up, 300 s measurement, 10 s continued traffic, then bounded drain. Three independent measured repetitions. |
| UI actions | Automate 300 interactions per repetition across sorting, linking, filtering, scrolling, changing windows and inspector pause. Keep full-feed processing active. |

### P01 — mandatory console acceptance

| ID | Phase | Gate |
|---|---|---|
| P01 | F3 | Concurrent broker and browser throughput with complete identity reconciliation |

1. Before load, verify the simulator and accounting oracle can independently sustain ≥2× offered rate. Allocate run-scoped sequence bitsets outside broker logic. Keep exact per-stage unique counts and duplicate counts. Validate sampled payloads plus a canonical rolling digest over the full cohort.
2. Establish one common interval [t0,t1) with a controller. Estimate per-process clock offsets using repeated round trips before and after the run. Capture maximum uncertainty and drift. Reject unsynchronized one-way claims. For the console test require estimated error ≤2 ms and conservatively exclude ambiguous completions at boundaries from rate passes. Record browser monotonic clocks and server monotonic clocks separately.
3. Count unique committed publications and unique browser reducer applications **by their completion times inside the same interval**. Each count divided by 300 must be ≥10,000/s. At 10,200/s the generated cohort is 3,060,000 events. The exactly 10,000/s diagnostic has 3,000,000. A later drain cannot increase either measured throughput number.
4. Separately reconcile every ID generated inside the interval through commit and UI application, including the permitted tail. Require zero missing valid IDs, zero duplicate effects, zero unplanned rejection, zero hidden upstream coalescing and identical final analytics after a named barrier. Do not use matching counts alone.
5. Capture one-second samples and event latency histograms. For every rolling 10 s require application rate ≥9,900/s, no more than 5,100 pending events and oldest pending age ≤500 ms. End backlog cannot exceed start by more than 1,020 events. All cohort events must apply within 2 s of interval end while traffic continues.
6. Proposed budgets for every repetition are source-to-application p99 ≤100 ms, visible update age p99 ≤250 ms, interaction-to-next-visible-result p95 ≤100 ms and p99 ≤250 ms. Use ≥300 interactions and ≥3,000 visible samples. Record input, commit and next painted frame via browser tracing or a documented paint proxy. Do not count worker completion as paint.
7. Initial compressed application JS ≤2 MiB, cold usable layout ≤5 s over local loopback on five cold trials, aggregate browser process RSS ≤2 GiB, broker RSS ≤3.5 GiB. Report baseline and peaks. Compare post-plateau one-minute memory medians, allowing ≤10% growth after configured history and caches fill. If no plateau exists, extend the run and report inconclusive until bounded.
8. All three repetitions must pass individually. Publish failures and raw traces. A quiet browser, headless reducer, isolated broker load test or reduced symbol set is diagnostic evidence only.

### Additional mandatory workload gates

| ID | Phase | Test and pass rule |
|---|---|---|
| P02 | F3 | Three 30,000/s bursts of 5 s separated by 60 s at baseline. No missing valid event or duplicate effect. Return to ≤500 ms oldest age within 10 s after each burst. Run intentional overflow separately under V10. |
| P03 | F3 | Disconnect UI for 10 s at 10,200/s with full retention. Continue input. Recover all 102,000 missed events plus live tail within 20 s of reconnect. Repeat beyond retention and verify visible gap. |
| P04 | F5 | Load 100,000 state rows, open 10 snapshots under 10,000 updates/s. Require exact cuts, p95 first batch ≤500 ms, all complete ≤10 s and no healthy full-feed interruption. |
| P05 | F6 | Restore 1M records plus 100,000 tail mutations on the declared NVMe host. Ready ≤30 s, exact digest and zero lost durable ACKs. Measure sync p50/p99/p99.9. |
| P06 | F8 | One 10,000/s input, 100 groups, five identical subscribers, two bounded ad hoc scans. View lag p99 ≤500 ms. Every barrier matches reference and no unbounded scan stalls ingestion. |
| P07 | F11 | 72 h at 10,000/s with bounded retention, daily checkpoint/rotation and reconnect drills. Zero unexplained discrepancy, no unplanned restarts, last six-hour median RSS ≤110% of first stable six-hour median. Reconcile in rolling ID windows to bound harness memory. |

### Capacity research, separate from release gates

These are aspirational, independent experiments. Publish a measured ceiling with every feature and guarantee enabled for that case. Missing a research goal does not permit relabeling the test or weakening correctness.

| Experiment | Initial objective | Stretch | Required workload details |
|---|---:|---:|---|
| B01 simple pub/sub | 1M/s | 10M/s | 128 B payload, 1:1 native clients, no disk, no filters |
| B02 fan-out | Characterize | Characterize | 1:100, report input and aggregate deliveries, network saturation |
| B03 many publishers | Characterize | Characterize | 100 publishers and 100 subscribers, per-producer order |
| B04 keyed updates | 500k/s | 5M/s | 10M keys, 256 B rows, uniform and hot-key runs |
| B05 filtering | 250k/s | 2M/s | 100k subscriptions, document predicate complexity, selectivity and fan-out |
| B06 deltas | Characterize | Characterize | 1 KiB row, two changed fields, CPU and bandwidth per delivered change |
| B07 snapshot | Characterize | Characterize | 1M rows while writes continue, time to first and last row |
| B08 conflation | 1M input/s | Characterize | 10k keys, 50 ms, verify latest visible row independently |
| B09 durable | 100k/s | 1M/s | 256 B, grouped local sync, flush interval and crash verification |
| B10 replay | ≥2× live | Characterize | Catch up while ingesting, compare history order |
| B11 aggregation | Characterize | Characterize | 10k groups with retractions |
| B12 join | Characterize | Characterize | Report dependency distribution, hottest key and watermark lag |
| B13–B16 | Run V10, V17, P01 and P07 | 100k/s browser experiment | Isolate slow clients, restart, integrated browser and endurance |

Additional independent objectives are 10k then 100k connections, 100k then 1M subscriptions, and 10M then 100M resident state rows on appropriately sized machines. Simple route processing targets are p99 ≤50 µs then ≤10 µs and p99.9 ≤200 µs then ≤50 µs at 50% of measured sustainable capacity. Measure from admission after complete frame to output enqueue, including internal queue wait. Exclude network and synchronous durability only in the explicitly volatile experiment.

The reference broker comparisons use the mandatory independent qualification harness in section 24. Native CI and the demo must remain usable without reference broker. Missing comparative evidence blocks R5.

## 18. Engineering workflow and evidence

### Team contracts

| Role | Primary responsibility | Required handoff |
|---|---|---|
| Codex | Rust core, protocol, storage, conformance, CI and integration | Versioned contract, fixtures, failure semantics, measured builds |
| Google Antigravity | TypeScript adapter, worker, console panels, inspector and accessible console | UI fixtures, interaction tests, screenshots, browser traces and footprint |
| Grok Build | Independent architecture, failure-mode, oracle and benchmark review | Findings tied to IDs with severity, reproduction, expected result and retest |
| Owner | Scope, licensing, risk, deployment and release decisions | Recorded decisions and accepted deviations |

These are proposed responsibilities. Any coding agent can execute a ticket. Do not assume access to another agent or claim independent review when one person performed both tasks. Keep the runnable build independent of assistant subscriptions. Maintain a private integration branch and short-lived ticket branches. Use separate worktrees for concurrent sessions. Assign one editor for shared schemas, workspace manifests and lockfiles per integration window. No direct pushes to protected branches, publication, external deployments or production credentials.

### Repository contract

Maintain `AGENTS.md`, `docs/decisions/`, `spec/v1/`, `fixtures/`, `tests/conformance/`, `bench/profiles/`, `docs/runbooks/` and `docs/traceability.csv`. The traceability file maps requirement, phase, implementation, test ID, evidence, owner and status. Record deferred features with a reason. Never mark a gate passed using a stub.

Every PR includes scope and exclusions, behavioral examples, migration impact, test commands, observed evidence, risks and rollback. Require reproducible actions for formatting, linting, unit tests, integration tests, conformance, fuzz smoke, dependency license/advisory inventory and Docker smoke. Pin external CI actions. Run performance qualification on a controlled host. Shared CI can only detect gross regressions. Require a dedicated review for unsafe Rust with documented invariants and Miri or equivalent targeted evidence.

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
cargo run --locked -p flux-xtask -- verify --id V06
cargo run --locked -p flux-xtask -- bench --profile P01
```

Implement these interfaces progressively. Missing tests must return a nonzero status with the unsupported phase. The xtask runner orchestrates Compose for prototype acceptance and the host browser for P01. Include equivalent pinned frontend typecheck, lint and test commands in the root README. Keep core tests offline after installation.

### Evidence bundle

Each run writes a unique directory containing manifest, source revision and dirty flag, profile hash, host description, versions, config with secrets removed, expected and observed counts, lag time series, raw latency histograms, resource traces, fixture digests, mismatch samples and verdict. Use PASS, FAIL, BLOCKED or NOT_RUN. Record the first divergent offset with enough synthetic context to reproduce. A missing metric is BLOCKED. Persist raw artifacts outside source control with checksummed links from the PR.

```json
{"id":"P01","status":"NOT_RUN","commit":null,"profileHash":null,"seed":42,"durationSeconds":300,"publicationRate":null,"uiApplyRate":null,"missing":null,"duplicateEffects":null,"evidence":[]}
```

Property tests use stored failing seeds and minimized traces. Model-check ownership and cancellation races on small state spaces. Fuzz untrusted framing, filter parsing, patch operations and log decoding. Run each parser target for at least 30 minutes before a release and archive the corpus. Nightly runs exercise disconnects, cancellation, faults and allocation limits. No known unexplained panic, silent loss, authorization leak or corruption may be waived by a performance improvement.

### Completeness policy for all phases

Every public command and option needs a success, invalid-input, authorization and relevant interruption test. Every state transition needs a positive and forbidden edge case. Require 100% traceability from mandatory requirements to executed tests at release, at least 90% line coverage for native Rust and TypeScript domain logic separately and at least 95% for sequencing, deduplication, recovery and authorization. Report exclusions and generated code separately. Mutation-test the transition table, parser limits, retention comparisons, acknowledgment levels and policy decisions. At least 90% of non-equivalent mutants must be killed and all surviving critical mutants reviewed. Coverage alone never satisfies a behavioral gate.

The mandatory native test set must run from the standalone checkout without reference broker. Keep PR checks fast, run seeded differential and fault suites nightly, and require the complete release matrix including browser, security, restore, soak and live reference evidence on the release candidate. Quarantined or flaky mandatory checks block qualification. Record every supported OS, CPU architecture, browser, transport and storage profile. Do not claim an untested configuration.

## 19. Implementation plan

Use dependency gates as the scheduling authority. The 18-month outline is a planning assumption for a small experienced team, with an aggressive four-week prototype attempt. It is not a delivery commitment. If a gate fails, continue independent work behind disabled capabilities and keep the failed release unqualified.

| Phase | Planning window | Depends on | Primary deliverable | Required exit |
|---|---|---|---|---|
| F0 | Days 1–3 | None | Contract, oracle, deterministic data | V02, hand-worked trace, offline CI |
| F1 | Days 4–7 | F0 | Connected stream and inspector skeleton | V01, V03 |
| F2 | Days 8–14 | F1 | Keyed state and snapshot subscription | V04–V07 |
| F3 | Days 15–28 | F2 | Integrated console and volatile replay | V08–V12, P01–P03, U01–U05, R1 |
| F4 | Month 2 | F3 | Versioned patches and controlled delivery | V13–V14, P01 rerun |
| F5 | Months 3–4 | F4 | Indexed plans, binary protocol, parallel ownership | V05, V15–V16, P04, B01–B08 baseline |
| F6 | Month 5 | F5 | WAL, local durability and snapshots | V17–V18, P05, B09 |
| F7 | Month 6 | F6 | Time travel, replay controls and restore | V19, B10, R2 |
| F8 | Months 7–9 | F7 | Continuous views, joins and analytics | V20, P06, B11–B12 |
| F9 | Months 10–12 | F8 | Durable queues, hardened service and operational console | V21–V22, earlier gates under restricted identities, R3 |
| F10 | Months 13–15 | F9 | Consensus and online migration | V23, fault report, recovery drill |
| F11 | Months 16–18 | F10 | Upgrade, packaging and native qualification | V24, P07, U01–U07, native suite, R4 |
| F12 | Evidence-driven, starts with F0 inventory | F11 for final sign-off | reference broker qualification and remediation | C01–C07, G01–G06, U08, R5 |

### Ticket breakdown

Each ticket ends in a runnable artifact or test. Within a phase execute in numbered order unless a stable interface makes independent work possible. For each phase retain the previous release's data compatibility or provide an explicit tested migration. Do not enable a feature simply because its crate compiles.

**F0 · Establish the contract**

- F0.1 Start the C01 inventory and contract tests. Create a minimal Cargo workspace with types, oracle, generator and verification runner. Pin tools, record license decision status and add CI. A clean checkout runs tests without network services.
- F0.2 Freeze v1 JSON schemas, op registry, key encoding, error catalogue and stream/state distinction. Check in accepted and rejected JSONL fixtures. Codegen must reproduce cleanly.
- F0.3 Implement a pure map model with a fake clock, deterministic generator and independently reviewed expected traces. Validate V02. Leave runtime, indexes and performance optimization outside this phase.

**F1 · Connect one publisher and two consumers**

- F1.1 Add bounded WebSocket ingress, validation, session negotiation, one writer per connection, health and shutdown. Implement the minimum equality predicate for V03.
- F1.2 Provide simulator and TypeScript client consuming golden frames. Render a bounded raw event panel with obvious simulated status and a source pause control.
- F1.3 Add Compose, loopback defaults, CI smoke, throughput counters and basic observer isolation. Demonstrate two independent subscribers. Roll back by disabling the listener and reverting the image.

**F2 · Maintain correct current state**

- F2.1 Introduce keyed owner state, checked mutations, versions, deletion, TTL and reference comparisons. Run V04 before enabling filters on updates.
- F2.2 Implement full R1 grammar, transition matching and OOF reasons. Publish the worked working-order trace. Run V05 and V07.
- F2.3 Pin roots, stage SDK snapshot epochs, enforce tail budgets and cancellation. Inject writes at deterministic cut points. Do not expose live snapshot mode until V06 passes.

**F3 · Qualify the standalone console**

- F3.1 Implement volatile log, resume cursors, heartbeats, generation invalidation and recovery status. Fault-inject duplicate, expired and missing messages.
- F3.2 Deliver the worker-backed external store, linked tape, grid, selectable window analytics, inspector and bounded display queue. Demonstrate controls under load. Ship the embedded UI and seeded standalone demo in section 23.
- F3.3 Implement independent ID reconciliation, clock uncertainty reporting, foreground UI automation and burst profiles. Run V08–V12 and P01–P03. Publish the full evidence package. Failure to sustain the rate blocks R1. Do not turn on pre-application conflation to pass it.

**F4 · Reduce bandwidth safely**

- F4.1 Add compare-and-set, patch validation, record repair and versioned TS reducers. Test reentry after deletion.
- F4.2 Add latest-only subscriptions and virtual-clock flush tests. Prove every-event and conflated consumers can share the same publisher independently. Fall back to full state on version uncertainty.

**F5 · Scale a single machine**

- F5.1 Add candidate indexes, range plans, stable pagination, plan diagnostics and online rebuilding. Use oracle differential tests. Retain a full-scan switch.
- F5.2 Add binary framing, Rust client and independent TS decoder. Keep WebSocket JSON mandatory. Add codec capability negotiation and cross-language fixtures.
- F5.3 Distribute logical partitions across workers. Introduce per-partition vectors, fairness tests and a dedicated ordered group prototype only if required. Benchmark against the one-worker baseline and retain the simpler path until gains are measured.

**F6 · Make acknowledgment durable**

- F6.1 Freeze log vectors, version and migration rules. Implement group commit and barrier-based state publication. Add crash failpoints at every boundary.
- F6.2 Persist producer outcomes, checkpoint and rotate. Restore in a separate process. Verify all acknowledged mutations with an external ledger.
- F6.3 Exercise disk failure and corruption, write recovery runbook, measure startup and sync latency. Fallback is read-only recovery or a compatible previous binary. Never downgrade durable topics to volatile.

**F7 · Historical investigations**

- F7.1 Add timestamp seek, replay speed, pause, single-step, synchronized cut and per-key history. Explicitly label independent topic timelines.
- F7.2 Add checkpoint reconstruction, backup/restore, retention-floor diagnostics and CLI. Test isolated empty-volume recovery. Freeze R2 supported formats and issue an operator guide.

**F8 · Derived datasets**

- F8.1 Add shared incremental groups with retractions and checked arithmetic. Cross-check against independent scans after every barrier.
- F8.2 Add a unique-key left join and reverse maps. Implement chunked fan-out, lag indicators, view revision switch and deterministic rebuild.
- F8.3 Add bounded ad hoc analytics, explain plans, cancellation and read-only SQL over authorized snapshots. Disable exploratory workers independently if they affect ingestion.

**F9 · Multi-user and work distribution**

- F9.1 Integrate identity, topic and field policy, authorization epochs and redacted audits. Verify browser, replay, diagnostics, views and exports. Keep external listeners off until V22.
- F9.2 Implement durable leases, retry and dead-letter state. Validate consumer death, stale tokens, restart and exact reconciliation.
- F9.3 Finish topic explorer, lifecycle inspector, subscription debugger and resource dashboards. Deliver hardened profiles, alert guide and security review. Keep experimental plugins disabled.

**F10 · Resilience**

- F10.1 Choose consensus library, design metadata and generation migrations, and build a deterministic transport fault harness.
- F10.2 Implement three-node partition ownership, leader fencing, resumable snapshot installation, reconnect and retry. Run V23 before enabling automated failover.
- F10.3 Exercise membership changes, disk pressure, delayed clients and replication lag. Roll back through supported membership changes or a verified backup. Never promote an arbitrary stale copy.

**F11 · Qualification**

- F11.1 Complete upgrade/downgrade checks, long-run testing, independent trace audit and operational recovery rehearsal. Measure remaining capacity targets under frozen profiles.
- F11.2 Package binaries, container images, software bill of materials, compatibility table, known limitations, benchmark evidence and signed-off runbooks. Record release blockers and remaining owner decisions.

### Beyond the baseline

Java, Python and C++ SDKs must reuse the same wire suite before being described as supported. Shared memory requires bounded ownership and peer-death recovery. Embedded use must preserve the same state semantics. Protobuf, Arrow delivery, object archives, geographic federation and sandboxed WASM functions each require an ADR, threat review as applicable, resource caps and independent conformance. Do not place extensions on the R1 critical path. Any feature present in the reference broker reference inventory remains mandatory for the corresponding R5 parity claim, regardless of earlier staging.

## 20. Release checklist and incident drills

- [ ] Record exact supported topic, command, transport and durability combinations. Unsupported combinations fail explicitly.
- [ ] Reproduce startup from a clean checkout, validate health checks, stop without removing data and recover the last supported fixture.
- [ ] Run all gates through the intended release on the integrated commit. Attach deviations and reviewed evidence. Avoid performance claims on simulated data without the workload manifest.
- [ ] Drill stalled consumer, expired cursor, disk full, invalid configuration and corrupt checkpoint. At R4 also drill minority isolation and leader replacement.
- [ ] Verify policy denial, credential-free logs, dependencies, notices and restricted administration. Document the development profile's limits.
- [ ] Publish operator instructions within the private repository for installation, capacity, retention, backup, restore, upgrade and rollback. No public release without owner decision.

| Symptom | First observation | Safe recovery | Evidence of resolution |
|---|---|---|---|
| UI stale with healthy socket | Source counter, progress watermark, worker lag and last paint | Resume from applied cursor or invalidate and take a new snapshot | Fresh revision, reconciled IDs, complete windows or explicit gap |
| Broker memory rising | Queue bytes, outstanding pins, state cardinality and client lag | Cancel expired readers, detach laggards, reject growth | Pool accounting and RSS stabilize without silent loss |
| Sync errors | Last durable offset and device error | Fence writes, preserve originals, validate replica or restore copy | Digest and receipt ledger reconcile before readiness |
| Slow derived view | Source offsets, dependency fan-out and scan concurrency | Pause optional queries, rebuild shadow view | Same-cut recomputation passes |
| No quorum | Current membership, peer reachability and term | Restore connectivity or follow reviewed disaster recovery | One valid leader, monotone committed prefix, no lost receipts |

## 21. First assignment

> Implement F0 only. Read repository instructions and this specification. Preserve existing code and record any conflicts. Create a private-repository-ready Rust workspace, deterministic synthetic generator, independent sequential oracle, v1 schemas, error registry, trace fixtures, test runner and CI. Work offline after dependencies are installed. Start with one state topic and one stream. Implement the hand-worked trace below, the initial C01 inventory, a fail-closed comparison report and V02. Report changed files, exact commands, observed outcomes, fixture digests, unresolved decisions and the next unblocked ticket. Do not add networking, a production matcher, persistence, clustering or performance claims in this assignment. If an external prerequisite is missing, complete all independent local work and mark only the affected checks blocked.

### Hand-worked acceptance trace for F0

Begin with empty partition 0 and subscribe at cut 2 to `/region = 'EMEA' AND /status = 'WORKING'`. Capture the snapshot, hold transmission and commit offsets 3–7 before releasing it. Here each replace is a complete row. The requested columns are key and filled quantity.

| Offset | Key | Region | Status or action | Filled | Expected output |
|---:|---|---|---|---:|---|
| 1 | A | EMEA | WORKING | 0 | Snapshot A, version 1 |
| 2 | B | AMER | WORKING | 0 | Absent from snapshot |
| 3 | A | EMEA | WORKING | 10 | UPSERT A, version 3 |
| 4 | B | EMEA | WORKING | 5 | UPSERT B, version 4 |
| 5 | A | EMEA | FILLED | 20 | REMOVE A, FILTER_EXIT |
| 6 | B | — | DELETE | — | REMOVE B, DELETE |
| 7 | A | EMEA | WORKING | 25 | Full UPSERT A, version 7 |

Expected final visible map contains only A with filled 25. The snapshot contains exactly one row. The suffix contains exactly five data transitions. Resuming from applied offset 4 with the matching materialized state reproduces exactly offsets 5, 6 and 7. Repeating offset 7 after a lost receipt has no second application effect. An invalid replacement at the next step must leave the cut at 7.

## 22. Design references

The independent protocol and numerical budgets above are project proposals. The following vendor references explain the semantics that motivated comparable capabilities. They do not define Flux wire compatibility.

- State of the World
- Atomic query and subscribe
- Out-of-focus notifications
- Conflated subscriptions
- Message ordering
- Transaction log and bookmarks
- Aggregation
- Replication
- Measuring performance
- [Tokio bounded channels](https://docs.rs/tokio/latest/tokio/sync/mpsc/fn.channel.html)

## 23. Standalone product and seeded demo

This section is normative for all releases. Package the UI, demo data generator, schemas, local documentation, diagnostics and smoke verification in the project itself. The installation must function with outbound network access disabled once release artifacts are obtained. Do not fetch fonts, JavaScript, data, telemetry or sample credentials at runtime. Use pinned, vendored release assets. Provide a source archive, dependency checksums, an offline build bundle for supported targets and a documented native Linux binary alongside Compose.

### Required operator commands

```bash
flux-server demo --seed 42 --profile showcase --listen 127.0.0.1:8080
flux-server demo verify --seed 42 --profile showcase
flux-server serve --config ./flux.toml
docker compose --profile demo up --build --wait
```

The binary's demo mode hosts same-origin UI assets and starts a supervised generator connected through the ordinary published interface. It must work without Docker, Node.js, Git, reference broker or any companion project installed. The Compose profile runs equivalent components inside Docker using the same scenario manifest. Do not start two generators. Serve mode must never seed or mutate data by default. Demo files live beneath a marked demo-only directory. Reset refuses symlinks, non-demo storage, active production paths or unrecognized ownership. A demo reset creates a new isolated generation. Production assets cannot expose demo control routes.

### Scenario manifests

Each scenario defines ID, version, schema hash, namespace, seed, generator version, logical clock, phase lengths, rate, resource caps, expected canonical result hashes and verification commands. Provide immutable fixtures as well as generated traffic. Changing fixture values requires an independently computed expected result and a reviewed manifest revision. Use synthetic symbols and fictional entities.

| Scenario | Deterministic inputs | Operator experience and oracle |
|---|---|---|
| Showcase | Seed 42, 1,000 instruments, 20 desks, 10 currencies, 50,000 keyed orders, 100,000 historical events | Boot to a populated topic tree with no user configuration. Spread orders evenly by desk and instrument using ordinal modulo counts. Assign WORKING to even IDs, FILLED to odd. Verify 25,000 working rows at the seed barrier before live playback. |
| Inventory | 100 warehouses × 100 SKUs, quantity 10 per key | 10,000 rows and 100,000 units. Transfer three units between two keys, verify 7 and 13 and the original total after both commits. No finance-specific code required. |
| Filter and delta | Exact seven mutations in section 21 | Step through membership, payload diff, versions and removals. Display predicted and observed results. |
| Catch-up | Apply 1–40, disconnect, publish through 100, repeat with two different floors | Show recovered 41–100 and separately the unavailable offset 41. |
| Join and replay | 100 securities, 10,000 orders, 100 orders per security | Changing one security affects exactly 100 rows. Seek before and after change, compare digest and resume aggregate. |
| Work queue | V21 fixture, three simulated workers | Pause a worker, watch lease expiry, redelivery, dead letter and ledger reconciliation. |
| Stress | Frozen P01 plus selectable P02 and P03 | Live processor, client, lag, memory and delivery charts with reproducible result export. |
| Failure lab | Isolated disposable Compose volumes and three nodes | Opt-in restart, minority isolation and recovery. Require explicit scope confirmation. Never offer arbitrary command execution. |

F1 serves a basic embedded console. F3 must pass U01–U05. R1 ships showcase, inventory, filter without deltas, catch-up and stress. Add delta in F4, joined replay in F8, queues in F9 and failure lab in F10. Preload the first 100,000 showcase events through public writes into retained history before the seed barrier. After verification default to 1,000 events/s. Support play, pause, single step, rewind by reset and deterministic replay, 0.25×, 1×, 10× and maximum speed. Logical time freezes on pause. Clock-based leases in demo use injected simulation time, while connection liveness uses real time. Verify mode holds at each expected barrier, prints actual and expected counts/digests and exits nonzero on the first discrepancy. Clearly distinguish simulated measurements from saved real benchmark results.

### First-party UI specification

Design an original dense operations console. Use a persistent environment/namespace header, topic navigation, central virtualized work surface and resizable detail view. Display server generation, connection state, simulated banner, freshness and active time range. Default to a dark palette with accessible contrast. Provide keyboard navigation, focus restoration, labeled controls, visible units, copyable identities, UTC/local time toggle and non-color status cues. Support 1440×900 and 2560×1440 with no inaccessible controls. Keep features discoverable at 1280×720 through collapsible panes.

| Workspace | Required actions and feedback |
|---|---|
| Overview | Inspect commit/delivery rates, p50/p95/p99/p99.9, lag, partitions, clients and storage. Explain missing data and show counter reset boundaries. |
| Topics | Search, browse keys, query, sort, page, inspect schema, save a local query and subscribe from the same query. Show initial cut and latest applied cursor. |
| Inspector | Freeze view, filter, decode, compare revisions, inspect metadata, pin events, export permitted records and jump to record history. |
| Publish sandbox | Validate individual or batched writes against schemas, preview changes, show authoritative receipt, exercise an intentional version conflict. Demo namespace only by default. |
| Subscriptions | Display effective predicates, candidate counts, backlog, credits, retention floor and plan. Explain a selected synthetic delivery or exclusion. |
| History | Seek, step, change speed, compare two cuts, export a reproducible replay request. Label gaps and unavailable historical fields. |
| Views and queues | Build preview plans, validate budgets, inspect lineage, lag, leases, retry history and dead letters. Separate browse from claim. |
| Cluster and recovery | Inspect partition leadership, quorum, replicas, sync positions, checkpoint integrity and recovery runbook. |
| Demo and verification | Launch scenarios, inspect deterministic checks, compare run manifests, display native and reference broker results separately, export machine-readable findings. Never display invented green passes. |

### UI qualification

| ID | Gate | Automated check |
|---|---|---|
| U01 | R1 | Unpack on clean offline host. Start native demo and separately Compose. Both expose usable UI within 60 s after local artifacts are available. No outbound connections. |
| U02 | R1 | Five clean showcase starts with seed 42 produce identical barrier hashes and exact declared counts. A different seed changes generated prices while keeping cardinalities. |
| U03 | R1 | Play, pause for 5 real seconds, step once, reset and replay. Logical changes while paused = 0. Step advances exactly one source ordinal. Reset produces original digest. |
| U04 | R1 | Browser automation selects a topic, filters, publishes one fixture, inspects its receipt and recovers a dropped connection. Compare actual UI rows with independent CLI reads. |
| U05 | R1 | Run keyboard-only core workflows at both target resolutions. Zero serious or critical automated accessibility findings. Manual check of focus order, screen-reader status and contrast. |
| U06 | R3 | Exercise every scenario available through queues, all error states and denied operations. Zero unauthorized side effects. Verify export contents against policy. |
| U07 | R4 | Complete isolated failure lab, verify minority fencing and unchanged non-demo volumes. Confirm serve mode exposes zero demo mutation routes. |
| U08 | R5 | Load passing, failing, missing-reference and stale-version reports. All status counts and evidence links agree with the signed or checksummed source manifest. |

## 24. reference parity and improvement program

**Comparative qualification is mandatory for a parity release.** Absence of reference broker can never produce a pass. Maintain a fully open-source native toolchain. The reference runner consumes an authorized, separately provisioned reference broker installation on an isolated network. Never bundle vendor binaries or credentials. A pre-recorded trace may catch regressions but cannot substitute for a fresh reference run at release.

### C01 — reference inventory and coverage

Before optimization, pin an actual reference broker build, client versions, configuration files, enabled modules, host, OS, storage, topology and benchmark harness revision. Record hashes, test date and reference links. If no installation is present produce a provisional documentation inventory with UNKNOWN behavior and BLOCKED qualification. Refresh on every reference change. Do not silently shrink the denominator.

One row per observable behavior, including defaults, limits, invalid combinations, command flags, supported message types, client-facing errors, restart and failure paths. Store as `spec/parity/capabilities.yaml`. Each row needs stable ID, authoritative URL and section, version, preconditions, fixture, observable contract, normalization rule, implementation status, oracle, tests, benchmark, owner, gap ticket, evidence and verdict. Generate Markdown and JSON scorecards. Independently review the inventory against the full user guide, command reference, monitoring guide, client APIs and release notes for the selected release.

| Mandatory family | Minimum cases to inventory and test |
|---|---|
| Connections and framing | Login, authentication, heartbeat, TCP/TLS/WebSocket, compression, disconnect, reconnect, duplicate identities |
| Publish and subscribe | Literal and regex topics, wildcards where supported, filters, correlation, acknowledgments, ordering, unsubscribe, many-to-many fan-out |
| Payloads | JSON, FIX, NVFIX, XML, BSON, BFlat, MessagePack, binary, configured Protobuf and all other enabled formats. Verify documented restrictions per codec. |
| SOW | Key extraction, composite keys, replacement, absent rows, patch/null behavior, deletes, expiration, historical cuts, sorting, pagination, current-plus-live |
| Delivery | Full versus delta publishers/subscribers, OOF reasons, per-subscription and shared conflation, timestamps, slow consumers, select lists |
| Journal | Bookmark positions, persistence, pause/resume, filtered replay, requested durability, loss of retention, restart and publisher retries |
| Analytics | Configured views, field projection, multi-topic joins, grouping, expression functions, ad hoc subscriptions and unsupported combinations |
| Queues | Filters, leases, priorities where supported, acknowledgment, redelivery, expiry, browse, restart and failure ownership |
| HA | Per-instance and per-publisher ordering, replication filters, reconnect, replicated acknowledgments, partitions and recovery |
| Operational surface | Configuration, monitoring, reporting, data access control, backup/restore, upgrades, extensions and published SDK behaviors |

An abstract adapter can demonstrate semantic equivalence but cannot establish wire, source, operational or SDK drop-in compatibility. Score these axes separately. Any unsupported required behavior blocks the relevant full claim. In particular, leaderless writes during partitions and quorum fencing offer different availability. Provide an independently tested optional compatible availability mode or mark the difference unresolved. Stronger consistency cannot silently replace a required availability behavior. The same rule applies to reference broker delta-publish handling of absent records and nulls, global instance ordering and format support. Keep a strict native contract and explicit compatibility profiles where semantics differ.

### C02 — differential harness

Define a vendor-neutral scenario format with setup, commands, synchronization barriers, timeouts, failure injections, assertions, cleanup and capability IDs. Implement Flux, reference broker and independent oracle adapters. Use vendor-supported public clients for reference observations. Persist raw inputs, outputs and timestamps before canonicalization. Each adapter translates syntax and protocol framing only. A client-side filter, synthesized OOF, client-side join or extra replay engine must be identified as emulation and cannot earn native parity.

Map generated IDs by first occurrence, compare decimals at exact declared scale, timestamps within a preregistered tolerance only for real-time timers, and errors by observable category. Compare ordered events as sequences, unordered snapshots as keyed multisets and independent partitions as partial orders. Never sort away an ordering failure or discard duplicate deliveries. Require both end-state and intermediate trace correctness. A three-way disagreement becomes a reproducer with the shortest failing input, raw traces, affected release and explanation. A shared bug in both brokers cannot override the independent invariant.

### C03 — functional release decision

Require 100% of inventoried mandatory rows tested on both engines, all required equivalence assertions passing, zero unexplained discrepancies, zero UNKNOWN/BLOCKED required rows and zero open critical or high correctness defects. Run at least 100 distinct randomized seeds per stateful family plus fixed boundary cases. Verify negative cases, malformed commands, cancellation, slow clients and restart. A narrow named profile may report its own result with explicit exclusions. It cannot be labeled full product parity. A changed reference or implementation invalidates affected reports until rerun.

### C04 — performance laboratory

Use identical client hosts and network paths, separate from the broker for saturated tests. One broker active at a time. Pin topology, storage, CPU policy, cache state, security, durability, acknowledgments, schema, payload bytes, fan-out and filters. Run equal semantic loads first, best-native tuning separately. Publish exact tuning for both. Demonstrate driver headroom ≥2× offered rate with a null sink and measure NIC, disk and driver saturation. A capacity result limited by the harness is inconclusive.

Run B01–B16 plus queue leasing, replicated durability, reconnect storm, 90% hot-key skew, large nested patches, concurrent snapshot/replay and one intentionally slow subscriber. Sweep payloads 128 B, 512 B, 4 KiB and 64 KiB, fan-out 1/10/100 and selectivity 0.1/10/100% where relevant. Freeze the complete case list before testing. Include intersection cases that stress matching and delivery together.

Determine sustainable throughput by increasing offered load geometrically to failure then bisecting within 2%. A valid step has no loss or invalid ordering, bounded backlog, measured rate ≥99.9% of offered, and passes the predeclared common latency ceiling. Use 60 s warm-up and 300 s measurement, with 30 min confirmation at the ceiling. At a common 25%, 50%, 75% and 90% of the lower sustainable rate capture scheduled-send to consumer-receive latency, publisher ACK, CPU seconds per million eligible outputs, peak RSS, disk and wire bytes, recovery time and availability. Collect ≥1M observations for p99.9 and ≥10M for p99.99 or label underpowered. Compare externally observable intervals. Internal timers diagnose causes only.

### C05 — statistical rule and claims

Use at least ten paired runs per qualification cell with randomized alternating product order and retained raw histograms. Bootstrap paired log ratios by run with at least 10,000 resamples and a recorded seed. Use simultaneous one-sided 95% bounds with a predeclared multiplicity correction across primary endpoints. Increase repetitions under a preregistered plan if intervals are too wide. Do not discard unfavorable valid runs.

- Express higher-is-better ratios as Flux / reference broker. Express lower-is-better ratios as reference broker / Flux. Handle zero-valued failure counts by exact absolute gates.
- Proposed engineering equivalence margin is 5%. For every mandatory cell require a lower bound ≥0.95 for sustainable throughput, p99, p99.9, CPU cost, resident memory at matched state and recovery time where applicable. Also require all absolute gates. Label the result “within 5%” with raw deltas. A strict “at least as fast” claim requires a lower bound ≥1.00. A material improvement requires ≥1.10.
- Report regression, inconclusive, unsupported and blocked distinctly. No averaging a slow workload away. If the reference lacks a feature, measure the Flux extension against its declared oracle and budget separately. Never assign an infinite speedup.
- A claim of better overall performance requires strict non-regression on every mandatory performance cell and material improvement on at least one predeclared application workload. Otherwise report only the achieved scope. Preserve the full comparison table.

### C06 — close functional and performance gaps

The first three items below are documented capability boundaries to verify against the selected version. The remaining items are performance risks to investigate. They are not claims of an observed reference broker defect.

| ID | Motivation | Required implementation and proof |
|---|---|---|
| G01 | reference broker transaction log scope excludes certain generated outputs. | Opt-in durable derived streams for views and OOF. Store revision, source cursor vector, reason and policy-safe identity. Crash during a 100k-transition trace and recover exactly the authorized output sequence. Include revision changes. |
| G02 | Aggregated subscriptions restrict bookmark replay. | Checkpoint accumulator state and input cuts with a stable plan hash. Resume a grouped sum after 10,000 missed changes with corrections and deletes. Match uninterrupted output at every committed result revision. |
| G03 | The same reference limits ad hoc aggregation to one source topic. | Provide session-scoped multi-source plans without server restart. Create, update and release a three-source join and grouped projection. Match full recomputation over 100k mutations and reclaim pins within one second of cancellation. |
| G04 | Nested delta processing can increase parsing and serialization cost. | Benchmark 4 KiB and 64 KiB objects, depth 8, two changes per update. Cache decoded fields and serialize once per compatible projection. Target ≥10% CPU cost improvement versus reference at equal output and no p99 regression. |
| G05 | Highly selective overlapping subscriptions may repeat work. | 100k subscriptions, 1% match and 80% shared predicates. Compare full scan, indexed implementation and actual reference broker. Target ≥10% sustainable throughput gain with exact membership and no p99 regression. |
| G06 | Snapshot/replay contention and slow clients can increase live tail latency. | Run ten concurrent snapshots, one replay and one stalled subscriber alongside healthy peers. Measure healthy p99.9, recovery and memory. Target ≥10% latency improvement with unchanged delivery guarantees and no unbounded backlog. |

For G01–G03 persist the plan version and source offset vector in the same recoverable transaction as derived outputs or use an idempotent output key based on plan, source cut and row ordinal. Never expose partial group revisions after a crash. Enforce current entitlements on historical output. Report incremental bytes per event, CPU, lag and replay amplification with each extension enabled and disabled. Require P01 with the new capabilities disabled and a separate 10,000/s stream with the selected extension enabled, zero lost events and derived lag p99 ≤500 ms.

For each discovered performance gap file a reproducible scenario, profiler evidence, candidate change, baseline and post-change histograms, correctness diff and regression test. R5 requires strict non-regression under C05 for every mandatory cell, all six acceptance cases, including the stated performance improvement targets under C05, plus closure of every measured mandatory deficit. If the reference build now supports an identified extension, move it into ordinary comparison and update the inventory. Do not market it as a missing feature.

### C07 — build and independent rerun

F0 delivers the inventory schema, offline reference manifest discovery, native oracle and fail-closed report. F1–F10 add reference scenarios alongside each feature and retain pending cases if the reference is unavailable. F11 freezes the complete matrix. F12 runs the following reproducible workflow until remaining discrepancies are resolved.

```bash
cargo run --locked -p flux-xtask -- parity inventory --reference ./private/reference.toml
cargo run --locked -p flux-xtask -- parity run --suite functional --seed 42
cargo run --locked -p flux-xtask -- parity run --suite performance --manifest bench/qualification.yaml
cargo run --locked -p flux-xtask -- parity verify --evidence ./artifacts/qualification
cargo run --locked -p flux-xtask -- parity report --formats json,markdown,html
```

The local reference config is ignored by Git. Store a redacted reproducible counterpart. Exit 0 only for complete pass, 1 for failed assertions, 2 for missing prerequisites or inconclusive results, 3 for invalid evidence. Test the verifier by removing a row, altering one trace byte, replacing a reference version, inserting a duplicate and simulating a missing reference broker installation. Every mutation must prevent a passing report.

Require another clean host or independent reviewer to regenerate the verdict from raw evidence and rerun all mandatory comparisons against the pinned reference. Include configuration hashes, per-case status, threshold, interval, sample counts, failures, known exclusions and a machine-readable diff to the prior release in the UI. Disable unqualified marketing language. A fully tested release means every declared gate has recent passing evidence on that exact build. It cannot establish absence of all possible defects.

