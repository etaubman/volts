# Application reads, queries and managed collections

The examples use one in-memory broker and the synthetic orders seeded by [the live test](../scripts/test-dx.py). Replace orders with an existing topic your credential can subscribe to. A row version is the offset at which that row changed. A cut is the committed head of the whole topic when the broker read it. Later writes can advance the cut even if the row has stayed exactly the same.

## A first lookup

Build the Rust binaries and the TypeScript SDK from the repository root.

```sh
cargo build --locked -p volts-broker --bin volts-broker -p volts-cli --bin volts-cli --bin volts
npm ci --prefix clients/typescript
npm --prefix clients/typescript run build
```

Start an isolated broker with `target/debug/volts-broker`. The development default uses a volatile topic named events. The previous default name `orders` is accepted as a deprecated alias for one release. Use the data WebSocket and an application token when authentication is enabled. Token input for the data CLI comes from VOLTS_TOKEN. Keep admin tokens out of application processes.

```ts
import { Client, eq, int } from "./clients/typescript/dist/index.js";

const client = await Client.connect({
  url: "ws://127.0.0.1:9000/v1/ws",
  hello: { rid: "hello", client: "orders-screen" },
});
try {
  const orders = client.topic<{ qty: number; status: string }>("orders");
  const write = await orders.insert("A", { qty: 100, status: "WORKING" });
  if (write.outcome === "APPLIED") {
    const first = await orders.get("A");
    const result = await orders.getMany(["A", "missing", "A"], { minPosition: first.cut });
    console.log(result.items.map(item => item.row?.version ?? null));
    console.log((await orders.count(eq("qty", int(100n)))).count);
  }
} finally {
  client.close();
}
```

On an empty topic, the first batch prints two versions of "1" with a null between them. The count is 1n. A second attempt to insert a live key returns a rejected outcome. An authorized delete frees the key while retaining its version history. A producer retry with the same ID, sequence, key, insert intent and payload returns the original receipt within the deduplication window. A different body using that identity causes a sequence conflict.

`put` merges the supplied fields. `compareAndSet` checks expectedVersion on that mutation. Publish replies distinguish the outcome from the local persistence level. The strict client uses a separate connection. See [receipt levels](RECEIPT_LEVELS.md) for the floor, ambiguous errors and retry identity.

```sh
echo '{"op":"GET","key":"A","topic":"orders"}' | target/debug/volts-cli data --url ws://127.0.0.1:9000/v1/ws -
echo '{"op":"COUNT","topic":"orders"}' | target/debug/volts-cli data --url ws://127.0.0.1:9000/v1/ws -
```

The CLI prints JSON, uses a fresh rid and follows the broker's query cursor on the same socket. It reads the application data plane. The separate `query` command runs console SQL with the selected admin or demo profile.

### Reconcile independent writes

A put on a generic topic merges top-level fields. A declared schema validates a complete replacement. Use the version of the row you actually read for a conditional edit. Another key can advance the topic offset while the row stays unchanged.

```ts
const { row } = await orders.get("A")
if (row) await orders.compareAndSet("A", row.version, { qty: 25 })
const batch = await orders.batch([
  { kind: "put", key: "A", data: { qty: 30 } },
  { kind: "delete", key: "B" }
])
for (const entry of batch.entries) {
  if (entry.error) console.log(entry.key, entry.error.outcome, entry.error.code)
  else console.log(entry.key, entry.receipt.outcome, entry.receipt.offset)
}
```

The outer RECEIVED confirms admission of the envelope. Check each entry for a conflict, the achieved receipt or a lost response. Reconcile unknown writes by producer identity before retrying. Use a transaction for all-or-nothing changes.

The TypeScript ESM package exports `u64("18446744073709551615")` for validated offsets and `fixedDecimal("9007199254740993.00", 18, 2)` for schema data. Both return branded strings. Use bigint for offset arithmetic. Configure maxPending on the session to bound outstanding requests. Report listener exceptions through onObserverError. A failed listener leaves the other listeners and command replies operational.

## Limit an order screen to one desk

Supply `--auth-file` and `--read-fields desk.json` at startup. Use the ID of an authenticated application principal. Save this JSON array in desk.json.

```json
[
  {
    "principal": "viewer",
    "topic": "orders",
    "fields": ["qty", "symbol"],
    "predicate": {
      "v": 1, "op": "eq", "field": "/desk",
      "value": {"type": "string", "value": "north"}
    }
  }
]
```

Grant the principal topic access separately. A rule narrows an existing permission for that exact principal and topic. Top-level names include their subtrees. The example exposes keys, quantities and symbols on the north desk. The broker can test desk privately. The caller can select, filter and sort by visible fields only. A row leaving the desk produces a removal with its hidden image redacted. Discard local images and open a new authorized snapshot after a policy change. A restricted reader needs a projection-aware subscription. A join requires permission for both topics, join keys and projected fields. Row-restricted joins are unavailable.

## Application CLI

Build both binaries in the first example and put the resulting debug directory on PATH. The application program is `volts`. Existing admin, demo, export and raw data commands use `volts-cli`.

Start a loopback instance from an empty directory or a new project path. The generated volts.yaml uses the JSON subset of YAML. Development accepts the ephemeral starter configuration, and still accepts the deprecated trading configuration for one release. It creates separate random application and admin credentials and a temporary data directory. The broker executable must be next to the CLI.

```sh
volts init demo --template starter
cd demo
volts dev --config volts.yaml
```

Keep the first process open. In another terminal in demo, pass the endpoint and tokenFile path from the startup JSON to `python client.py`. This submits the example order with a local durable receipt and reads it back. Ctrl-C stops the development broker and removes its private directory. Automation can pass --stop-on-input and send a newline. Use the ephemeral journal for this process lifetime only.

For application commands, supply a WebSocket endpoint and set VOLTS_TOKEN in the process environment. An explicit --token-env selects another variable. Use wss for remote hosts. URLs containing credentials, queries or fragments fail validation. Alternatively, set VOLTS_PROFILES to the path of a private JSON file and use --profile desk. On Unix set mode 600. On Windows restrict access to your account. The profile selects an environment variable.

```json
{"profiles":{"desk":{"endpoint":"wss://broker.example.org/v1/ws","tokenEnv":"DESK_TOKEN"}}}
```

```sh
volts --profile desk doctor
volts --profile desk inspect
volts --profile desk topic describe events
volts --profile desk get events A
volts --profile desk query events --where 'value >= :min' --param min=100 --select value,state --sort value:desc --page-size 64 --max-rows 2000 --format jsonl
volts --profile desk explain events --where 'value >= :min' --param min=100
volts --profile desk watch events --limit 80 --snapshot-only
volts --profile desk viewport events --sort value:desc --limit 80 --move 40 --move 80
```

The predicate accepts one bound comparison. Bind integers, decimals such as min=decimal:12.50, booleans or JSON strings. Query follows pages on one connection and fails before emitting rows if the result exceeds --max-rows. The default JSON output includes the cut. JSONL emits one row with its cut per line. Table output prints top-level fields. The operation deadline defaults to 10 seconds, including the complete watch stream. Set --deadline-ms up to 300000. Without --snapshot-only, watch follows live frames until interruption, a stream error or the deadline. Apply full batches at their end frames. Standard output provides no durable checkpoint. To replay a retained range use `volts --profile desk replay events --generation g1 --after 1 --through 3` with the generation from topic describe. The range excludes the starting position and includes the final position. Topic list reports unsupported until an authorized catalog is available.

Send an object from a file using `volts --profile desk publish events A --data @record.json --producer-id demo --producer-seq 1 --guarantee local-durable`. Use --if-absent to require a missing key. Keep identity and payload stable on retry. Memory accepts an applied receipt, journaled checks for a journal and a written or durable receipt, and local-durable requires negotiated strict receipts and durable confirmation. The batch command takes a JSON array of up to 256 objects with key, data and optional ifAbsent set to true. It validates the file before writing, reports each receipt and stops at the first failure. Earlier successful items stay committed.

| Exit | Meaning |
|---|---|
| 0 | Success, including a missing key |
| 2 | Invalid command, profile or local input |
| 3 | Access denied |
| 4 | Rejection, unsupported command or result limit |
| 5 | Uncertain write or unmet receipt |
| 6 | Connection or read deadline failure |
| 7 | Stale stream or unavailable range |
| 8 | Partial batch |
| 130 | Interrupted read |

Run `python -B scripts/test_dx_cli.py -v` with the binaries built above and Python websockets installed. The [CLI tests](../scripts/test_dx_cli.py) start three private brokers and simulate a lost publish acknowledgement and a read timeout.

## Declare an order schema

The [orders manifest](../examples/manifests/orders.yaml) declares desk.orders, its immutable string key orderId, and revision 1.0.0. Start in the repository root with the debug binaries on PATH. Use a fresh output directory for your own schemas.

```sh
volts schema validate examples/manifests/orders.yaml
volts schema generate examples/manifests/orders.yaml --lang ts,python,rust,java,csharp,go,c,cpp --out examples/generated/orders --check
volts schema generate examples/manifests/orders.yaml --lang python,ts --out target/orders-demo
volts-broker --data-dir ./orders-journal --topic-manifest examples/manifests/orders.yaml
```

An operator can repeat --topic-manifest for up to 128 standalone topics. Journaled declarations require a fresh directory on first use. Memory declarations run without --data-dir. The broker stores each journaled topic's identity, version, key, mode and normalized hash in topic-schemas-v1.json. Retain this file with the journal. A restart checks all declarations before opening stored rows. Clients can inspect schemaId, schemaVersion, schemaHash and keyField with DESCRIBE_TOPIC. Undeclared topics keep the ordinary partial merge behavior.

Send complete replacements on registered topics. A missing optional field clears it. Explicit null is allowed only on nullable fields. The owner checks the external key, required fields, exact types, enum labels and immutable values before changing a row. A bad transaction member rejects the entire transaction. This example preserves a quantity above the JavaScript safe integer limit, a six-place price and a nanosecond timestamp.

```json
{"orderId":"A","symbol":"VOLTS","status":"OPEN","leavesQty":"9007199254740993","limitPrice":"12.340000","eventTime":"1710000000123456789"}
```

Save the row as order.json and run `volts schema validate examples/manifests/orders.yaml --record order.json --key A`. Numeric wire fields use canonical base-ten strings. The JSON Schema export provides structural validation. Use the generated codecs or the CLI for exact integer bounds, negative zero, decimal precision and key equality.

```python
from topic import TOPIC, decode, encode
from decimal import Decimal
import json
from pathlib import Path

data = json.loads(Path("order.json").read_bytes())
order = decode(data, "A")
assert order.leavesQty == 9007199254740993
assert order.limitPrice == Decimal("12.340000")
assert encode(order) == data
```

Run with `PYTHONPATH=target/orders-demo python example.py` on Unix. On Windows add target/orders-demo to PYTHONPATH. Python 3.10+ uses Decimal and a missing sentinel. TypeScript targets ES2020 and validates branded numeric strings. Rust uses serde, serde_json and volts-schema. Go uses generic fields and the standard JSON package. Java 17 uses Gson with BigInteger and BigDecimal. C# uses .NET 8 with System.Text.Json. For C and C++17 link clients/c/volts_json.c and include clients/c. Initialize C records to zero, call vtopic_free on decoded records and free the buffer from vtopic_encode. The C++ type owns the decoded allocation and transfers it on move. Each binding exposes the topic name, schema identity and version. Check the broker hash against the generated hash before opening a typed consumer.

Use `volts schema diff examples/manifests/orders.yaml next.yaml` to classify changes. A new optional field with a newer revision is compatible for existing writers. An exhaustive reader must handle new labels explicitly. A changed key, scale, removed field or narrower range requires migration. A breaking diff or a failed generation check exits 4. Invalid inputs exit 2. Generate writes into a dedicated directory and checks prior file hashes before replacing files. Use --force only after reviewing local edits. The --check option compares bytes without writing. Keep generated files on LF line endings.

For a schema change, quiesce writers, retain the original journal, validate transformed records against the new version and submit them to a fresh generation. Rebuild indexes there, compare reads and switch clients after checking the new hash. Reopening an existing generation with a different declaration fails even for an additive diff.

Run `cargo test --locked -p volts-schema` and the [SDK gate](../scripts/test-dx-sdks.sh) to reproduce the [shared fixtures](../examples/generated/orders/fixtures.json) across all eight runtimes. The local run passed 27 records per language, including explicit null, omission, scale, overflow, required fields and wrong keys.

## Bind a SQL screen

The TypeScript parser accepts a SELECT from the supplied topic. Declare the fields that may appear in this query and provide values separately. A wildcard expands only to those fields. A projected row has type Partial because it can omit some fields.

```ts
import { int, sql } from "@volts/client";

const screen = sql(orders,
  "SELECT qty FROM orders WHERE qty >= :minimum ORDER BY qty DESC LIMIT 20",
  ["qty"], {minimum:int(200n)});
console.log((await screen.get()).rows);
const view = await screen.watch();
const stop = view.listen(() => console.log(view.read().rows));
try {
  console.log(await screen.explain());
} finally {
  stop();
  await view.close();
}
```

SQL supports simple identifiers, one topic, parentheses, AND, OR, NOT, comparisons with named arguments, IS NULL, IS MISSING, ORDER BY and a positive LIMIT. Match case on field and topic names. Comments, quoted literals, joins, stacked statements, DDL, unknown fields, unused arguments and a different source fail during parsing. Use the join and aggregate builders for derived plans. The application socket receives the ordinary JSON plan and arguments. The field list catches mistakes in the caller. The broker independently validates the plan and enforces topic permissions.

## Check an order quantity index

An operator can start a broker with `--query-indexes indexes.json`. The broker reads a JSON array once at startup and validates the definitions before accepting clients. This example defines an ordered numeric lookup.

```json
[
  {"name":"orders_qty","topic":"orders","fields":["/qty"],"type":"number",
   "kind":"ordered","maxKeys":20000,"maxBytes":67108864}
]
```

```ts
import { gte, int } from "@volts/client";

const working = orders.query().where(gte("qty", int(200n))).limit(20);
const details = await working.explain();
console.log(details.strategy, details.index, details.candidateRows, details.sourceWatermark);
```

An index becomes available after the final build slice. A writer can change a key while the build is in progress. The topic owner updates keys behind the scan and reads the latest images ahead of it. Each scan slice visits at most 128 primary rows. The broker checks membership count and watermark before using the result. Reads fall back to a bounded primary scan for incomplete builds, exhausted budgets and selections above 4,096 candidate keys. A query can then exceed its scan budget.

The ordered form supports eq, lt, lte, gt and gte on one scalar field. The equality form supports eq. Both support is_null and is_missing. Use `string`, `number`, `bool` or `timestamp` for type. Numeric strings retain exact digits for comparisons. A request still runs the predicate against each candidate and applies the ordinary sort, projection and page budget. This index currently serves one-shot application queries and filtered counts. Retained historical and live operators have separate execution paths.

A running owner can retire an index through the trusted `TopicRegistry::retire_query_index` API. A retained page remains readable until expiry. Remove the definition from the startup file to keep it retired across restarts. A restart rebuilds the configured trees from recovered primary rows. The catalog rejects compound fields and unique constraints. Inspect [quota accounting and state names](../spec/dx/README.md#operator-query-indexes) before setting limits.

For EXPLAIN_QUERY the broker hashes the bound expression, selected paths, explicit sort defaults, effective limit, topic, schema, authorization scope and selected strategy. Parameter renaming and JSON member order preserve the hash. Changed parameter values, principals, policy revisions or usable indexes can change it. A plan hash is a diagnostic, and access is checked again for each page.

Inspect the broker's `queries` counters to distinguish selectivity from work. The scanned counter counts source images visited before filtering. The scan_bytes estimate includes keys, image lengths and bookkeeping. A metadata-only count and an explanation visit zero images. The expired and over_budget counters count failed jobs. The cursor_bytes gauge measures serialized rows retained between pages. Consumption, cancellation, disconnect and expiry release that budget. A query can scan 100,000 rows or 32 MiB and retain up to 8 MiB of projected rows. A deadline produces DEADLINE_EXCEEDED. Exceeding a byte or row limit produces QUERY_BUDGET_EXCEEDED. Both errors discard partial rows.

## Page through a stable answer

```ts
const orders = client.topic<{ qty: number; status: string }>("orders");
const q = orders.query().where(eq("status", { type: "string", value: "WORKING" }))
  .orderBy("qty", "desc").select("qty").limit(200);
for await (const page of q.pages(50)) {
  console.log(page.cut.offset, page.rows.map(r => [r.key, r.data.qty]));
}
```

This scans up to the budget, orders ties by key and pins the selected rows for subsequent pages. Early exit from the iterator cancels the retained query. Start again on cursor expiration. Revalidate the generation before reusing an offset on a new connection. The wire can carry uint64 values above JavaScript's safe integer range in strings. Avoid converting those fields through Number. A generic type describes the decoded payload. Supply a runtime decoder to validate application data.

## Show the highest quantities

A bounded live query reuses the broker's retained source entries. It starts with a complete image, then reports every change affecting the result. A row can leave the view because a higher-ranked row displaced it. Keep the filtered view independent of the authoritative topic.

```ts
const active = await orders.query().orderBy("qty", "desc").limit(20).watch();
const unlisten = active.listen(() => {
  const { state, rows, revision, cut } = active.read();
  if (state === "live") console.log(revision, cut?.offset, rows.map(r => r.key));
});
// Once live, await active.move(20, 20) to request the next rank window.
// On screen disposal, unlisten() and await active.close().
```

Changing the plan or viewport sends the last applied revision. The TypeScript store stages row and rank changes privately, checks the delivery counter, revision, generation and final count, then publishes a new immutable array. Its read and listen methods fit React's useSyncExternalStore. The caller owns the store lifetime. Treat stale, disconnected and revoked views as unavailable. Reconnect, verify the new registry and request a fresh snapshot. An application can still use topic.watch with the broker's original subscription syntax.

### Reopen a live query

Save the committed cut after a snapshot or complete diff. When the transport disconnects or a delivery sequence skips a frame, QueryStore clears the display and marks the view stale. Open a new session and pass the saved cut to the new query. The session negotiates dx_query_reset_v1. The broker validates the query again, takes a fresh snapshot and sends its new cut. The TypeScript store checks the cut and row count before publishing. A changed projection, parameter or journal generation therefore cannot mix old rows into the new screen.

```ts
const checkpoint = live.read().cut
const newClient = await Client.connect(options)
const restored = await newClient.topic("orders").query()
  .orderBy("qty", "desc").select("qty").limit(20).watch({ checkpoint })
```

The [live TypeScript example](../clients/typescript/dx-live.mjs) reconnects with an obsolete generation and a different projection. A large edit on the same session can also trigger a [replacement snapshot](../spec/dx/README.md#query-edit-and-recovery-boundaries). For negotiated resets the broker switches at 257 changed keys. Preserve the prior image until the replacement commits. The SDK resolves the edit after both the command acknowledgement and the final boundary.

## Read an earlier version

Save the position that accompanied a read. To inspect the book before a subsequent edit, pass the saved cut to the same projected, sorted query.

```ts
const prior = await orders.get("A");
for await (const page of orders.query().orderBy("qty", "desc").asOf(prior.cut, 50)) {
  console.log(page.cut.offset, page.retentionFloor, page.rows);
}
```

An offset query first tries retained memory. With a data directory the broker can load a checkpoint at or before the requested cut and verify each subsequent journal offset. A missing image, a gap or a checkpoint currently being replaced can return HISTORY_UNAVAILABLE. The reconstruction budget is 100,000 entries and 32 MiB. An offset inside a transaction fails with NOT_COMMIT_BOUNDARY. Each subsequent page reads the pinned result. Cancel abandoned pages with QUERY_CANCEL. Start the broker with `--exact-history` to offer exact commit-time reads. Negotiate dx_history_v1 and dx_query_v1 together and check for timestampNs in the accepted history positions. All commits with exactly the requested timestamp are included. The resulting page fixes the last committed offset at or before that instant.

```py
async with fixture.client() as session:
    orders = session.topic("orders")
    head = (await orders.get("A")).cut
    async for page in orders.as_of_time(head.generation, saved_time_ns, {}):
        print(page.cut.offset, [row.key for row in page.value])
```

In TypeScript use `orders.query().asOfTime(head.generation, timestampNs)`. Pass the server timestamp in nanoseconds as a bigint. The optional clock uses one u64 per recorded entry, capped at 100,000 entries per topic. A gap, clock reversal or restart without a complete prefix makes the time unavailable. The sampled bookmark index supports conservative replay independently.

## Combine two topics or group by event time

`orders.join` supports left and inner joins. Specify leftKey, rightTopic, rightKey, and the projected paths from each side. A change to a reference row updates every dependent order. The two topics have independent offsets. The broker requires subscribe access to both and rejects duplicate right keys. Keep the sourceCut vector with the result. One offset describes only one source. The broker advances each side as its images are applied.

`orders.window` uses an event timestamp in nanoseconds encoded as a string. Give it a timeField path, groupBy fields, measures, and a tumbling or sliding window with sizeMs, allowedLatenessMs and a stepMs for sliding windows. Intervals include their lower bound and exclude their upper bound. The maximum event time minus allowed lateness determines the watermark. Closed buckets drop late updates. Replaying these events requires retained history from the start of the topic.

## Commit two orders together

Use a separate, empty local data directory. Run `volts-broker --transactions --data-dir ./orders-txn`. This opts into a [new journal segment version](adr/0006-transaction-journal.md) for local storage. A local receipt covers the final offset. Upgrade durable replicas first, then launch both ends with --transactions for asynchronous transport. Stop writers and verify the committed offsets agree before a planned promotion. The broker refuses this option with synchronous replication, a cluster, demo mode or volatile storage. Upgraded journals require a transaction-aware reader on restart.

```ts
const orders = client.topic("orders");
const request = {
  producerId: "desk", producerSeq: "1", txnId: "pair-19",
  receipt: "local-durable"
} as const;
const entries = [
  { kind: "put", key: "leg-A", expectedVersion: "0", data: { qty: 100 } },
  { kind: "put", key: "leg-B", expectedVersion: "0", data: { qty: 200 } }
] as const;
const result = await orders.transact(entries, request);
if (result.outcome === "applied") {
  console.log(result.cut, result.entries, result.duplicate);
} else {
  console.log(result.index, result.code);
}
```

Use up to 64 distinct keys from the same topic. A condition failure aborts the whole request. Retry an uncertain result with the identical entries and identity. A changed request using the same sequence conflicts. A server can report an unknown outcome after it discards old deduplication details. An authenticated session must be authorized for the topic.

Use `orders.changeBatches({includeBefore:true,includeAfter:true})` to receive one batch with its final cut. Apply the batch and save its position together. A gap or disconnect discards pending rows and ends the iterator. Resume with after set to the last cut the sink saved. The row iterator continues to expose individual changes. Read the [protocol](../spec/dx/README.md#single-partition-transactions) for filtering, offsets and error behavior. [Live TypeScript example](../clients/typescript/dx-live.mjs)

## Run a leased worker

Declare each named queue on a standalone broker with its own data directory and application authentication. Save the example below as queues.json. Following the [private test fixture](../scripts/test_dx_queues.py), in the application principal file, grant a writer and a reader access to the scope `queue.fills` in tenant desk. A worker can read the full payload of each assigned job.

```json
[{"name":"fills","tenant":"desk","maxJobs":10000,"maxBytes":16777216,"maxAttempts":3,
  "maxLeaseMs":30000,"maxIdentities":30000}]
```

```sh
volts-broker --data-dir ./fills-data --auth-file ./principals.json --work-queues ./queues.json
```

Connect as each principal using separate Python 3.11 sessions with dx=True and a token from the environment. The broker must accept dx_queue_v1 version 1. The [recovery example](../scripts/test_dx_queues.py) demonstrates a worker exiting between an external SQL commit and a completion receipt.

```python
async def post(delivery):
    # The sink commits the job ID and the ledger update together.
    digest = await sink.post_once(delivery.job_id, delivery.payload)
    await delivery.complete(result_hash=digest)

fills = publisher.queue("fills")
await fills.enqueue("exec-19", {"amount": 17}, producer_id="risk", producer_seq=1)
await worker.queue("fills").work(post, stop=stop_event, concurrency=8, lease_ms=10000)
```

Reuse the same job ID, producer ID, positive sequence and payload for retries. An identical retry returns duplicate true. The broker syncs each accepted state change before returning its receipt. A lost connection leaves the outcome uncertain. A handler can call `await delivery.extend(10000)` for more time or `await delivery.release(delay_ms=250)` to schedule a retry. Setting stop_event drains the current group. Cancellation leaves outstanding deliveries to expire. A stale worker receives LEASE_LOST. Repeating a successful completion with the same token and result hash is safe. Store the effect and job ID together at the sink before completing the lease.

The owner charges pending, delayed, leased and dead-lettered payloads against maxJobs and maxBytes. Completion frees the payload budget. After maxAttempts, the next release or expiry dead-letters that job. Inspect counts under named on the authenticated admin queues route. maxIdentities bounds deduplication records including completed jobs. The broker returns BUSY at capacity. Allocate identities for the full queue lifetime. The local journal binds the declaration at creation. Reopening it with a changed declaration fails startup. See the [protocol](../spec/dx/README.md#named-work-queues) for exact fields, recovery and limits.

### Queue measurements

Run `python -B scripts/dx_queue_load.py --jobs 10000 --workers 1 10 100` after building the debug broker. The [load program](../scripts/dx_queue_load.py) starts an owned loopback process for each worker count. Each local Windows run used one sequential publisher, a fresh journal, a backlog of 10,000 small object jobs, one outstanding claim per worker, five-second leases and explicit completion. Workers used separate connections with one consumer principal. These latencies include the Python client, local WebSocket, owner wait and storage sync. The program checks each ID, first attempts, achieved receipts and an empty queue after a forced restart.

| Workers | Enqueued per second | Completed per second | Enqueue p99 ms | Claim p99 ms | Complete p99 ms | Verified jobs |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 2056.1 | 1029.7 | 0.682 | 0.652 | 0.641 | 10,000 |
| 10 | 2031.8 | 1545.8 | 0.698 | 5.076 | 4.981 | 10,000 |
| 100 | 1943.9 | 1399.0 | 0.729 | 45.044 | 44.66 | 10,000 |

Ten workers drained this isolated backlog fastest. The 100-worker run spent longer waiting for the serialized journal. Failover, mixed market-data traffic, sustained production performance and a 24-hour soak remain open.

## Call a service

Use separate worker and caller sessions. The broker checks publish access for callers and subscription access for workers on rpc.calculator. The last argument to serve allows two concurrent deliveries.

```ts
const registration = await worker.serve("calculator", async (body, { signal }) => {
  signal.throwIfAborted();
  const { n } = body as { n: string };
  return { value: String(BigInt(n) + 1n) };
}, 2);
try {
  const result = await client.call("calculator", { n: "9007199254740993" }, { deadlineMs: 2000 });
  console.log(result);
} finally {
  await registration.close();
}
```

A pending call can time out after a worker starts processing it. A worker should honor cancellation and deduplicate side effects by an application identity. The broker checks delivery tokens on replies and frees the pending request on completion, cancellation or expiry.

A session may have 128 calls pending. The broker caps all sessions at 4,096 active calls and 16 MiB of pending request payloads. A single request or response can carry up to 64 KiB. Handlers advertise 1–128 credits per registration. A service with no workers returns SERVICE_UNAVAILABLE. Full handlers or a full caller return BUSY. Callers need write access to `rpc.<service>` and handlers need subscribe access in the same tenant.

Correlate each reply with the original request ID and correlationId. A successful cancellation command has its own acknowledgement. The original request completes exactly once with a response or terminal error. A duplicate or expired handler token cannot complete a later call, including one with a reused correlation ID. Disconnect releases credit. Four [broker tests](../crates/volts-broker/tests/dx_integration.rs) exercise these limits, reverse-order completions, disconnect, expiry, tenant isolation and 32 concurrent cancel/reply races.

## Render a live table in React

Build the TypeScript client first. The optional [React adapter](../clients/react) uses the same negotiated connection as the screen. Mount the provider above the table and replace the client when the authenticated session changes. Pass disposeOnUnmount when the provider owns that socket.

```tsx
import { VoltsProvider, useVoltsQuery } from "@volts/react";
import { tableOptions, type Topic } from "@volts/client";

function OrderRows({ orders }: { orders: Topic<{ qty: number }> }) {
  const active = useVoltsQuery(orders.query().orderBy("qty", "desc").limit(20), { renderMs: 16 });
  if (active.status !== "live") {
    return <button onClick={active.refresh}>Refresh orders ({active.status})</button>;
  }
  const { data } = tableOptions({ state: active.status, rows: active.data, revision: active.revision });
  return <table><caption>Largest orders</caption>
    <thead><tr><th scope="col">Order</th><th scope="col">Quantity</th></tr></thead>
    <tbody>{data.map(row => <tr key={row.key}><th scope="row">{row.key}</th>
      <td>{row.data.qty}</td></tr>)}</tbody></table>;
}

// Render inside <VoltsProvider client={client}><OrderRows orders={orders} /></VoltsProvider>.
```

For audit displays start with `useVoltsReplay(orders, {after: saved.cut, paused: true})`. Use next() for one change, play() to follow the stream and pause() to detach. Seek to another retained cut to start there. Replaying from a missing prefix requires a fresh read. A hook exposes the last delivered change and a position. Use the underlying iterator to persist each business event before advancing a durable checkpoint.

Identical live plans using the same provider, decoder and display delay share a subscription. The last observer releases it after a microtask. A stale image clears the display. The adapter applies every delta before a delayed paint. A record hook starts with GET and follows the retained changes from that cut. A record currently receives changes for the entire topic and selects its key locally. Use one shared view for a table.

Use `useVoltsViewport(query, {offset: 40, limit: 80, overscan: 20})` for a scrolling pane. The server returns up to 120 rows including the extra rows on each side. The controller coalesces moves over 40 ms and submits one change per revision. A pane owns its viewport. For AG Grid use `rowId` as getRowId and call `connectGrid(store, api)` with a watched query. Call the returned cleanup function before destroying the grid, then close the store. For TanStack Table use `tableOptions(store.read())`. Route global sort changes through `sortPlan` with an allowlist of display columns and call `store.replace`. Unsupported columns throw.

## Test process ownership and recovery

```py
from volts_client.testkit import VoltsTestBroker

async def check():
    with VoltsTestBroker("target/debug/volts-broker", journaled=True) as broker:
        async with broker.client(strict_receipt=True) as client:
            ack = await client.publish("A", {"qty": "17"}, producer_id=broker.run_id, producer_seq=1)
            assert ack["achieved"] == "DURABLE"
        broker.restart(crash=True)
        async with broker.client() as reader:
            recovered = await reader.topic("orders").get("A")
            assert recovered.value.data["qty"] == "17"
```

The [Python toolkit](../clients/python/volts_client/testkit.py) owns a child process, loopback listeners and a temporary working directory. It clears inherited VOLTS_ settings. A restart is synchronous. Use asyncio.to_thread when other tasks must keep running. The seed and assert_state methods verify complete document images including broker defaults. A strict client requires the negotiated durable floor. For a lost reply, use `broker.drop_ack("lost", strict_receipt=True)` as a session and set rid="lost" on the target publication. The fixture records the observed offset and achieved level in broker.faults, then fails the client before its request sees the receipt. Reconnect and retry the same producer identity and body. A duplicate must return the original offset. The [recovery test](../scripts/test_dx_testkit.py) kills the owned process after the missing reply and verifies that retry, a conflict and the recovered rows.

## Language entry points

| Language | Opt in | Operation |
|---|---|---|
| TypeScript | Client.connect(options) | client.topic("orders").get("A") |
| Rust | FailoverClient::connect_dx(config).await | session.topic("orders").get("A").await |
| Python | async with VoltsSession(url, dx=True) as session | await session.topic("orders").get("A") |
| Java | VoltsSession.connectDx(uri, timeout, token) | session.topic("orders", Order.class).get("A") |
| C# | VoltsSession.ConnectDxAsync(uri, timeout) | session.Topic<Order>("orders").GetAsync("A") |

Rust validates unsigned offsets into u64. Python exposes exact integers. Java returns decimal strings on positions and uses a caller-provided document type. The TypeScript implementation also includes a revisioned query view, grouped measures, change iteration and a receipt-aware publisher. The .NET 8 SDK build passed in Linux, including 52 wire fixtures and the loopback session suite. The live endpoint fallback passed with the Windows .NET 8 runtime. In Go call `volts.Connect(ctx, url, token)`, then `volts.OpenTopic[Order]` with `client` and `"orders"`, then call `Get(ctx, "A")`. The Go module has a local development import path. See [negotiation, exact limits, stream frames and expiry](../spec/dx/README.md).

C offers application reads with `volts_session_open_dx`. Call `volts_session_supports` and `volts_session_get` before consuming the matching rid with `volts_session_next`. In C++ construct a session with `volts::Session::Application{}` as the first argument. Use `get` or `read` followed by `next()`. The call returns a copied JSON reply. The C frame is borrowed until the next read. [C example](../clients/c/dx_live.c) · [C++ example](../clients/cpp/dx_live.cpp)

### Recover an application connection

| Binding | Reopen and validate |
|---|---|
| [Python](../clients/python/README.md) | Await session.reconnect(), open each subscription under its own ID and verify both snapshot ends. Use fixed_decimal for a declared precision and scale. |
| [Java](../clients/java/README.md) | Negotiate a new socket with reconnectAsync. Reserve a single subscriber for deliveries(sid, timeout) and request one frame at a time. Use Topic.fixedDecimal for exact BigDecimal scale. |
| [C#](../clients/csharp/README.md) | Supply ordered addresses to ReconnectDxAsync. Rebind the topic. Pass the saved cut to GetAsync to reject a stale or unrelated image. |
| [Go](../clients/go) | Pass a fresh deadline and credentials to client.Reconnect(ctx, addr, token). Bind topics to the returned client. Use GetAfter with a pointer to the saved cut. |

The Go client sends one request at a time and queues four more. An excess call returns ErrBusy. Expiration during an active read fences the socket. The active caller receives its context error and the queued readers see ErrClosed. Cancelling a queued request skips that request. Always reconcile writes with lost receipts before retrying.

### Apply a bounded Rust result

Send pages to a single consumer over a bounded Tokio channel. Stage the selected rows in a private view. Commit that view after query_into returns Ok and the receiver drains. Closing the receiver while a page is blocked cancels any open server cursor. A partially received query needs a fresh read. The publisher can reconnect under a newer leader epoch while preserving its original producer identity and receipt offset. Use get_after with the returned position to verify the read floor.

```rust
let (send, mut pages) = tokio::sync::mpsc::channel(1);
let mut orders = session.topic("orders");
let produce = orders.query_into(serde_json::json!({}), serde_json::json!({}), 64, send);
let consume = async {
    let mut total = 0usize;
    while let Some(page) = pages.recv().await {
        total += page.value.len();
    }
    total
};
let (status, total) = tokio::join!(produce, consume);
status?;
println!("{total} orders");
```

### Check native frame lifetime

C callers own a session until close. A successful poll fills a borrowed frame. Copy fields before polling again. Zero signals an idle timeout and a negative status leaves the output uninitialized. In C++, next() returns owned strings and visit() lends views to one callback. Moving the handle transfers responsibility for closing it. The Linux SDK gate supports `VOLTS_DX_SANITIZERS=1` to run the C and C++ programs with address and undefined-behavior instrumentation.

## Reproduce the checks

The Linux [SDK gate](../scripts/test-dx-sdks.sh) builds the broker, CLI, native fixtures, Java and .NET programs, executes the Go race detector and runs the browser table and the SDK matrix against an isolated broker. First run the repository's SDK prerequisites, including the Python environment under target/examples/python. Set PYTHON to a Python 3.11 or newer interpreter with the client dependencies and CHROMIUM_PATH to a Chrome or Chromium executable to use existing installations. The browser runner uses the Playwright package from apps/console. The optional Go package targets Go 1.23 and requires cgo for race instrumentation.


Run from the repository root. The live script requires Python with websockets, Node with WebSocket support, and the compiled broker, CLI and TypeScript package. It binds loopback addresses, creates an empty volatile process, seeds three orders, exercises the clients, and stops only that process.

```sh
cargo test --locked -p volts-broker --lib server::dx
cargo test --locked -p volts-broker --test dx_integration
npm --prefix clients/typescript test
python -B -m unittest discover -s clients/python -p test_session.py
python -B scripts/test_dx_testkit.py -v
npm --prefix clients/react ci
npm --prefix clients/react test
python -B scripts/test-dx.py --react --browser
```

For Java, use the JDK 17 language level and the digest-pinned Gson jar from clients/java/build.sh. Compile the client, wire package and clients/java/tests/DxLiveTest.java to target/java/dxclasses. Run the same live script with --java. The Rust integration test also runs the failover client over a real connection.

For the native tests, build volts-ffi, compile clients/c/dx_live.c and clients/cpp/dx_live.cpp as C17 and C++17 against crates/volts-ffi/include/volts.h, and link both with the dynamic volts_ffi library. Place executables dx_c and dx_cpp beside the broker. Run the live script with --native.

For Go run `go test ./...` from clients/go, then include --go in the live test. For C# compile the session and Volts.Tests/DxLiveTest.cs with a .NET 8 entry point in target/DxLiveTest.dll and include --dotnet.

## Test private packages

Use Python 3.11+, Node 22.12+ and npm. From the repository root on Linux, prepare the broker and package inputs once. Use a fresh output directory for each run.

```sh
cargo build --locked -p volts-broker --bin volts-broker
npm --prefix clients/typescript ci
npm --prefix clients/react ci
python3 -m venv target/dx-package-tools
target/dx-package-tools/bin/python -m pip install build==1.2.2.post1 setuptools==80.9.0 wheel==0.45.1 cryptography==46.0.5 websockets==16.0
target/dx-package-tools/bin/python -m pip download --only-binary=:all: --no-deps --dest target/dx-wheels websockets==16.0 setuptools==80.9.0 wheel==0.45.1
target/dx-package-tools/bin/python scripts/dx_artifact_smoke.py --broker target/debug/volts-broker --wheelhouse target/dx-wheels --out target/dx-private
```

On Windows use `target/dx-package-tools/Scripts/python.exe` and `target/debug/volts-broker.exe`. The [staging check](../scripts/dx_artifact_smoke.py) builds the Python wheel from its source distribution and compares both npm archives with their dry runs. It verifies the manifest signature, file hashes and component inventory, then tests rejection of modified and unexpected files. Each Python archive gets a separate virtual environment. pip builds the source archive with cached build tools and checks installed dependencies. An offline npm project compiles a strict TypeScript program against the packaged declarations, loads the React provider and query hook, then reads an order written by the installed Python client. Each run starts its own temporary broker.

Look for `smoke.json` with status `verified`. The signing key lasts one run. The signed manifest records the SHA-256 digest of `bom.json`. This CycloneDX 1.5 inventory links both Python archives to the resolved websockets wheel and the React SDK to its client and React peers. It records each component’s version, license and archive digest. The check compares pip’s install report with this inventory in both environments and compares installed npm versions and runtime dependency names with the recorded graph. The inventory covers these consumers’ runtime dependencies. It excludes build tooling and the other language packages.

### Install the other SDKs on Linux

Run the [live SDK gate](../scripts/test-dx-sdks.sh) first to build the binaries and Java archives and populate the Rust and Go dependency caches. Use a clean checkout with Python 3.12, pkg-config, a C11 compiler, C++17, JDK 17, .NET 8, Go 1.23 and Cargo 1.88. The [install check](../scripts/test_dx_installs.py) compiles separate consumers in a temporary directory and reads three orders from a private broker. Select one or more of the following groups.

```sh
target/dx-package-tools/bin/python scripts/test_dx_installs.py --bin-dir target/debug --out target/dx-installed rust native go java dotnet
```

| Group | Local package and consumer |
|---|---|
| rust | Cargo packs the client and its three private dependencies. A separate application resolves the exact versions from extracted archives, builds offline and reads order A. |
| native | A Linux archive contains the CLI, shared library, headers, MIT license and relocatable pkg-config file. C11 and C++17 consumers compile against the installed prefix. The extracted CLI reads the same order. |
| go | A file-based module proxy serves a private prerelease ZIP. A fresh module cache uses the pinned WebSocket dependency from the local download cache. The consumer verifies the modules before building. |
| java | A JDK 17 consumer compiles against the staged client JAR and checksum-pinned Gson, then checks reads, reconnect and paging. |
| dotnet | A private NuGet source supplies the .NET 8 package. The check verifies the license, XML docs and portable symbols and restores a new application with an empty package cache. |

A successful run writes `installs.json` with the selected groups, source revision, host platform and SHA-256 digests. These files use development versions and private inputs. Release qualification still requires publisher-controlled signatures, a full dependency inventory, approved namespaces, supported platform installs and distribution through the intended registries.

## Implementation and release status

The [work package checklist](dx-progress.md) links to implementation evidence and tracks open acceptance work.

Base revision is the checkout pinned in the implementation kit. All extensions require explicit negotiation. Existing clients keep their JSON and binary paths. The read implementation has access checks, source bounds, filtering, exact counts, stable limited pages, explain and cancellation. The view implementation covers bounded single-source subscriptions, revisioned edits, ranked windows, retained changes and grouped measures. WAL, owner admission and local receipt logic are shared with ordinary writes. The insert predicate runs after retry lookup at the same owner serialization point as the mutation. The new conditional digest includes the supplied JSON image and expiration.

The live engine retains a bounded source map per application stream and polls the existing log. An update that preserves rank and membership replaces a single visible row. Rank changes, inserts, deletes and atomic envelopes recompute the bounded page. The broker can reject a busy snapshot. Durable stream recovery, synchronous transaction replication and lease handoff remain open. Subscription quotas, frame limits, unsupported operations and gaps must remain visible to callers.

The host checks cover the local read and view scenarios. Full SDK parity, package qualification, per-feature mixed-load benchmarks, 500-user trading desk, crash/restart guarantees, replica failure matrix and the sustained production soak are still open. A passing unit test or local run supplies no production capacity figure.
