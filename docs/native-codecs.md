# Using SBE and Protobuf on a standalone broker

The broker can accept a fixed business record from a publisher, keep it as the authoritative image and deliver that same representation to a compatible subscriber. A JSON client on the same topic sees the same keys, versions and offsets. The feature is experimental and disabled by default. [Qualification status and remaining work](native-qualification.md) covers the release criteria.

## Run the quote example

Use Linux and the repository's pinned Rust toolchain. In a disposable checkout, start a loopback broker for the [sample quote](../spec/sbe/v1/quote.json).

```sh
cargo build --locked -p volts-broker --features native-codecs --bin volts-broker
target/debug/volts-broker --codec-registry --enable-protobuf --native-mixed \
  --topic-manifest spec/sbe/v1/quote.yaml \
  --codec-layout spec/sbe/v1/quote.layout.json
```

Omit `--enable-protobuf` to offer only SBE and JSON for this fixture. Stopping the process discards these memory rows. For persistent data, follow the [separate native journal procedure](native-storage.md). Use its journaled manifest, fingerprint and new root together.

On a second terminal, inspect the [offline layout](native-layouts.md) or use this JSON client with Python 3.11 and `websockets==16.0`. It reads a full-width quantity from the same owner used by both binary profiles.

```python
import json
from pathlib import Path
from websockets.sync.client import connect

with connect("ws://127.0.0.1:9000/v1/ws") as ws:
    def request(**message):
        ws.send(json.dumps(message))
        while True:
            reply = json.loads(ws.recv(timeout=5))
            if reply["op"] != "HEARTBEAT":
                return reply

    hello = request(op="HELLO", rid="1", versions=[1],
                    capabilities=["dx_extensions_v1", "dx_read_v1"])
    assert hello["op"] == "WELCOME" and "native" not in hello
    data = json.loads(Path("spec/sbe/v1/quote.json").read_text())
    ack = request(op="PUBLISH", rid="2", topic="quotes", key="ACME", data=data)
    assert ack["level"] == "APPLIED"
    row = request(op="GET", rid="3", topic="quotes", key="ACME")["row"]
    assert row["version"] == ack["offset"]
    assert row["data"]["size"] == "9007199254740993"
    print(row)
```

To exercise binary subscriptions and publications, run `./scripts/test-native-clients.sh`. This starts its own disposable brokers, generates Java classes from the checked-in XML and proto definitions, and tests both directions against Rust. The [wire guide](../spec/sbe/v1/README.md) covers prerequisites and message examples. The [Rust API](../crates/volts-client/README.md#experimental-sbe-and-protobuf) and [Java client](../clients/java/README.md) require explicit profile selection. The [TypeScript reference decoder](../clients/typescript/src/native_quote.ts) demonstrates exact browser-side values.

Rust and Java native clients require protocol version 1 in WELCOME and in the selected profile. A durable `volts.sbe.v1` publisher also checks version 1 and the DURABLE floor in `extensions.strict_receipt` before binding. Both clients reject duplicate JSON keys at any depth, trailing data and nesting beyond 32 levels. Generation and epoch are unsigned JSON integers. Receipt offsets and versions are decimal strings, even above 2⁶³.

If a write receives a malformed or ambiguous acknowledgment, the client blocks further sends on that publisher. This includes a matching ERROR with a missing or non-Boolean `retryable` field. Treat the outcome as unknown and reconcile the original producer tuple on a fresh connection.

## Reproduce the supplied AAPL trace

The [supplied schema](../spec/sbe/v1/provisional/quote.xml) belongs to the separate `md.quotes` topic. The 40-byte record uses template 1, schema 71, acting version 0 and two prices with six decimal places. Use the following command in place of the ACME broker above.

```sh
target/debug/volts-broker --codec-registry \
  --topic-manifest spec/sbe/v1/provisional/quote.yaml \
  --codec-layout spec/sbe/v1/aapl.layout.json
```

Select `volts.sbe.v1` and request `dx_extensions_v1` and `sbe_fixed_v1` in HELLO. Check `WELCOME.extensions.sbe_fixed_v1` before binding by manifest and layout hash. Use nonnumeric control request IDs. This profile uses metadata type `0x8001` and a `SUB_BOUND` response. The two `flux.*` binary profiles use `0x8051` and `ACCEPTED`. A socket cannot mix the two formats. The [interoperability instructions](../spec/sbe/v1/README.md) cover both.

Run the [seven-step trace](../spec/sbe/v1/provisional/trace.json) against a fresh in-process server with `cargo test --locked -p volts-broker --features native-codecs --test native_codecs supplied_seven_step`. This checks the supplied bid and ask, duplicate and conflicting retries, version conditions, delete, predecessor versions and exact delivery order.

## Operator choices

| Choice | Effect |
| --- | --- |
| Default build or no runtime codec flags | Original JSON service. Existing v1 fixtures and the library decoder keep their own contracts. |
| `--codec-registry` with one or more `--codec-layout FILE` and matching `--topic-manifest FILE` | Load the immutable catalog at startup. Only named topics are native. Unregistered memory topics remain JSON. |
| `--enable-protobuf` | Allow `flux.protobuf.v1` on descriptors with a Protobuf mapping. A Protobuf-first descriptor requires this reader on every restart. |
| `--native-mixed` | Also allow JSON data access, projections, DX reads and viewports for bound topics. With this off, only authorized binary sessions can publish and subscribe to those topics. |
| `--create-native-root` | Use once with a new empty `--native-data-dir`. Omit on every restart. |
| `--native-no-bind` | Disable binary subprotocol negotiation on a read-only recovery instance. Enable `--native-mixed` separately for authorized JSON access. |
| `--native-data-dir DIR` | Use a separate journal for each bound topic under a matching catalog. Only registered native topics can open for publication. Do not combine with `--data-dir`. |
| `--native-read-only` | Recover the same root with the same readers and reject new native writes. Stop the writer before opening the root. |

The layout's first codec determines storage. An SBE-only or Protobuf-only descriptor can also serve authorized JSON clients. The schema and approved sidecar must agree on field identities, widths, scalar ranges, exact decimal scale, presence and immutable keys. Reordering a codec list changes the identity. The default `events` topic and deprecated `orders` alias resolve to the same owner and grants. Declare the canonical name only.

Keep the administrative address private. Set up the broker's [authentication and TLS](operations/README.md) before using a network listener. Authorization precedes disclosure of a topic binding. A connection cannot select a layout by supplying a schema, URL or executable. A user with field or row restrictions must use JSON projection and authorized filters. Every policy revision invalidates native bindings and subscriptions. Reauthenticate if required, bind again and rebuild positions under the new grant. Discard any locally cached restricted rows.

## Supported operations

| Surface | Available on a bound generation |
| --- | --- |
| WebSocket | JSON without an offer or with `flux.json.v1`, explicit `flux.sbe.v1`, explicit `flux.protobuf.v1`. The supplied `volts.sbe.v1` profile is also available for SBE. Controls and receipts are JSON. Check the selected protocol and the corresponding WELCOME object before BIND. |
| Mutations | Full replacement, optional `expectedVersion`, delete, optional paired producer ID and positive sequence. In JSON use `PUBLISH` with `delete:true` and no data. A binary delete has an empty business body. |
| Receipts | Memory APPLIED. Native journals support WRITTEN and local DURABLE. A requested binary storage floor requires `strict_receipt`. JSON strict sessions request DURABLE on each publication. |
| Delivery | Snapshot then live, live only, replay then live. An explicit numeric bookmark is exclusive. `EPOCH` starts at the earliest retained position and `NOW` starts at the current cut. A numeric zero requests the entire history. |
| Filtering | Declared top-level fields, exact comparisons, Boolean combinations and IN. Typed predicates compare values in the declared type. A quoted literal in a text expression compares the wire string lexicographically. A configured single-field equality index accelerates matching and routes both old and new membership. An exhausted index reverts to scanning. |
| JSON reads | Negotiated GET, GET_MANY, COUNT, DESCRIBE_TOPIC, QUERY, QUERY_NEXT, QUERY_CANCEL and EXPLAIN_QUERY. A page cursor keeps the original generation, authorization revision and cut. Use literal filters. Parameterized plans and historical queries are unsupported. |
| Ranked windows | Single native topic on JSON, one sort field, ascending key as tie-breaker, up to 256 visible rows. MOVE_VIEWPORT reports changes from the previous slice at its processed cut. |
| Unavailable | Partial updates, TTL, mixed batches, transactions, delta bodies, multi-topic viewports, joins, queues, analytical export, replication, clustering and agent topics. Incompatible configurations fail at startup or the request receives an explicit error. |

The owner checks versions, producer retries and immutable fields against the previously committed image. A successful native replacement or delete uses its topic offset as the new version. Tombstones retain that version. An identical retry in a different encoding returns the original offset. Changing the key, version precondition or body under the same producer sequence is a conflict. When a receipt is lost, reconnect and reconcile the same mutation with the original producer tuple before issuing a new sequence.

A snapshot pins the images visible at its cut. Live events follow the end marker. A replay evaluates each saved preimage and postimage so the first event after a bookmark can be a FILTER_EXIT. A DELETE removes an in-filter key. Neither removal carries a business image. Do not advance a bookmark past an interrupted snapshot or replay.

### Optional display updates

Exact delivery is the default. A full-access subscription or single-topic viewport may explicitly allow replacement of pending quotes. For example, the following JSON request groups live quotes for 100 ms. A size of 7 is an additional protected event.

```json
{"op":"SUBSCRIBE","rid":"d","sid":"display","topic":"quotes","mode":"live","conflationScope":"replaceable_state","conflationMs":100,"criticalEvent":{"field":"/size","equals":"7"}}
```

The interval must be 1 to 60000 ms and defaults to 250 ms. Only the latest pending live upsert per key can replace an earlier ordinary quote in the same interval. The broker flushes pending changes in commit order before a protected change. It protects removals, Boolean `critical` markers, and terminal or alert statuses such as FILLED, CANCELED and REJECTED. Snapshots and replay stay exact. A field-restricted client cannot infer hidden status from a timer because this option is disabled for restricted grants.

## Limits and diagnostics

Use `GET /admin/v1/stats?topic=quotes` on the private admin listener. When native topics are configured, `codecRegistry` shows the effective catalog size and switches, successful binds, denial and mismatch counts, invalidated handles, malformed frames and invalid records. The counters have no client-controlled labels.

Inspect the entry in `topics`. `sbeInputs`, `protobufInputs` and `jsonInputs` count input processing independently of commit success. `jsonConversions` counts business output conversion. `sbeOutputs` and `protobufOutputs` count queued binary business images. `binaryIngressConversions` and `binaryEgressConversions` count translations between the two binary codecs in each direction. `receiptControls` counts owner acknowledgments separately from business data. `adminRefused` counts rejected attempts to read a native topic through a legacy admin path. Control serialization and receipts do not materialize a JSON business document. `projectionHits` counts reuse of an image at the same policy revision and selection. `snapshotRows`, `replayRows`, `liveRows`, `replaced`, `protected`, `heldBytes`, `slowReaders` and `journal` help distinguish backlog, representation changes and persistence lag. Use the topic's journal frontier to interpret receipts.

* Each topic retains at most 256 cached projections and 1 MiB of charged projection data. Readers pin bounded records and metadata against both per-reader and per-topic byte budgets. The live queue uses the delivery capacity plus configured backlog. Slow subscriptions terminate with `SLOW_CLIENT` and can resume from a processed bookmark.
* A snapshot, viewport build or DX scan examines at most 100000 candidates and 32 MiB of charged input, including filter misses. Replay has a 100000-record and 64 MiB scan ceiling with disk pages of at most 256 records and 4 MiB. A scan can fail earlier on time or pin limits. Narrow the requested scope or rebuild after `CURSOR_EXPIRED`. Treat `QUERY_BUDGET_EXCEEDED` and `BUSY` as an incomplete operation.
* The configured key cap includes deleted keys so that an old version cannot become current again. The implementation limits producer identities to 65536 per topic. See [recovery and retention](native-storage.md) for the exact retry window.
* A native journal can block its own commit lane during a strict sync or checkpoint. No cross-topic or replicated durability is implied. The [benchmark guide](native-bench.md) distinguishes measured codec work from end-to-end capacity.
