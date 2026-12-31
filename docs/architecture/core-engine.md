# Core engine architecture

Follow a write from the [client session](../wire-examples.md) to the current state of the world (SOW), its subscribers and the journal. A topic's current rows answer “what matches now?” Its retained history answers “what changed since my last offset?”

## Reference oracle (`volts-model`)

`volts-model` is a deterministic, sequential reference for keyed SOW mutations, filter evaluation, delivery modes (snapshot+live, delta, OOF/filter-exit), conflation, bookmarks, and gaps. Conformance tests and `volts-xtask verify` compare broker behavior with this oracle. An external comparison requires a separately configured reference broker.

## Broker pipeline (`volts-broker`)

```mermaid
flowchart LR
  subgraph ingress
    WS["WebSocket /v1/ws\nflux.json.v1"]
    ADM["Admin HTTP\n/admin/v1/*"]
  end
  subgraph core
    TR["TopicRegistry"]
    ENG["Engine per topic"]
    ORA["OracleState + LiveViewStack"]
    RT["SubscriptionRouter"]
  end
  subgraph egress
    DEL["Per-session delivery queue"]
    MET["/metrics counters"]
  end
  WS --> TR --> ENG
  ENG --> ORA
  ENG --> RT --> DEL
  ENG --> MET
  ADM --> ENG
```

### Per-topic `TopicRegistry`

- A **default topic** (`events` in dev) shares the primary `Engine` attached at startup. The previous name `orders` is a deprecated alias for one release.
- Additional topic names get lazily created `Engine` instances (same generation, shared counters, optional shared `data_dir` for durable lanes).
- Admin `GET /admin/v1/topics` lists known topics. SOW and views APIs accept a `topic` query parameter.

### Publish → commit → fan-out

1. The [session](../../crates/volts-broker/src/server.rs) validates the frame, checks policy and resolves the topic through [`TopicRegistry`](../../crates/volts-broker/src/topic_registry.rs).
2. The [engine](../../crates/volts-broker/src/engine.rs) applies the mutation to the keyed state. A new commit assigns an offset. The current row carries that version until the key changes again.
3. Active [views](../../crates/volts-broker/src/view_build.rs) maintain group results and join watermarks. The broker can build a view on demand from existing state.
4. The [router](../../crates/volts-broker/src/routing.rs) uses a subscription index to narrow the candidate set when possible. It must consider both the previous and current row. A working order that becomes filled still needs a `REMOVE` for subscribers matching its previous state.
5. [Delivery](../../crates/volts-broker/src/subscriber_delivery.rs) queues frames per session. A snapshot or replay holds later updates behind its end marker. Conflation can combine updates for a key. A subscriber that falls behind follows its [slow-consumer policy](../protocol.md#slow-consumers).

The publisher's receipt and the subscriber's event have separate paths. A reader can observe a change before the publisher receives its [acknowledgement](../RECEIPT_LEVELS.md).

### Durable journal & checkpoints

With `--data-dir`, [`DurableLane`](../../crates/volts-broker/src/durable_lane.rs) opens a [storage partition](../../crates/volts-storage/) for each durable topic.

| Location | Contents |
|---|---|
| `<data_dir>/partition/` | Default topic's segmented journal and `checkpoint-*.snap` files |
| `<data_dir>/topics/<topic>/partition/` | Separate journal and checkpoints for an additional topic |
| `service_snapshot.json` beside the partition | Service metadata including derived stream state |

[Checkpoints](../protocol.md#checkpoints) run in the background and at graceful shutdown. Recovery loads a checkpoint and replays the contiguous committed prefix. The [storage format](../decisions/0004-r2-storage-format.md) defines when a torn tail is recoverable. Follow the [recovery runbook](../runbooks/recovery.md) after a failure.

### Volatile replay

Without `--data-dir`, the engine retains a bounded in-memory history controlled by `BrokerConfig.volatile_retention_entries`. A subscriber can [replay after a saved offset](../wire-examples.md#bookmarks-and-replay) while that history remains available. Rebuild from a fresh snapshot after retention expires or the in-memory broker restarts.

### Cluster / Raft (`volts-raft`, `volts-cluster`)

The running broker uses [primary-to-replica log shipping](../../crates/volts-broker/src/replication.rs) with `--replicate-from`. A primary can [wait for one replica](../protocol.md#leadership-fencing-and-sync-ack) to write an offset. The optional [`--cluster-dir` harness](../../crates/volts-broker/src/cluster.rs) coordinates leadership with a shared `leader.lock` and `leader.json`. Only nodes with a local data directory campaign.

[`volts-raft`](../../crates/volts-raft/) and [`volts-cluster`](../../crates/volts-cluster/) provide a separate deterministic consensus model and fault harness for `V23`. See the [consensus decision](../adr/0005-consensus.md) and [multi-site recovery guide](../runbooks/multi-site-dr.md).

### SQL read-only admin engine

`POST /admin/v1/sql` runs bounded, read-only queries over current rows. The broker reads rows in chunks to limit how long it holds the topic. `LIMIT` bounds the result size. A selective filter can require scanning many more rows. Use `explain` to inspect the plan without reading rows. The API rejects writes and DDL.

### Tail-latency optimizations

| Mechanism | Location | Gate |
|---|---|---|
| Inverted subscription index | `volts-model::SubscriptionIndex` | `R6_TAIL` |
| Filter-exit (OOF) fan-out regression tests | `volts-broker` integration tests | `R6_TAIL` |
| Wire fast lane (pooled frames, sharded topics, fan-out coalesce) | `volts-broker::fastpath` | `W9_HOTPATH`, `wave9_hotpath` tests |
| Reusable binary codec + fast bookmarks | `volts-protocol::wave9` | `wave9_hotpath` tests |
| Agent-bus dispatch scratch | `volts-agent::wave9` | `wave9_hotpath` tests |
| Instrumentation histograms | `volts-instrument::wave9` | `W9_HOTPATH`, evidence JSON under `target/evidence/` |

## Client SDKs

The [runnable examples](../../examples/README.md) cover live JSON sessions across languages. The [TypeScript client](../../clients/typescript/) supports browser and Node sessions, snapshot helpers and reducers. The [Rust client](../../crates/volts-client/) follows leader changes and supports pipelined writes. Several clients also check `flux.bin.v1` golden frames under `R6_SDK`. See the [protocol reference](../protocol.md) for the distinction between live sessions and codec fixtures.
