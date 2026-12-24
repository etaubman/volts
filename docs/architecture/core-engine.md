# Core engine architecture

## Reference oracle (`volts-model`)

`volts-model` is a deterministic, sequential reference for keyed SOW mutations, filter evaluation, delivery modes (snapshot+live, delta, OOF/filter-exit), conflation, bookmarks, and gaps. Conformance tests and `volts-xtask verify` gates compare broker behavior to this oracle—never to an external reference broker binary unless explicitly attached.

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
    DEL["per-session mpsc delivery"]
    MET["/metrics counters"]
  end
  WS --> TR --> ENG
  ENG --> ORA
  ENG --> RT --> DEL
  ENG --> MET
  ADM --> ENG
```

### Per-topic `TopicRegistry`

- A **default topic** (`orders` in dev) shares the primary `Engine` attached at startup.
- Additional topic names get lazily created `Engine` instances (same generation, shared counters, optional shared `data_dir` for durable lanes).
- Admin `GET /admin/v1/topics` lists known topics; SOW and views APIs accept a `topic` query parameter.

### Publish → commit → fan-out

1. **Ingress** validates frames (`volts-protocol` limits), policy epoch, and reader isolation.
2. **Mutation** applies to `OracleState`; transitions drive SOW rows, deltas, and OOF removals when filters no longer match.
3. **Live views** (`volts-views::LiveViewStack`) maintain grouped views and join watermarks used by the console and SQL engine.
4. **Router** evaluates each subscription’s `Filter` using an inverted **subscription index** for sub-linear tail behavior (verified by `R6_TAIL`).
5. **Delivery** enqueues JSON wire messages per WebSocket session; conflation may coalesce rapid updates per subscription.

### Durable journal & checkpoints

When `--data-dir` is set:

- `DurableLane` opens a `volts-storage` partition under `<data_dir>/partition/`.
- Committed records append to segmented logs; checkpoints produce `checkpoint-*.snap` files.
- Service metadata (`service_snapshot.json`, derived stream state) persists alongside the partition.
- Recovery replays the contiguous committed prefix; torn tail frames are tolerated per R2 rules.

Checkpoints run on graceful persist paths; see [recovery runbook](../runbooks/recovery.md).

### Volatile replay

Without `data_dir`, the engine keeps a bounded **volatile partition log** for RESUME/bookmark replay within configured retention (`volatile_retention_entries` on `BrokerConfig`).

### Cluster / Raft (`volts-raft`, `volts-cluster`)

Optional `--cluster-dir` enables leader election and replicated metadata. Only nodes with a local `data_dir` campaign for leadership. Failover and quorum drills are covered by `V23` and [multi-site DR](../runbooks/multi-site-dr.md).

### SQL read-only admin engine

`POST /admin/v1/sql` accepts bounded, read-only SQL over current rows (plans exposed to the console SQL Studio). A query reads no further than its `LIMIT`, holds the topic for a bounded number of rows at a time, and `explain` reads no rows at all. Writes and DDL are rejected at the API.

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

- **TypeScript** (`clients/typescript`, `@volts/client`): browser and Node WebSocket client, snapshot epoch helper, reducers.
- **Rust** (`crates/volts-client`): `flux.bin.v1` decode and golden parity.
- **Other languages** under `clients/` participate in `R6_SDK` wire conformance when toolchains are installed.

See [protocol reference](../protocol.md).