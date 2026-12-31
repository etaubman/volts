# Volts release roadmap

**Weekly release cadence:** Volts ships at least one **pinned weekly tag** every week. Each tag publishes **release notes** and **reproducible benchmark deltas** on the same harnesses, so you can see throughput and latency momentum week over week.

That cadence targets low-latency, high-throughput primitives for real-time trading desktops and live state engines: State-of-the-World (SOW) and live view servers, durable Raft HA, multi-language SDKs, and reproducible benchmarks.

Browse the same roadmap on the [user guide](https://volts.ethantaubman.com/#roadmap).

## Combined performance plan

One plan, in execution order. Status is planned, in progress or shipped. This checkout records no new throughput, latency, CPU or desk-capacity measurement for these rows. Proposed thresholds are not results.

| Order | Package | Status |
| --- | --- | --- |
| 1 | Desk Performance P00–P18, tracks A–D | in progress |
| 2 | Enhancements 05–15 P19–P56, including SBE S00–S16 and protobuf under E05 | planned |

### Desk Performance P00–P18

| Order | Phase | Track | Work | Status |
| --- | --- | --- | --- | --- |
| 1 | P00 | Foundation | Pin checkout and establish ground truth | in progress |
| 2 | P01 | Foundation | Freeze opt-in behavior and observability | in progress |
| 3 | P02 | Foundation | Build independent event, load and display oracles | planned |
| 4 | P03 | A | Separate publish preparation from ordered release | planned |
| 5 | P04 | A | Stage already available input by topic | planned |
| 6 | P05 | A | Run independent owner lanes concurrently | planned |
| 7 | P06 | A | Qualify journaled writes and receipt boundaries | planned |
| 8 | P07 | B | Publish a complete per-generation change signal | planned |
| 9 | P08 | B | Drain exact DX streams without periodic polling | planned |
| 10 | P09 | B | Enforce fairness, cancellation and protected delivery | planned |
| 11 | P10 | C | Ratify latest-state protocol and client compatibility | planned |
| 12 | P11 | C | Conflate typed quote changes at a complete cut | planned |
| 13 | P12 | C | Encode and deliver atomic viewport batches | planned |
| 14 | P13 | C | Validate timing, viewport edits and critical traffic | planned |
| 15 | P14 | D | Define safe shared-plan identity and lifecycle | planned |
| 16 | P15 | D | Share the source cursor and ranked evaluator | planned |
| 17 | P16 | D | Switch exact subscribers and isolate slow members | planned |
| 18 | P17 | C+D | Combine shared execution with timed output | planned |
| 19 | P18 | Integration | Qualify the integrated broker and pilot rollback | planned |

### Enhancements 05–15 P19–P56

SBE S00–S16 stays behind an explicit capability. Protobuf is a future adapter under E05 pluggable codecs. JSON remains the default session.

| Order | Phase | Track | Work | Status |
| --- | --- | --- | --- | --- |
| 20 | P19 | E00 | Freeze the integration baseline | planned |
| 21 | P20 | E00 | Build a common correctness and timing harness | planned |
| 22 | P21 | E05 | Define and bind the codec registry | planned |
| 23 | E05 | E05 | Protobuf adapter under pluggable codecs | planned |
| 24 | S00 | E05 | Freeze the baseline and reproduce the controls | planned |
| 25 | S01 | E05 | Freeze the VOLTS SBE profile and reference vectors | planned |
| 26 | S02 | E05 | Build a bounded binary envelope reader and writer | planned |
| 27 | S03 | E05 | Compile operator-owned layouts and lock schema identity | planned |
| 28 | S04 | E05 | Implement the fixed-block codec and exact field adapter | planned |
| 29 | S05 | E05 | Negotiate the connection and bind authorized handles | planned |
| 30 | P22 | E05 | Connect typed data and transport-neutral bindings | planned |
| 31 | S06 | E05 | Integrate native publication with the single topic owner | planned |
| 32 | S07 | E05 | Deliver native snapshots, live rows and memory replay | planned |
| 33 | S08 | E05 | Bind filters and indexes to native fields | planned |
| 34 | S09 | E05 | Enable mixed JSON and SBE with policy-safe conversion | planned |
| 35 | S10 | E05 | Extend views, viewports and critical-event delivery | planned |
| 36 | S11 | E05 | Version native journal records and implement local receipt floors | planned |
| 37 | S12 | E05 | Recover, checkpoint and replay across the storage boundary | planned |
| 38 | S13 | E05 | Ship independently verified Rust and Java clients | planned |
| 39 | S14 | E05 | Build paired performance instrumentation and enforce budgets | planned |
| 40 | S15 | E05 | Qualify the standalone release and rehearse deployment | planned |
| 41 | P23 | E05 | Qualify mixed delivery and persistent compatibility | planned |
| 42 | S16 | E05 | Extend explicit capability boundaries after standalone qualification | planned |
| 43 | P33 | E09 | Inventory payload copies and ownership | planned |
| 44 | P34 | E09 | Promote immutable payloads across owner and storage | planned |
| 45 | P35 | E09 | Share fan-out and replay bodies safely | planned |
| 46 | P24 | E06 | Model partition identity and mailbox cost | planned |
| 47 | P25 | E06 | Execute bounded core-affine owner pools | planned |
| 48 | P26 | E06 | Fence transfers and prove explicit key partitions | planned |
| 49 | P45 | E13 | Extract the semantic session and stream decoder | planned |
| 50 | P46 | E13 | Connect TCP, TLS and Rust client | planned |
| 51 | P47 | E13 | Prove stream parity and transport economics | planned |
| 52 | P27 | E07 | Qualify Linux rings and authenticated handoff | planned |
| 53 | P28 | E07 | Route shared-memory sessions through the broker | planned |
| 54 | P29 | E07 | Qualify Aeron IPC and full transport comparisons | planned |
| 55 | P30 | E08 | Choose column layouts and cut semantics | planned |
| 56 | P31 | E08 | Apply committed deltas and publish immutable roots | planned |
| 57 | P32 | E08 | Route exact snapshots and rebuild under pressure | planned |
| 58 | P42 | E12 | Compile scalar mask programs | planned |
| 59 | P43 | E12 | Introduce guarded vector kernels | planned |
| 60 | P44 | E12 | Select kernels by workload and capability | planned |
| 61 | P36 | E10 | Register revisioned materializations | planned |
| 62 | P37 | E10 | Maintain aggregates, joins and windows by delta | planned |
| 63 | P38 | E10 | Publish, recover and retire materialized revisions | planned |
| 64 | P39 | E11 | Trace durable boundaries and static policy | planned |
| 65 | P40 | E11 | Implement bounded early group commit | planned |
| 66 | P41 | E11 | Prove persistence under crashes and overload | planned |
| 67 | P48 | E14 | Measure pressure and simulate policy | planned |
| 68 | P49 | E14 | Adapt ready-prefix drains and admission | planned |
| 69 | P50 | E14 | Stabilize batching with persistence and desk traffic | planned |
| 70 | P51 | E15 | Build a reproducible topology and capability manifest | planned |
| 71 | P52 | E15 | Apply role-aware placement and bounded profiles | planned |
| 72 | P53 | E15 | Validate host-specific profiles | planned |
| 73 | P54 | E00 | Integrate qualified feature combinations | planned |
| 74 | P55 | E00 | Conduct endurance, recovery and rollback drills | planned |
| 75 | P56 | E00 | Issue an evidence-based release decision | planned |

## Shipped releases (`v0.1.0` – `v0.1.4`)

### v0.1.0

Standalone broker plus SOW/view-server engine, zero-scan priority framing, and verified benchmarks:

| Scenario | Throughput |
| --- | --- |
| Raw publish | 640.5k/s |
| Lossless volatile, 1 subscriber | 310.3k/s |
| Lossless volatile, 10 subscribers | 238.4k/s |
| Durable, 1 subscriber | 213.0k/s |

Additional verified result: 96–97% wire reduction on 30–40 user Trading Floor view workloads.

### v0.1.1

- Multiplexed Python session client (`rid`/`sid` dispatch, per-stream `SNAPSHOT_END`)
- Wasmtime epoch-interrupted wall timeouts and module cache
- Explicit cluster leader health polling

### v0.1.2

- Independent conformance and parity seed traces
- Thread-local zero-allocation benchmark gating
- Strict JSON Schema codegen subset
- Scoped shared-memory handoff and embedded subscriptions
- Broker-backed CLI mode
- Full durable work-queue snapshot and lease recovery

### [v0.1.3](https://github.com/etaubman/volts/releases/tag/v0.1.3)

Raft/cluster joint-consensus hardening; Python and multi-language binding hardening; public roadmap; documentation site fixes.

### v0.1.4 — 31 Dec 2026

Broker throughput and subscriber-scaling work already on `main`, opt-in negotiated application APIs, paced-driver diagnostics, and checkpoint crash-consistency fixes. Transactions, named queues, query indexes, exact history, topic manifests, and read-field allowlists stay off unless an operator enables them. Existing `flux.json.v1` sessions keep the previous publish, subscribe, replay, and receipt path unless the client offers `dx_extensions_v1` and the matching capability. The first transaction is a one-way journal upgrade. See [docs/releases/v0.1.4.md](docs/releases/v0.1.4.md).

The December 2026 WSL2 scorecard on an i9-13900KF is the last published measurement set ([details](docs/operations/wsl2-performance.md)). The owner-hardware paired comparison for this release did not pass the formal gate. The 500-user desk screen is not qualified. No 24-hour soak was run.

| Scenario | Target (Next) | Measured (WSL2) |
| --- | --- | --- |
| Raw publish | 750k/s | 1,019k/s |
| Volatile, 1 subscriber | 400k/s | 1,004k/s |
| Durable, 1 subscriber | 300k/s | 542k/s |
| Volatile, 10 subscribers | 250k/s | 668k/s |
| Durable, 10 subscribers | 225k/s | 409k/s |
| Delivery p99 · 1 reader · 200k/s | ≤400 µs | 124 µs |
| Delivery p99 · 10 readers · 200k/s | ≤400 µs | 256 µs |
| Memory replay | 2.5M/s | 6.0M/s |

Reproducible paired-round benchmark harnesses ship in `scripts/roadmap_bench.py`, `scripts/roadmap_scale.py`, and `scripts/paired-bench.mjs`.

## Upcoming weekly releases (`v0.1.5` → `v0.2.0`)

### v0.1.5 — Live view-server and desktop primitives

- Incremental server-side aggregations and group-by views
- Deterministic sort-order stability
- Viewport-scoped delta subscriptions with coalesced frame caps
- Presentation-age and freshness metadata
- Snapshot-to-live handoff cursors
- Backpressure-isolated slow-consumer shedding for high-density multi-panel desktops

### v0.1.6 — Multi-language SDK parity and developer experience

- Full async session parity across Rust, JavaScript/TypeScript (WebSocket), Python, C/C++, Java, and C#
- Packaged Linux, macOS, and Windows release binaries
- Quickstart templates and interactive docs examples

### v0.2.0 — Production HA and stretch performance bar

- Multi-node Raft snapshot compaction and follower catch-up
- Rolling upgrades
- Prometheus and OpenTelemetry observability dashboards
- **Stretch** benchmark targets:

| Scenario | Target |
| --- | --- |
| Raw publish | 1.0M/s |
| Volatile, 1 subscriber | 600k/s |
| Durable, 1 subscriber | 500k/s |
| Volatile 200k p99 | ≤150 µs |
| Memory replay | 5.0M/s |

## Related reading

- [Repository statistics](docs/REPOSITORY_STATS.md)
- [WSL2 measurements and proposed subscriber scaling budgets](docs/operations/wsl2-performance.md)
- [Performance benchmarks](https://volts.ethantaubman.com/#performance) in the user guide
- [Requirements](docs/REQUIREMENTS.md) and [engineering addendum](docs/ADDENDUM-01.md) in this repository
