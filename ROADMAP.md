# Volts release roadmap

**Weekly release cadence:** Volts ships at least one **pinned weekly tag** every week. Each tag publishes **release notes** and **reproducible benchmark deltas** on the same harnesses, so you can see throughput and latency momentum week over week.

That cadence targets low-latency, high-throughput primitives for real-time trading desktops and live state engines: State-of-the-World (SOW) and live view servers, durable Raft HA, multi-language SDKs, and reproducible benchmarks.

Browse the same roadmap on the [user guide](https://volts.ethantaubman.com/#roadmap).

## Planned packages

Three packages are planned. None of them has shipped. This checkout records no new throughput, latency, CPU or desk-capacity measurement for these packages.

| Order | Package | Status |
| --- | --- | --- |
| 1 | Desk Performance | Planned. Work starts at P00 (pin the checkout and establish ground truth). |
| 2 | Native SBE profile | Planned after Desk Performance. Its baseline and ADR phases P00–P01 may run alongside Desk Performance. |
| 3 | Protocol Buffers profile | Planned after Native SBE P05 and P06. |

### 1. Desk Performance

Planned. Nineteen phases cover a baseline (P00–P02) and four opt-in tracks: multi-topic publish batching, event-driven live subscription processing, pre-serialization conflation with viewport batches, and shared live query execution. Existing JSON sessions keep the current publish order, receipts and exact delivery unless a later change is negotiated and enabled. Every new switch stays off by default. Proposed performance thresholds in the package are decisions to ratify before measurement. They are not results.

### 2. Native SBE profile

Planned after Desk Performance. The package would add an explicitly negotiated binary profile for operator-registered topics. Existing JSON sessions stay the default. Native SBE P00–P01 (baseline and ADR) may run alongside Desk Performance. This repository currently contains no SBE implementation and no SBE measurement.

### 3. Protocol Buffers profile

Planned after Native SBE P05 (connection negotiation) and P06 (native publication with the topic owner). This repository currently contains no Protocol Buffers implementation and no Protocol Buffers measurement.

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
