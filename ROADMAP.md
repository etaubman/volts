# Volts release roadmap

**Weekly release cadence:** Volts ships at least one **pinned weekly tag** every week. Each tag publishes **release notes** and **reproducible benchmark deltas** on the same harnesses, so you can see throughput and latency momentum week over week.

That cadence targets low-latency, high-throughput primitives for real-time trading desktops and live state engines: State-of-the-World (SOW) and live view servers, durable Raft HA, multi-language SDKs, and reproducible benchmarks.

Browse the same roadmap on the [user guide](https://volts.ethantaubman.com/#roadmap).

## Shipped foundation (`v0.1.0` – `v0.1.2`)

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

## Upcoming weekly releases (`v0.1.3` → `v0.2.0`)

### v0.1.3 — Consensus and client wire hardening _(in progress)_

- Strict Raft pending-vs-committed request separation
- Cross-leader idempotent retries
- Fail-closed atomic on-disk vote persistence
- Cluster fault-model election and joint voter-set membership transitions
- Python client monotonic send/snapshot deadlines and structured disconnect recovery
- Strict JSON, UTF-8, and fixture validation across C, C++, Java, and C# bindings

### v0.1.4 — Next throughput and tail-latency milestone

Paced-driver latency diagnostics, batch-coalescing and lock-free fan-out tuning targeting the **Next** performance bar:

| Scenario | Target |
| --- | --- |
| Raw publish | 750k/s |
| Volatile, 1 subscriber | 400k/s |
| Durable, 1 subscriber | 300k/s |
| Volatile, 10 subscribers | 250k/s |
| Durable, 10 subscribers | 225k/s |
| Volatile 200k p99 | ≤400 µs |
| Memory replay | 2.5M/s |

Reproducible paired-round benchmark harnesses.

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

- [WSL2 measurements and proposed subscriber scaling budgets](docs/operations/wsl2-performance.md)
- [Performance benchmarks](https://volts.ethantaubman.com/#performance) in the user guide
- [Requirements](docs/REQUIREMENTS.md) and [engineering addendum](docs/ADDENDUM-01.md) in this repository
