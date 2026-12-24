# Wave 9 — VOLTS hot-path performance and latency budgets

Wave 9 tightens the publish → SOW upsert → subscription fan-out → WebSocket delivery path inside `control-plane/volts/`. Budgets are enforced by in-crate micro-benchmarks and burst tests (`cargo test wave9`).

## Hot-path optimizations

| Area | Mechanism | Location |
| --- | --- | --- |
| Zero-copy / reduced allocation | Reusable binary frame buffer; pooled JSON body buffers; thread-local agent-bus scratch | `volts-protocol::wave9`, `volts-broker::fastpath`, `volts-agent::wave9` |
| Topic routing | Pre-parsed [`TopicKey`](../crates/volts-types/src/topic_key.rs); 16-way sharded extra-topic engines | `volts-types`, `volts-broker::fastpath::ShardedTopicEngines` |
| SOW fan-out | Per-window keyed coalescer before delivery | `volts-broker::fastpath::SowFanoutCoalescer` |
| Wire codec | `ReusableFrameBuffer::encode_frame` + borrowed payload view | `volts-protocol::wave9` |
| Telemetry | p50 / p95 / p99 / p99.9 recorders per stage | `volts-instrument::wave9::HotPathTelemetryBuilder` |
| Backpressure | Bounded burst queues with drop-oldest and reject policies | `volts-instrument::wave9::BoundedBurstQueue` |
| Agent bus | `AgentDispatchScratch` + broker `encode_agent_bus_json` TLS fast path | `volts-agent::wave9`, `volts-broker::ai_wiring` |

## Latency budgets (strict release targets)

Debug builds multiply p99 ceilings (~40×) so CI under CPU contention does not flake; tests still record exact p50/p99/ops-per-sec and enforce throughput floors to catch catastrophic regressions.

| Bench | Strict p99 (µs) | Throughput floor (ops/s) |
| --- | ---: | ---: |
| `fast_route_pool` | 25 | 50,000 |
| `burst_queue_offer` | 15 | — |
| `bin_reusable_encode` | 35 | 80,000 |
| `sub_router_candidates` | 40 | 40,000 |
| `fanout_coalesce` | 30 | — |
| `topic_shard_lookup` | 5 | — |
| `agent_bus_dispatch` | 120 | 25,000 |

## Run benchmarks and regression tests

From the vendored VOLTS workspace:

```bash
cd control-plane/volts
cargo test --workspace wave9_hotpath -- --nocapture
cargo test --workspace wave9_backpressure
cargo run --locked -p volts-xtask --release -- verify --id W9_HOTPATH
```

Use `--release` on the xtask gate for representative throughput; debug `cargo test` still enforces relaxed ceilings.

Evidence directory: `target/evidence/W9_HOTPATH/manifest.json`.

## Related gates

- **B01–B08** — Oracle characterize (throughput ceilings): [`PERFORMANCE_BENCHMARKS.md`](PERFORMANCE_BENCHMARKS.md)
- **R6_TAIL** — Subscription index tail latency vs naive baseline
- **X01** — Pooled fast route allocation stability (`volts-instrument::fastpath`)