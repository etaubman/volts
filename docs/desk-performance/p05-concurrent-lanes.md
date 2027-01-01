# P05 concurrent owner lanes

P05 dispatches independent topic runs concurrently after P04 staging. Replies still leave in session ordinal order. Default sessions stay serial.

## Dispatch

Ready topic runs become owned `commit_reusing` futures. At most eight lanes are in flight, matching the pilot bound. Each topic still has one active assignment. Byte-before-queue admission stays inside the existing lane.

While a slow lane is outstanding, the session keeps reading later publishes and can start other ready topics. A later ACK cannot pass an unfinished earlier ordinal. An unknown owner outcome closes the session without a later prefix.

The confirmation width is 8, fixed before measuring. The test-only width matrix uses serial, dispatch-only and grouped sends on identical single-topic, alternating, hot-key and stalled-topic traces. It checks session ordinals and every topic offset at widths 1, 2, 4, 8 and 16. With a held first topic, widths above one must reach the last topic before the first is released. This is a correctness comparison, with no speed ranking.

Each assignment owns its route lookup, input, trace tokens and ordinal list. A cold route can fail before submission and its errors occupy the corresponding slots. A dropped reply, inconsistent result vector, policy revision change during routing, shutdown or 30-second assignment timeout closes the connection. An already submitted write can still commit. Clients must reconcile unresolved requests before retrying. The broker never resubmits a lane. At 256 unreleased ordinals the session stops reading and continues polling owners.

## Acceptance

| ID | Test |
| --- | --- |
| P05-AC1 | `held_lane_a_lets_b_commit_without_crossing_a_reply` |
| P05-AC2 | `dropped_reply_after_commit_does_not_ack_through_the_gap` |
| P05-AC3 | `blocked_lane_backpressures_without_losing_later_completions` |

## Paired measurement

The [generated gate table](evidence/track-a-p05.md) reports the CPU benefit and descriptive ACK guardrail at 12,000 offered writes/s. The [raw volatile rounds](evidence/track-a-p05.json) identify the build by source revision and executable digest. Build with `cargo build --release --locked -p volts-broker --bin volts-broker`. Use Python 3.12 with websockets 16 and psutil 6.1.1. Run the recorded command with a new output path to preserve previous rounds.

```sh
node scripts/paired-bench.mjs --rescore docs/desk-performance/evidence/track-a-p05.json
node --test scripts/test-track-a-rescore.mjs
cargo test --locked -p volts-broker --lib track_a_tests -- --nocapture
cargo test --locked -p volts-broker --test desk_performance_p04 --test desk_performance_p05
```

The publisher sends 128 writes per burst per socket, rotating through 40 topics. Two publishers share one schedule. The deadline for each burst is independent of previous ACKs. Latency runs from scheduled arrival to decoded ACK, so late generation and queueing remain visible. Every response must have the expected request ID, level and monotonic per-publisher topic offset. The combined topic ledger must have no duplicates or gaps. Every arm checks negotiated mode and staging totals, including warmup. Broker CPU includes user and system time through drain, excluding startup and warmup. Memory is sampled at the end of each arm.

Two control/control pairs precede five alternating pairs. The scorer compares median CPU seconds per million ACKs and median worst-publisher p99. Small-n p99 is descriptive. The first noise arm overlapped local tests and showed an extreme tail. Keep both noise pairs and every adverse round. Fixed-rate tests cannot establish a capacity gain or full desk qualification.

## Rollback

Turn `--multi-topic-publish` off, or keep the switch on with serial clients that omit `independentTopics`.
