# P00 inventory: Session, Stream, receipts and tests

This inventory records current behavior at the P00 baseline. It does not change Session or Stream.

Reviewed pin: `8dd456258e3025d7f10b0fee8da3619221057061`. Entry points below were re-read on this checkout.

## Publish barriers

`Session::queue_publish` in `crates/volts-broker/src/server.rs` flushes the previous run when `run_topic` changes. Consecutive publishes to one topic stay in one run until the run budget fills. A topic change, a non-publish command, and the end of the inbound turn drain that run.

Same-topic FIFO stays with the topic owner. Cross-topic visibility currently follows serial session order because a topic change flushes before the next topic starts.

Default topic alias: `events` is the default. `orders` maps to that owner while the alias is enabled (`crates/volts-broker/src/defaults.rs`, `crates/volts-broker/tests/default_topic_alias.rs`).

## Live stream wait

`crates/volts-broker/src/server/dx/live.rs` arms a 20 ms interval in the stream loop. Exact changefeeds and ranked queries currently wait on that clock unless a frame is already available.

## Receipts and entitlements

Receipt levels are documented in `docs/RECEIPT_LEVELS.md`. Default sessions treat `receipt` as advisory. Strict local durability requires `strict_receipt` plus `dx_extensions_v1` and a `DURABLE` floor.

Authorization uses the existing principal, topic grant and optional read-field allowlist. Hidden fields and cross-desk denial stay in force. Desk Performance later work must keep those checks.

## Tests that later Session or Stream changes must keep passing

| Area | Current test |
| --- | --- |
| Strict receipt barrier | `strict_local_receipt_barrier_orders_outstanding_waits` in `crates/volts-broker/src/server.rs` |
| Split owner holds | same file, split-hold tests near the strict receipt cases |
| DX live rank | `live_revision_and_rank_are_atomic` in `crates/volts-broker/tests/dx_integration.rs` |
| Changefeed | DX integration changefeed cases |
| Default topic alias | `crates/volts-broker/tests/default_topic_alias.rs` |
| Desk driver | `scripts/dx_desk_load.py` (leave unmodified) |
| Trading-floor mesh | `crates/volts-broker/src/bin/volts_stress_bench/trading_floor.rs` clamps 25–40 users |

## Characterization

`scripts/desk_p00_baseline.py` records one exact `SUBSCRIBE_CHANGES` stream and one ranked `SUBSCRIBE_QUERY` at a known cut on topic `events`. The committed summary is in `docs/desk-performance/p00-baseline.md`.
