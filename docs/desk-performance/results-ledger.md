# Desk Performance results ledger

## Threshold ratification

| Field | Value |
| --- | --- |
| Date | 2026-12-31 23:34 GMT |
| Decision | Approve the thresholds as proposed. |
| Frozen file | [frozen-thresholds.json](frozen-thresholds.json) |
| Freeze check | `cargo test --locked -p volts-broker desk_performance::tests::frozen_thresholds_match_ratified_values` |

All 16 thresholds in the P00–P02 report were ratified unchanged. Do not edit a frozen value after a result.

P00 baseline numbers were recorded before this ratification. They remain ground truth and were not judged against the frozen thresholds.

## Capability advertisement

2026-12-31: advertise a Desk Performance capability only after that mode is implemented and passing its acceptance tests. This revision does not advertise `dx_multi_topic_publish_v1`, `dx_view_batch_v1`, or any other new Desk Performance capability, even when the matching switch is on.

## P04

P04 implements volatile independent-topic staging and advertises `dx_multi_topic_publish_v1` when the switch is on. Dispatch is still serial, so Track A benefit and rate-gate thresholds are not claimed here. Owner i9-13900KF WSL2 paired runs remain BLOCKED on this guest.

## P03

P03 is a behavior-preserving publish refactor. It does not activate independent-topic publish and does not claim the Track A benefit or rate-gate thresholds. Those measurements wait until the mode is implemented. Owner i9-13900KF WSL2 paired runs remain BLOCKED on this guest.
