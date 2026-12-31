# Desk Performance

This directory tracks the planned Desk Performance package. Default JSON sessions stay unchanged. New switches stay off until a later phase implements and enables them.

| Phase | Document |
| --- | --- |
| P00 | [Baseline](p00-baseline.md) · [Session and Stream inventory](p00-inventory.md) |
| P01 | [Opt-in behavior](p01-opt-in.md) · [ADR 0007](../decisions/0007-desk-performance-defaults.md) |
| P02 | [Independent oracles](p02-oracles.md) |
| P10 | [Latest-state protocol](p10-latest-state.md) · [ADR 0008](../decisions/0008-latest-state-view-batches.md) |
| P11 | [Internal latest-state sink](p11-internal-sink.md) |
| Ledgers | [Tasks](Tasks.csv) · [Acceptance](Acceptance.csv) |

P00 records ground truth. It does not enable multi-topic publish, commit wake, view batches or shared plans. Proposed performance thresholds are not applied here.
