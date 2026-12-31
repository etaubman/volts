# Desk Performance

This directory tracks the planned Desk Performance package. Default JSON sessions stay unchanged. New switches stay off until a later phase implements and enables them.

| Phase | Document |
| --- | --- |
| P00 | [Baseline](p00-baseline.md) · [Session and Stream inventory](p00-inventory.md) |
| P01 | [Opt-in behavior](p01-opt-in.md) · [ADR 0007](../decisions/0007-desk-performance-defaults.md) |
| P02 | [Independent oracles](p02-oracles.md) |
| P14 | [Shared-plan identity and shadow registry](p14-shared-plans.md) |
| P15 | [Shared ranked evaluator](p15-ranked-eval.md) |
| P16 | [Subscriber cursors and isolation](p16-shared-cursors.md) |
| Ledgers | [Tasks](Tasks.csv) · [Acceptance](Acceptance.csv) |

P00 records ground truth. It does not enable multi-topic publish, commit wake, view batches or shared plans. Proposed performance thresholds are not applied here.
