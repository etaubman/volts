# Desk Performance

This directory tracks the planned Desk Performance package. Default JSON sessions stay unchanged. New switches stay off until a later phase implements and enables them.

| Phase | Document |
| --- | --- |
| P00 | [Baseline](p00-baseline.md) · [Session and Stream inventory](p00-inventory.md) |
| P01 | [Opt-in behavior](p01-opt-in.md) · [ADR 0007](../decisions/0007-desk-performance-defaults.md) |
| P02 | [Independent oracles](p02-oracles.md) |
| P03 | [Publish preparation and ordered release](p03-publish-stage.md) |
| P04 | [Independent-topic staging](p04-topic-staging.md) |
| P05 | [Concurrent owner lanes](p05-concurrent-lanes.md) |
| P06 | [Journaled writes and receipt boundaries](p06-journal-receipts.md) |
| P07 | [Complete change signal](p07-commit-signal.md) |
| P08 | [Event-driven exact drain](p08-event-drain.md) |
| P09 | [Fairness and protected delivery](p09-fairness.md) |
| P10 | [Latest-state protocol](p10-latest-state.md) · [ADR 0008](../decisions/0008-latest-state-view-batches.md) |
| P14 | [Shared-plan identity and shadow registry](p14-shared-plans.md) |
| P15 | [Shared ranked evaluator](p15-ranked-eval.md) |
| Ledgers | [Tasks](Tasks.csv) · [Acceptance](Acceptance.csv) · [Results](results-ledger.md) · [Frozen thresholds](frozen-thresholds.json) |

P00 records ground truth. It does not enable multi-topic publish, commit wake, view batches or shared plans. Thresholds were ratified on 2026-12-31 23:34 GMT and frozen. P00 numbers were not judged against them.
