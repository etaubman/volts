# ADR 0007: Desk Performance default decisions

**Status:** Accepted as the P01 engineering default. Performance thresholds ratified and frozen.  
**Date:** 2026-12-31  
**Threshold ratification:** 2026-12-31 23:34 GMT. Ethan Taubman: "Approve the thresholds as proposed."

## Context

Desk Performance plans four opt-in tracks: multi-topic publish batching, event-driven live subscription processing, pre-serialization conflation with viewport batches, and shared live query execution. Existing `flux.json.v1` sessions already define publish order, receipts and exact delivery. Cross-topic execution can change what another observer sees even when ACK order is preserved.

## Decision

- Keep the existing serial order by default. A topic change still flushes the previous publish run.
- Cross-topic batching requires explicit consent: broker flag, `dx_extensions_v1`, a positive `dx_multi_topic_publish_v1` entry, and an independent-topics declaration on the request.
- Keep every protected event. Changefeeds, fills and policy transitions stay exact.
- Only an opted-in state query may skip intermediate replaceable quotes. That path needs server eligibility, `dx_view_batch_v1` and a per-request latest-state selection. This revision does not emit those frames.
- Every new switch is off by default: `--multi-topic-publish`, `--dx-commit-wake`, `--dx-view-batches`, `--dx-share-plans`, `--dx-plan-shadow`.
- `dx_view_batches` and `dx_share_plans` require `dx_commit_wake`. `dx_plan_shadow` requires `dx_share_plans`. Unsupported combinations fail startup.
- Declared capability stays separate from per-request activation. An unnegotiated new-mode field is rejected with `UNSUPPORTED_CAPABILITY` before any write or subscription change.
- Advertise a new capability only after that mode is implemented and passing its acceptance tests. P04 advertises `dx_multi_topic_publish_v1` when `--multi-topic-publish` is on. `dx_view_batch_v1` and the other unimplemented Desk Performance capabilities stay unadvertised.
- Hot-path Desk Performance tracing stays off unless `VOLTS_DESK_TRACE=on`.
- The 16 Desk Performance thresholds are ratified unchanged and frozen in `docs/desk-performance/frozen-thresholds.json`. Do not edit a frozen value after a result.

## Consequences

Default JSON clients keep the previous publish, subscribe, replay and receipt path. Enabling a flag without a matching implemented mode is idle and does not change WELCOME. Later phases may advertise a capability only after that mode works. They may not change these defaults without a new decision.

P00 baseline numbers were recorded before ratification and were not judged against the frozen thresholds. Later measurements use the frozen values in the results ledger.

## Rollback

Leave every new switch off. Default brokers then match the pre-P01 negotiation and fixture behavior.
