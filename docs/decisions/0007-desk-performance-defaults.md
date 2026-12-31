# ADR 0007: Desk Performance default decisions

**Status:** Accepted as the P01 engineering default. Proposed performance thresholds remain unratified.  
**Date:** 2026-12-31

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
- A negotiated new-mode field is also rejected in this revision with `UNSUPPORTED` until a later phase implements the path. No new data frames are emitted.
- Hot-path Desk Performance tracing stays off unless `VOLTS_DESK_TRACE=on`.

## Consequences

Default JSON clients keep the previous publish, subscribe, replay and receipt path. Enabling a flag without a matching request is idle. Later phases may implement the advertised modes. They may not change these defaults without a new decision.

Proposed incremental performance thresholds in the Desk Performance package are not ratified by this ADR. Do not measure against them until Ethan Taubman ratifies the values.

## Rollback

Leave every new switch off. Default brokers then match the pre-P01 negotiation and fixture behavior.
