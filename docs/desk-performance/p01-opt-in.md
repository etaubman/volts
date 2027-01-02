# P01 opt-in behavior and observability

Default decisions are in [ADR 0007](../decisions/0007-desk-performance-defaults.md). Every new switch is off. A capability is advertised only after that mode is implemented and passing its acceptance tests. P11 advertises `dx_view_batch_v1` when `--dx-view-batches` and `--dx-commit-wake` are on and the client offers the capability. Exact subscriptions stay unchanged.

## Flag validation

| Switch | Default | Requires | Inactive behavior |
| --- | --- | --- | --- |
| `--multi-topic-publish` | off | none | Serial publish runs stay in force. |
| `--dx-commit-wake` | off | none | DX streams keep the 20 ms poll. When on, P08 drains eligible query and changefeed workers from the complete-cut signal. |
| `--dx-view-batches` | off | `--dx-commit-wake` | Exact query delivery stays in force. When on, opted-in latest-state queries conflate at the advertised period. |
| `--dx-share-plans` | off | `--dx-commit-wake` | Each live query keeps a private evaluator. Shared delivery stays off until a later phase. |
| `--dx-plan-shadow` | off | `--dx-share-plans` | When both switches are on, P14 records shadow registry attaches. Private output stays authoritative. See [P14](p14-shared-plans.md). |

Startup rejects `--dx-view-batches` or `--dx-share-plans` without `--dx-commit-wake`, and `--dx-plan-shadow` without `--dx-share-plans`.

## Negotiation matrix

Declared capability is separate from per-request activation. P04 advertises `dx_multi_topic_publish_v1` when `--multi-topic-publish` is on. Other new Desk Performance capabilities stay undeclared until their modes work.

| HELLO | WELCOME |
| --- | --- |
| no offer | no `extensions` object |
| new capability without `dx_extensions_v1` | no `extensions` object; legacy echo is not proof |
| echo only | same as root missing |
| root plus `dx_multi_topic_publish_v1`, switch on | positive `extensions` entry, version 1 |
| root plus `dx_view_batch_v1`, switch on with commit wake | positive `extensions` entry, version 1 |
| root plus another new capability name, switch on | new capability omitted; mode is not implemented |
| unknown version | omitted from `extensions` |
| declined offer | omitted from `extensions` |
| switch off | omitted even if the client offers the name |

A request that sets `independentTopics: true` without a positive negotiation returns `UNSUPPORTED_CAPABILITY` and does not apply the write. After negotiation, P04 accepts the declaration on an eligible volatile publisher session. `delivery: "latest"` still returns `UNSUPPORTED_CAPABILITY`. There is no hidden fallback.

## Diagnostics and metrics

Protected `GET /admin/v1/diagnostics` now includes `deskPerformance` with requested switches, effective switches, fallback reasons and pilot bounds: 64 topic buckets, 8 dispatch lanes, 256 result slots, 4 MiB DX session bytes, 4 MiB or 256 revisions of shared history.

`deskTrace` reports whether `VOLTS_DESK_TRACE=on`. When tracing is off, publish and live samples only increment inactive counters.

## Trace schema

| Sample | Identity | Incomplete cancel |
| --- | --- | --- |
| Publish | `connId` plus session `ordinal` | `complete: false`, same `connId` |
| Live | topic `generation` plus `cursor` | omitted until a later phase records cancel |

A reused `rid` on another connection cannot join these samples because the identity is connection plus ordinal, not `rid`.

## Switch-off tests

`crates/volts-broker/tests/desk_performance_p01.rs` covers default publish, enabled-idle publish, unnegotiated rejection, the negotiation matrix, diagnostics, and the rule that enabled switches advertise no new Desk Performance capability.
