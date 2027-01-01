# P04 independent-topic staging

P04 activates volatile multi-topic staging behind `--multi-topic-publish`. Default sessions stay serial. A client must negotiate `dx_multi_topic_publish_v1` and set `independentTopics: true` on each eligible publish.

## Eligibility

The gather path runs only when all of these hold:

- broker switch on
- positive WELCOME entry
- `independentTopics: true`
- publisher-only session
- no strict receipt floor
- no producer identity
- volatile broker (`data-dir` unset)

Anything else drains staged work and uses the serial path. Journaled writes stay serial until P06.

## Gather and dispatch

Already-available input is bucketed by the canonical topic from `TopicRegistry`. `events`, `orders` and an omitted topic share one owner. Dispatch is serial in first-ready order. Replies still follow the original session ordinals. Gathering ends at idle, the inbound-turn budget, the 64-topic cap or the 256-slot cap. A single publish followed by silence is flushed at the end of the turn.

`GET` and other non-publish commands drain the staged prefix first. `GET` itself remains asynchronous, so its `GET_RESULT` can appear after a later publish ACK; the read still observes the drained prefix.

## Acceptance

| ID | Test |
| --- | --- |
| P04-AC1 | `aliases_share_one_canonical_owner_lane` |
| P04-AC2 | `arrival_trace_keeps_response_order_and_get_barrier` |
| P04-AC3 | `forty_topic_groups_consolidate_only_when_ready_input_repeats` |
| P04-AC4 | `one_frame_then_silence_and_topic_cap_stay_bounded` |

## Rollback

Turn `--multi-topic-publish` off. New sessions then omit the capability and keep serial runs.
