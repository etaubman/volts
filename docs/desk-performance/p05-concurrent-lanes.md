# P05 concurrent owner lanes

P05 dispatches independent topic runs concurrently after P04 staging. Replies still leave in session ordinal order. Default sessions stay serial.

## Dispatch

Ready topic runs become owned `commit_reusing` futures. At most eight lanes are in flight, matching the pilot bound. Each topic still has one active assignment. Byte-before-queue admission stays inside the existing lane.

While a slow lane is outstanding, the session keeps reading later publishes and can start other ready topics. A later ACK cannot pass an unfinished earlier ordinal. An unknown owner outcome closes the session without a later prefix.

The locked dispatch width for this revision is 8. Widths 1, 2, 4 and 16 were not used for the acceptance decision.

## Acceptance

| ID | Test |
| --- | --- |
| P05-AC1 | `held_lane_a_lets_b_commit_without_crossing_a_reply` |
| P05-AC2 | `dropped_reply_after_commit_does_not_ack_through_the_gap` |
| P05-AC3 | `blocked_lane_backpressures_without_losing_later_completions` |

## Rollback

Turn `--multi-topic-publish` off, or keep the switch on with serial clients that omit `independentTopics`.
