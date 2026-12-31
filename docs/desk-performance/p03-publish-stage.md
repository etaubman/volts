# P03 publish preparation and ordered release

P03 separates payload preparation from owner handoff and reply release. Default JSON sessions keep the serial same-topic run. `--multi-topic-publish` stays off. WELCOME still omits `dx_multi_topic_publish_v1` until P04 implements the mode. An `independentTopics` request therefore still returns `UNSUPPORTED_CAPABILITY`.

## What changed

- [`crates/volts-broker/src/publish_stage.rs`](../../crates/volts-broker/src/publish_stage.rs) holds the bounded ordinal ring, slot ownership states, charge tokens and the completion sink.
- [`Session::queue_publish`](../../crates/volts-broker/src/server.rs) prepares the write before any owner route. A preparation error stays in its original run position.
- After commit, results are matched by original `rid` and released only as a contiguous ready prefix. An unknown owner outcome closes the session without a later ACK.

Admission still happens before dispatch. Safety, identity, expiry, version, disk pressure and entitlement checks are unchanged on both decode routes.

## Barrier inventory

| Event | Current serial treatment |
| --- | --- |
| Topic change | Flush the previous run, then start a new run. |
| Run budget | Flush the current same-topic run. |
| Non-`PUBLISH` command | `flush_publish_barrier`, including parked strict receipts. |
| Admission, parse or schema error | Flush earlier work, then return the original error. |
| `BATCH` | Entry-by-entry publish, then outer `RECEIVED`. |
| Transport close or disconnect | Flush accepted work. Unsubmitted jobs keep pre-admission semantics. |
| `OutcomeUnknown` | Close without replies. Do not emit a later prefix. |

## Acceptance

| ID | Test |
| --- | --- |
| P03-AC1 | `split_hold_keeps_prepared_errors_at_positions_two_and_five` and `split_run_keeps_prepared_error_positions_and_versions` |
| P03-AC2 | `disconnect_before_hello_does_not_apply_a_write` and `disconnect_after_handoff_keeps_accepted_write` |
| P03-AC3 | `default_single_topic_publish_keeps_fifo_versions`, `enabled_idle_and_strict_receipt_paths_stay_serial`, existing strict and split-hold tests |

## Rollback

Leave `--multi-topic-publish` off. Default sessions then keep the serial run. The ordinal overlay records identity only; it does not change default ACK order.
