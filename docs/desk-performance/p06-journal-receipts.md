# P06 journaled writes and receipt boundaries

P06 opens independent-topic staging to ordinary journaled non-strict publishes. Strict receipts, replica sync-ack, producer identity and `BATCH` stay on the serial path.

## Eligibility

A journaled publish may enter the gather only when it has no receipt floor, the session did not negotiate `strict_receipt`, the write has no producer identity, and the broker is not in replica sync-ack mode. A successful journaled ACK still reports the achieved level (`WRITTEN` or stronger). That level is not a strict durability claim.

## Acceptance

| ID | Test |
| --- | --- |
| P06-AC1 | `strict_sync_failure_leaves_an_unknown_gap_before_a_failed_write` |
| P06-AC2 | `batch_inner_results_stay_ordered_and_outer_receipt_is_not_persistence` |
| P06-AC3 | `j1_j10_and_d1_d10_track_each_owner_frontier_and_actual_mode` |

The tests use the existing sync runner in disposable roots to delay and fail sync. The strict timeout reports an unknown outcome in request order. The one- and ten-topic tests inspect each lane's written and synced offsets and count staged requests. The restart test reconciles 160 observed journal receipts and a producer retry after dropping the first runtime without a shutdown checkpoint. This exercises process recovery assumptions only. Machine power loss and storage fault campaigns are separate.

Strict concurrent receipt optimization stays disabled. A connected replica, synchronous replication or cluster membership keeps journal writes on the serial path. The advisory path checks the owner result before release and closes on an indeterminate WAL install. The producer ledger and BATCH remain serial.

## Rollback

Turn `--multi-topic-publish` off. Journaled sessions then keep serial runs and the previous receipt path.
