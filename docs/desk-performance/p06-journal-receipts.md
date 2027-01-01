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

## Measurement history

Use the [P05 pacing and scoring method](p05-concurrent-lanes.md#paired-measurement) with a fresh temporary journal root in both arms. Each arm must acknowledge every submitted write exactly once. Only `WRITTEN` or `DURABLE` applied results count on this path. The fixed-rate CPU measurement can satisfy the benefit gate. No strict session contributes to it.

- [Original unpaced evidence](evidence/track-a-pair.json) fails the rate benefit after rescoring with elapsed seconds. It has no matched offered rate or CPU samples. Its stored guardrail flag is invalid. The original runner created a directory without passing it to the broker.
- [Volatile pilot](evidence/track-a-p05-pilot.json) and [journal pilot](evidence/track-a-p06-pilot.json) are short setup checks only. The journal control fell behind at 6,000 offered writes/s. Both pilots are excluded from qualification.
- [First paced journal campaign](evidence/track-a-p06.json) is INVALID. The first two controls timed out during host contention. The remaining rounds stay in the record. Local verification resumed after the first timeout invalidated the run.
- The [pinned repeat](evidence/track-a-p06-pinned.json) at 1,280 offered writes/s is INVALID. A control in A/A exceeded the drain allowance and paired controls also fell behind. The repeat used the same release binary, 40 topics, and identical socket and burst counts. The broker uses logical CPUs 2, 4, 6 and 8 with four worker threads. The generator uses logical CPU 10 and sleeps between scheduled bursts. Affinity does not reserve cores exclusively.
- A [lower Windows rate](evidence/track-a-p06-confirm.json) of 512 writes/s also missed the A/A drain check. This is INVALID. The host was shared with other builds. The last two Windows campaigns continued recording after the first invalid pair.
- The [first Linux attempt](evidence/track-a-p06-incomplete.json) is INVALID. A broker exceeded the ten-second teardown timeout after two complete measured pairs. The harness now reaps the disposable child after that timeout. The rerun starts with new A/A rounds and uses the same broker binary.
- The [first complete Linux campaign](evidence/track-a-p06-linux-final.json) runs inside WSL2 on the same machine at 1,280 offered writes/s. It uses a Linux release build of the recorded revision and temporary Linux journal roots. Both arms use the same executable, CPU allocation and burst geometry. Only within-host, within-build pairs count. This profile measures amortized work on bursts, with no implication for smoothly spaced single writes or higher sustained rates.

Build with `cargo build --release --locked -p volts-broker --bin volts-broker`. The raw results retain the exact command and binary digest for each run. Use a new output filename for any reproduction.

```sh
cargo test --locked -p volts-broker --lib track_a_tests -- --nocapture
cargo test --locked -p volts-broker --test desk_performance_p06
node scripts/paired-bench.mjs --rescore docs/desk-performance/evidence/track-a-p06-linux-final.json
```

## Journal batching profile

The [initial complete run](evidence/track-a-p06-linux-final.md) missed both gates. The per-arm gather counters showed short runs. Inspection of the queue showed that fresh gathers could add separate runs for a topic already waiting for a free lane. The revised scheduler appends a ready run to the newest waiting run for that topic when both fit in the existing run limit. It preserves the first ready position, keeps the ordinal list in order and never extends an admitted run. The change introduces no timer or new persistence boundary.

Median candidate counters across five arms, including warmup, follow. Runs count assignments from the session to owners. The owner may fuse additional work after admission. These counts do not directly measure system calls.

| Candidate | Staged writes | Owner runs | Writes per run |
| --- | ---: | ---: | ---: |
| [linux-final](evidence/track-a-p06-linux-final.json) | 38,560 | 30,151 | 1.279 |
| [coalesced](evidence/track-a-p06-coalesced.json) | 38,560 | 28,658 | 1.346 |

The [post-change score](evidence/track-a-p06-coalesced.md) uses fresh A/A and interleaved pairs at the original Linux rate. The two builds experienced different host contention. Use only the control within each build for the gate comparison. Small-n p99 is descriptive. See the [Track A results](results-ledger.md#track-a-results) for both modes.

```sh
node scripts/paired-bench.mjs --rescore docs/desk-performance/evidence/track-a-p06-coalesced.json
```

## Rollback

Turn `--multi-topic-publish` off. Journaled sessions then keep serial runs and the previous receipt path.
