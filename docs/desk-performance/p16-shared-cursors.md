# P16 subscriber cursors and exact shared delivery

`--dx-share-plans` requires `--dx-commit-wake` and stays off by default. With shadow off, eligible exact `SUBSCRIBE_QUERY` streams read ranked revisions from the shared worker and keep private `sid`, epoch and `dseq`. Shadow mode still compares without serving shared output.

The shared driver currently polls every 20 ms. Track B P08/P09 are not wired in yet. No new capability is advertised.

## Tests

```bash
cargo test --locked -p volts-broker --lib shared_cursor
cargo test --locked -p volts-broker --test desk_performance_p16
```

| Case | Result |
| --- | --- |
| P16-AC1 | Cursor layer isolates a stalled member. Live stall recovery still needs P09 fairness. |
| P16-AC2 | Cursor layer releases the old reservation. Live ACK/epoch migration is still private. |
| P16-AC3 | Cursor layer purges a revoked member. Live queued-delivery revoke still needs P09. |
| Live snapshots | Two equivalent subscribers receive the same ranked snapshot and one shared builder. |
| Live diffs | An authoritative subscriber emits a `QUERY_DIFF` after a shared update. |

## Screen measurements

These are short 20-user debug-build screens on this 4-CPU VM. They are not the 500-user / 40-book decision workload.

| Screen | Control CPU median | Candidate CPU median | Diff counts | Notes |
| --- | --- | --- | --- | --- |
| Compatible plans | 3.35 s | 2.28 s | 4000 / 4000 | 31.9% less broker CPU |
| Unique filters | 2.53 s | 2.28 s | 3759 / 3759 | candidate/control CPU ratio 0.90 |

The 500/40 decision run and the i9 replay remain open. Predicate-evaluation counts are not yet the ratified 80% gate.
