# P15 shared source cursor and ranked evaluator

P15 adds an incremental ranked evaluator for one authorized plan. Private per-stream execution stays authoritative. Shared delivery stays off.

The evaluator keeps a versioned row map and an ordered key list. Each complete cut publishes one immutable revision. A held snapshot can read a later suffix from the retained ring. If the ring no longer holds the joining cut, recovery is `Retention` rather than a silent skip.

Source limits follow the live-query cap of 4,096 rows. Rebuilds of 125, 1,000 and 4,096 keys succeed. 4,097 keys fail with `Budget` and leave the previous image unchanged.

## Tests

```bash
cargo test --locked -p volts-broker --lib ranked_eval
```

| Case | Result |
| --- | --- |
| P15-AC1 | 10,000 mixed transitions, including transaction-end cuts, match an independent full rebuild. |
| P15-AC2 | A held snapshot keeps a contiguous suffix. An expired cut returns explicit retention recovery. |
| P15-AC3 | 125, 1,000 and 4,096 keys succeed. The first over-limit rebuild is rejected without a partial image. |

P08 commit-wake is still required before this evaluator can own the live wait path. Until then the evaluator is the shadow rank oracle.
