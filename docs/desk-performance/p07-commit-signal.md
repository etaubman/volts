# P07 complete per-generation change signal

P07 adds a lazy, generation- and incarnation-aware complete-cut signal to each topic engine. DX streams still wait on the 20 ms poll. P08 switches eligible query and changefeed workers onto this signal.

`--dx-commit-wake` stays off by default. Default JSON sessions do not register receivers. Enabling the switch without a later-phase worker still leaves stream polling in place. Diagnostics report `signal-ready-20ms-poll` when the switch is on.

## Signaling rules

- The watch value holds generation, incarnation and the committed head. It never carries an application row.
- Publication happens after `install_committed` has written state, prior version, retained log, indexes and retention metadata. The earlier `fan_out` hook does not advertise availability.
- Transaction members stay hidden. The complete end offset is announced after the last member and producer metadata path starts.
- Owner holds coalesce ordinary updates and announce the final head at `end_wal_batch`.
- Rejected writes, including version-conflict ACKs, do not move the head.
- Snapshot replacement and generation bumps invalidate old receivers. A later registration binds a fresh incarnation. Cursors are not reused.
- The first registration observes the current head under the same exclusive engine access that later publishes use.
- With no listeners, commits skip watch publication.

## Installation routes traced

| Route | Safe announce point |
| --- | --- |
| Ordinary publish / `commit_mutation` | End of `install_committed` |
| Coalesced owner hold | End of `end_wal_batch` after the hold |
| Expiration and eviction batches | Same hold end |
| Replica apply | End of `install_committed` through `commit_one` |
| Local transaction | After the last member install |
| Snapshot replacement | Invalidation after the replacement cut is installed |
| Generation bump | Invalidation after the new generation name is stored |

## Tests

```bash
cargo test --locked -p volts-broker --lib commit_wake
cargo test --locked -p volts-broker --lib commit_signal
cargo test --locked -p volts-broker --test dx_integration
```

| Case | Result |
| --- | --- |
| P07-AC1 | Registration observes cut 0 or 1; after a concurrent first publish the committed head is 1 and the update is counted once. |
| P07-AC2 | After each transaction member the published head stays at the pre-transaction cut. The complete end is visible only after `transact` returns. A rejected version check leaves the head unchanged. |
| P07-AC3 | Snapshot replacement invalidates the old receiver. Re-registration uses a new incarnation. A second engine with the same topic name keeps an independent signal. |

No-listener publishes recorded zero signal publications.

## Rollback

Leave `--dx-commit-wake` off. Engines then create no receivers and DX streams keep the 20 ms poll.
