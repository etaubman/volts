# Connect F06 bounded runtime

[`connect/crates/runtime`](../../connect/crates/runtime) owns lane admission, fair byte scheduling, fenced epochs and checkpoint prefixes. Sources, sinks and checkpoints are traits. The first adapters are an in-memory source, a memory sink and a transactional fixture sink.

## Rules

- Admission stops at the configured record or byte bound. A 2x offer cannot grow a queue past that bound.
- A stuck sink leaves its own queue in place. Healthy lanes keep dispatching.
- The safe prefix advances only across a contiguous settled range. A delayed middle ordinal holds later confirmations.
- Restart reports only ordinals at or below the stored safe prefix. Unresolved intents stay unresolved.
- A handoff raises the lane epoch. The previous epoch cannot write.
- A poisoned record or an ambiguous external outcome blocks that lane. The same keys are not opened on a new lane.
- Snapshot rows stay off the fixture sink until `SNAPSHOT_END`. The reader confirmed cut moves only after that commit.
- Retry delay uses a recorded seed, starts at 100 ms and caps at 30 s.

## Commands

```sh
cargo test --manifest-path connect/Cargo.toml -p connect-runtime --locked
```

## Rollback

Stop admission and drain to the last proven prefix. Keep unresolved intents. Fence the old epoch before any restart.
