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

## Scheduling and recovery

See the [Q04 case map, local Docker gate and regression evidence](q04.md).
The supervisor gives the next ready lane with the least byte service a turn.
An idle or refusing lane earns no catch-up credit. A step polls outstanding
callbacks even when there is no new work. Sink callbacks must be nonblocking.

Use contiguous lane-local ordinals starting at the checkpoint prefix plus one.
Keep provider offsets in the source mapping. A rejected batch blocks its lane.
Record and payload budgets include submitted records and confirmed successors
behind a gap. The queue counters report only waiting records. A successful
drain requires no unsettled work and no blocked lanes.

A handoff with outstanding submissions requires a fresh runtime after durable
reconciliation. A bare callback ordinal cannot identify a previous owner.
On reopen or lease advance, check mark_sent before dispatch. The store fences
later sends across the lane until earlier recovered intents settle, because
the current schema does not persist a separate ordering key. Verify remote
effects by original identity before retrying an uncertain operation.
