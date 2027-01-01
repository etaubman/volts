# P08 event-driven exact DX drain

P08 switches ordinary `SUBSCRIBE_QUERY` and `SUBSCRIBE_CHANGES` workers onto the P07 complete-cut signal when `--dx-commit-wake` is on. Joins, event windows and aggregates keep the 20 ms poll. The switch stays off by default.

## Wait and drain

1. Eligible workers register a receiver before snapshot capture.
2. After the snapshot, the worker drains while the applied cursor is behind the committed head. Each slice keeps the existing 64-entry, byte, pin and transaction-span checks, then yields.
3. Once caught up, the worker marks the watch value seen, compares generation and incarnation, and waits on the signal, edits or shutdown. A closed or invalidated watch ends the stream. It does not spin.
4. A missing retained before-image still returns `HISTORY_UNAVAILABLE` or the existing recovery path.

Unsupported stream types log `poll` through the live trace sample. Eligible wake workers log `wake`.

## Tests

```bash
cargo test --locked -p volts-broker --test desk_performance_p08
cargo test --locked -p volts-broker --test dx_integration
```

| Case | Result |
| --- | --- |
| P08-AC1 | 129 inserts drained to 129 unique CHANGE frames with Tokio time paused and no later commit. |
| P08-AC2 | One final publish after silence arrived with virtual time frozen below 20 ms, exactly once. |
| P08-AC3 | Replay after a retained prefix had expired returned an explicit history failure. Delivered CHANGE offsets stayed contiguous. |

Default DX integration stayed at 51 passed with the switch off.

## Rollback

Turn `--dx-commit-wake` off. Eligible streams return to the 20 ms poll at process start. In-flight streams keep their current wait path until they close.
