# P09 fairness, cancellation and protected delivery

P09 applies only when `--dx-commit-wake` is on. Default sessions keep the previous shared DX output queue.

## Scheduling

- Protected changefeed batches and market query batches use separate bounded channels.
- Session receive prefers the protected channel, then market. Per-sid order is unchanged.
- Queued DX bytes are charged against the 4 MiB pilot bound.
- An accepted viewport or query edit drains the old plan only to the committed head captured at edit time, so a moving source cannot starve the edit.
- Revocation still retires the view before later frames. A CHANGE published after the barrier is not delivered.
- A paused socket does not stop another session on the same broker.

Joins, windows and aggregates keep their prior wait path. Their output uses the market queue when the switch is on.

## Tests

```bash
cargo test --locked -p volts-broker --test desk_performance_p09
cargo test --locked -p volts-broker --test dx_integration
```

| Case | Result |
| --- | --- |
| P09-AC1 | After a 40-write flood, fill CHANGE offsets stayed strictly increasing and the viewport edit ACK arrived inside 2 s. |
| P09-AC2 | Topic revocation ended the feed. The post-barrier key `secret` was not delivered. |
| P09-AC3 | A live reader received eight fills while a second socket stayed unread. The paused socket later resumed with CHANGE or END. |

## Rollback

Turn `--dx-commit-wake` off. DX output returns to the single queue and 20 ms poll.
