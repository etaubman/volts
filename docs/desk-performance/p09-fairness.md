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

## Paired measurements on this 4-CPU guest

Control is the same release binary with `--dx-commit-wake` off. Candidate enables the switch. Five interleaved rounds, 40 sparse samples and 40 mixed samples per arm. Latency is client publish-to-CHANGE, a proxy for commit-to-delivery. Raw pairs: [evidence/p09-b-pair.json](evidence/p09-b-pair.json).

| Gate | Target | Measured | Verdict |
| --- | --- | --- | --- |
| B benefit, sparse p99 | ≥75% lower than control | control median p99 11.619 ms; candidate 1.549 ms; reduction 86.7% | PASS |
| Residual backlog | 129-row drain completes without a later commit | candidate 129/129 in all 5 rounds | PASS |
| Missed last write | 0 | 0 candidate misses | PASS |
| B guardrail, mixed p99 | ≤1.05× control | ratio 0.033 | PASS |
| Changed-row display p99 | ≤500 ms | 100-user low-rate wake screen 905.207 ms; control 901.431 ms | FAIL |

The display gate remains open. Track B lowers sparse delivery latency; it does not by itself bring the desk paint tail under 500 ms. Owner i9 paired 30 s rounds: BLOCKED (desktop offline). Replay:

```bash
python3 -B scripts/dx_desk_load.py --binary "$CAND" --users 100 --drivers 5 --seconds 5 --protected 200 --market 500 --seed 5031 --max-mib 3072
```

`$CAND` must launch the candidate broker. For the wake arm, wrap the binary so it always passes `--dx-commit-wake`.

## Rollback

Turn `--dx-commit-wake` off. DX output returns to the single queue and 20 ms poll.
