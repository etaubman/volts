# P11 live latest-state conflation

P11 conflates typed quote changes at a complete cut. Opted-in `SUBSCRIBE_QUERY` streams keep the newest eligible quote until the advertised period, then emit one `QUERY_DIFF_BATCH` group. Exact subscriptions stay unchanged.

`--dx-view-batches` remains off by default and still requires `--dx-commit-wake`. `--dx-replaceable-topic` is the positive allowlist. An empty list approves no topic.

## Live path

When the switch is on and the client positively negotiated `dx_view_batch_v1`, a latest-state query:

1. Sends the ordinary snapshot.
2. Records each complete cut in the live worker.
3. Holds replaceable quote replacements until the fixed deadline. A later tick cannot slide that deadline.
4. Flushes pending quote work before a delete, filter exit or critical status, then emits that fence immediately.
5. Rebuilds the authorized window from the complete cut, including a previously invisible row that crosses the rank boundary.

`ACCEPTED` returns `delivery`, `scope` and `periodMs`.

## Tests

```bash
cargo test --locked -p volts-broker --lib view_batch
cargo test --locked -p volts-broker --test desk_performance_p11
```

| Case | Result |
| --- | --- |
| P11-AC1 | Three writes of A inside one 50 ms period produced one batch with A's final `qty` 13. B stayed out of the upsert list. |
| P11-AC2 | Delete of A produced a remove. Reinsert plus `FILLED` produced a later upsert of the terminal image. |
| P11-AC3 | Raising invisible C above the rank boundary upserted C and removed B. |

Exact `SUBSCRIBE_QUERY` on the same broker still emitted one `QUERY_DIFF_BEGIN` per quote.

## Paired screen on this 4-CPU guest

Five interleaved rounds, 200 replacements of one key. Exact median 200 messages and 201 row upserts. Latest median 1 message and 1 row. Message reduction 99.5%. Paced 5 ms writes measured publish-to-batch p99 248.881 ms. Raw pairs: [evidence/p11-c-pair.json](evidence/p11-c-pair.json).
