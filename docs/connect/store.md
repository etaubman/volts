# Connect F02 durable inbox

The store lives in [`connect/crates/store`](../../connect/crates/store). Each route shard uses one SQLite file in WAL mode with `synchronous=FULL` and foreign keys. Schema revision 1 creates the route, lane, event, leg, producer, segment, snapshot and audit relations from the recovery design.

## Crash protocol

1. T1 writes the event, legs and producer sequence, then commits.
2. The worker may mark the event sent.
3. T2 records a proven leg receipt and advances the largest settled prefix. A later success cannot skip an earlier hole.
4. T3 records the source confirmation token.

A retry with the same origin and digest returns the original ordinal and producer sequence. The same origin with different bytes returns `Divergent`.

## Commands

```sh
cargo test --manifest-path connect/Cargo.toml -p connect-store --locked
cargo run --manifest-path connect/Cargo.toml --locked -p connect-store -- inspect /tmp/connect-inbox.sqlite
```

F02-C01 runs 1000 seeded crash schedules. F02-C02 covers a stale lease, a one-byte quota, an independent neighbour store and a backup whose incarnation does not match.

## Rollback

Stop workers, keep the database and WAL, and restore a backup only after checking the incarnation. Do not delete an older schema until a copied migration succeeds.
