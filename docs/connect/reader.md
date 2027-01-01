# Connect F04 lossless reader

[`connect/crates/volts-io/src/reader.rs`](../../connect/crates/volts-io/src/reader.rs) stages a VOLTS snapshot under a revision and activates it only after `SNAPSHOT_END` matches the begin cut and row count. The previous active revision stays visible until that check passes.

## Rules

- `ACCEPTED.partitions` must be `[0]`. Any other partition map fails before rows are served.
- Snapshot `ROWS` stay in staging. An interrupt drops staging and keeps the prior revision.
- `FILTER_EXIT` and `WINDOW_EXIT` remove a key from the subscription view. The global row stays.
- `DELETE`, `EXPIRE` and `EVICT` remove the global row. An unknown reason blocks the destructive action.
- Seen `dseq`, delivered frames and the sink-confirmed cut are separate. Reconnect uses the confirmed cut.
- Resume plans a bookmark from the saved cut. An expired cursor, changed generation, shorter leader history or a requested `NOW` bookmark is rejected.

## Commands

```sh
cargo test --manifest-path connect/Cargo.toml -p connect-volts-io --locked
```

## Rollback

Leave the reader unused and keep the prior active revision. Resume only after the filter, entitlement, generation and durable destination cursor still match.
