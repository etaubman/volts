# Connect F03 strict writer

[`connect/crates/volts-io`](../../connect/crates/volts-io) classifies VOLTS receipts for Connect writes. It does not change the failover client or default JSON sessions.

## Rules

- A strict handshake requires `WELCOME.extensions.strict_receipt.floor = DURABLE`. An echoed `strict_receipt` capability is not enough.
- A durable success requires `ACK` `level=APPLIED` and `achieved=DURABLE`.
- Missing `achieved`, `WRITTEN`, `REJECTED` with an offset, and outer `RECEIVED` are not durable successes.
- A retry reuses `producerId`, `producerSeq` and payload bytes. Only `rid` changes.
- `SEQUENCE_CONFLICT` and `OUTCOME_UNKNOWN` halt the lane.

## Commands

```sh
cargo test --manifest-path connect/Cargo.toml -p connect-volts-io --locked
```

Live broker transcripts from F00 already show the handshake and receipt fields this classifier uses: [`evidence/f00/report.json`](evidence/f00/report.json).

## Rollback

Leave the writer unused. Pending intents stay in the F02 store. Default broker sessions stay unchanged.
