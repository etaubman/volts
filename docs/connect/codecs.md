# Connect F05 codec and schema pipeline

[`connect/crates/codecs`](../../connect/crates/codecs) normalizes JSON, Avro-framed and Protobuf-framed records against a pinned schema hash. Decimal values keep their original scale. Explicit null is not a delete.

## Rules

- JSON numbers are read from their original text. A price of `12.3450` stays scale 4. `12.345` is rejected for that field.
- Absent and explicit null stay distinct. A required field that is missing or null fails.
- Composite keys use the F01 length-prefixed encoding.
- The schema cache is keyed by source identity and schema hash. Refresh requires authorization. An unknown schema blocks only that lane.
- Decode rejects payloads over 262144 bytes and nesting deeper than 32.

The Avro and Protobuf modules in this revision use bounded field-id frames for the local pipeline. Standard Avro object-container files, Protobuf descriptors and a remote schema registry are still open, so F05 stays ACTIVE.

## Commands

```sh
cargo test --manifest-path connect/Cargo.toml -p connect-codecs --locked
```

## Rollback

Keep the previous schema hash for in-flight bytes. New traffic can pin an older registry revision only after a compatibility check.
