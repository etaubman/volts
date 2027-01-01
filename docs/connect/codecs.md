# Connect F05 codec and schema pipeline

[`connect/crates/codecs`](../../connect/crates/codecs) normalizes JSON, Avro object-container records and Protobuf payloads against a pinned schema hash. Decimal values keep their original scale. Explicit null is not a delete.

## Rules

- JSON numbers are read from their original text. A price of `12.3450` stays scale 4. `12.345` is rejected for that field.
- Absent and explicit null stay distinct. A required field that is missing or null fails.
- Composite keys use the F01 length-prefixed encoding.
- The schema cache is keyed by source identity and schema hash. Refresh requires authorization. An unknown schema blocks only that lane. A miss stays cached for 30 seconds.
- Decode rejects payloads over 262144 bytes and nesting deeper than 32.
- Avro object-container files use the `Obj\x01` magic, uncompressed blocks and writer-schema resolution. A reader field missing from the writer needs a default.
- Protobuf decoding uses field numbers from a descriptor. Unknown enum indexes and two fields from the same oneof fail.
- Schema fetch is limited to loopback HTTP and a 250 ms budget. A remote registry URL is rejected.
- Diagnostics name the field and the failure. They do not include the raw payload.
- Approved original bytes stay on the normalized record.

## Commands

```sh
cargo test --manifest-path connect/Cargo.toml -p connect-codecs --locked
```

The pinned sample `{"id":"o-1","price":"12.3450","status":"WORKING","currency":"USD"}` produces identity `1040020bf22ddb705417f3d15a53e037dafec47cc65b15e5b3bb0597bdfa000c`.

A mapping-only identity pass of 10000 iterations took 44782917 ns on this host during the F05 check. That figure is a recorded observation, not a ratified threshold.

## Rollback

Keep the previous schema hash for in-flight bytes. New traffic can pin an older registry revision only after a compatibility check.
