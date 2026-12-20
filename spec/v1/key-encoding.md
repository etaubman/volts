# v1 canonical key encoding (F0 freeze)

Per requirements §4:

- Length-prefixed, type-tagged byte encoding for each key component in schema order.
- UTF-8 text is case-sensitive; no implicit normalization.
- Missing/null key parts, non-integral floats, and unbounded arrays are rejected.
- Encoded keys are limited to **256 bytes**.
- R1 partition is **0**; later partitions use BLAKE3 rules from the spec (not enabled in F0).

## Component tags

| Tag | Meaning | Payload |
|---:|---|---|
| `1` | UTF-8 text | `u32` big-endian length + bytes |
| `2` | int64 | 8-byte big-endian signed integer |
| `3` | uint64 | 8-byte big-endian unsigned integer |

Reference implementation: `crates/volts-types` (`encode_key` / `decode_key`).

Cross-language vectors: `fixtures/keys/vectors.json`.