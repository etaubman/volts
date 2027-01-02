# The fixed SBE WebSocket profile

Use `volts.sbe.v1` for the supplied VOLTS Performance 05–15 SBE wire contract. It has a dedicated [profile definition](fixed-profile.json) and [envelope validator](../../../crates/volts-protocol/src/sbe_fixed.rs). The [original fixture directory](provisional/README.md) preserves the handoff files and their [checksums](provisional/SHA256SUMS). The checks below verify the XML, binary bytes and broker behavior independently. This profile is experimental and disabled by default.

## Start the supplied bid/ask example

From the repository root, use a fresh standalone broker. The [manifest](provisional/quote.yaml) creates the memory topic `md.quotes`. The [approved sidecar](aapl.layout.json) fixes its numeric IDs, offsets, field domains and layout identity. No XML or generated code is loaded by the broker.

```sh
cargo build --locked -p volts-broker --features native-codecs --bin volts-broker
target/debug/volts-broker --codec-registry \
  --topic-manifest spec/sbe/v1/provisional/quote.yaml \
  --codec-layout spec/sbe/v1/aapl.layout.json
```

The two SBE profiles can share this owner. Enable `--enable-protobuf` for the separate Protobuf profile. Add `--native-mixed` to permit authorized JSON business access. The example has no durable receipts. For a journaled topic follow [native storage](../../../docs/native-storage.md), including `--create-native-root` only on first initialization. A changed manifest requires its own layout hash.

## Authenticate and bind

1. Offer only `volts.sbe.v1` on `/v1/ws` and check the selected token before sending credentials. When several protocols are offered the listener takes the first supported one. No offer retains the existing JSON behavior.
2. Send text HELLO, including a token where required. Check `WELCOME.extensions.sbe_fixed_v1` for `version:1`, `headerLength:8`, `byteOrder:"littleEndian"`, the operations needed and the effective limits. A capability echo proves nothing. To publish at the durable floor, also offer `strict_receipt` and require `WELCOME.extensions.strict_receipt.floor == "DURABLE"`.
3. Send BIND on an authorized connection. Compare both returned hashes, topic, generation, partition, schema, template, version and block length against the approved local tuple. Enforce the smallest of the local, WELCOME, extension and BOUND limits. Check `journaled:true` for a durable writer. Use separate `read` and `write` bindings.
4. After a read binding send SUBSCRIBE with the returned `topicHandle`. Wait for `SUB_BOUND` carrying the same `sid`, a nonzero `subHandle` and a nonzero u32 epoch. These handles expire on disconnect or policy invalidation. Reauthorize and bind on every reconnect.

The following abbreviated sequence uses the supplied memory layout, an illustrative read handle of 7 and a six-place price comparison.

```json
{"op":"HELLO","rid":"h","versions":[1],"client":"quote-probe","capabilities":["dx_extensions_v1","sbe_fixed_v1"]}
{"op":"BIND","rid":"b","topic":"md.quotes","access":"read","manifestHash":"649780eb2ef4dc3979109860b0c03393823304f305b173d8559777fb5327bf89","layoutHash":"579df44b12282fb214a034fa389bc3ec1ada01345bd66a0527a666a0b983d03f"}
{"op":"SUBSCRIBE","rid":"s","sid":"watch","topicHandle":7,"mode":"snapshot_live","where":{"field":"bid","op":"eq","value":"100.250000"}}
```

The same [subscription modes, cut, count and replay rules](README.md#negotiate-and-bind) apply after `SUB_BOUND`. Only binary rows consume delivery sequence numbers. Start at 1 and continue across snapshot and replay boundaries. Use nonnumeric text request IDs for controls. Binary publications use unique nonzero u64 correlations and receive canonical decimal-string `rid` values in ACK or ERROR. The SDKs permit one pending call per connection.

## How the profiles differ

All profiles use one complete envelope per reassembled WebSocket binary message, a 40-byte big-endian header and a four-byte big-endian extension length. Command 10 publishes, command 20 delivers and flags must be zero. Both SBE profiles use the same eight-byte little-endian SBE business header. Their envelope validators reject each other's required metadata. Never switch profiles or data formats on an existing connection.

| Field | `volts.sbe.v1` | `flux.sbe.v1` and `flux.protobuf.v1` |
|---|---|---|
| HELLO | `dx_extensions_v1` and `sbe_fixed_v1` | `codec_registry` |
| Positive selection | `WELCOME.extensions.sbe_fixed_v1` | `WELCOME.native` |
| BIND | `read` or `write`, manifest and layout hashes | `subscribe` or `publish`, generation and fingerprint |
| Subscription barrier | `SUB_BOUND` | `ACCEPTED` |
| Metadata | One `0x8001` TLV, maximum 16 total TLVs and 4096 bytes | One `0x8051` TLV, maximum 1024 bytes |
| Producer ID | Optional, 1–128 bytes | Optional, 1–256 bytes |
| Receipt code | 0 default, 1 DURABLE | 0 APPLIED, 1 WRITTEN, 2 DURABLE |
| Delivery header | Zero correlation, authoritative ingest nanoseconds where available | Correlation contains dseq, zero ingest time |
| Delivery metadata | u32 epoch, u64 dseq and authoritative previous version | Current version and u64 epoch |

For `volts.sbe.v1`, pack kind, receipt, reason and options as four single bytes, followed by the u16 key length and UTF-8 key. The key must be 1–256 bytes and satisfy its tighter manifest limit. Present names exclude control characters. Reject duplicate metadata, any other high-bit type, malformed lengths, trailing bytes and reserved bits. Bounded low-bit TLVs can be skipped.

* A publication has no subscriber handle, source offset, ingest timestamp or reason. Kind 1 replaces the full image. Kind 2 deletes by key with no body. Options bit 0 appends u64 expected version, preserving explicit zero. Bit 1 appends a u16 producer length, producer ID and nonzero u64 sequence. Append present fields in bit order. All writes on a strict connection request DURABLE.
* A delivery has the committed offset as its version. Receipt and options are zero. Kind 3 is a snapshot image and kind 4 is a live or replay upsert. Both require reason zero. Kind 5 carries an empty body and reason 1 for delete or 2 for filter exit. After the key append the epoch, dseq and u64 previous version. Zero means no predecessor. Other keys can interleave, so use the recorded value. Expiry and eviction reasons remain reserved while those mutations are unsupported.
* The broker rejects malformed envelopes before admission with `INVALID_FRAME` and `rid:"0"` when the correlation cannot be trusted. Invalid body fields, schema headers or business keys receive a correlated `BAD_SCHEMA`. An unsupported receipt or operation receives `UNSUPPORTED`. Failed guards return `REJECTED`. Do not retry an uncertain mutation with new content. Reconcile the original producer identity and bytes on a fresh binding.

## AAPL record and proofs

The supplied record is 40 bytes. Its header is `(32, 1, 71, 0)` in block length, template, schema and acting version order. Offsets in this table exclude the eight-byte header.

| Field ID | Field | Offset | Representation | Fixture |
|---|---|---|---|---|
| 1 | symbol | 0 | One to eight printable ASCII bytes, right-padded with zeros, immutable key | AAPL |
| 2 | bid | 8 | Signed i64 mantissa, precision 18, scale 6 | 100.250000 |
| 3 | ask | 16 | Signed i64 mantissa, precision 18, scale 6 | 100.270000 |
| 4 | eventTime | 24 | Signed i64 nanoseconds excluding the reserved minimum | 9007199254740993 |

The supplied `binding.json` describes the domains. Its scale and signed-minimum restriction are explicit in the approved sidecar. Keep prices and nanoseconds as strings at a JSON boundary. The [other quote](README.md#application-records) uses a different topic, schema, scale and shape.

Use the [pinned toolchain](README.md#generator-provenance) and workspace Rust compiler. The first command validates the original digests, runs the upstream SBE XSD check with warnings fatal, generates Java and Rust codecs from the original XML, and compares both outputs with the supplied bytes and a separate Python encoder.

```sh
./scripts/generate-native-java.sh --aapl-only
cargo test --locked -p volts-protocol --test native
cargo test --locked -p volts-broker --features native-codecs --test native_codecs supplied_seven_step
./scripts/test-native-clients.sh
```

[Java](../../../clients/java/native/AaplProof.java), [Rust](verify_aapl.rs) and [Python](verify_aapl.py) independently check the header, prices, zero suffix and exact timestamp. The [broker trace](../../../crates/volts-broker/tests/native_codecs.rs) replays the supplied seven events. The [live driver](../../../scripts/test-native-clients.py) sends all 28 original vectors with the issued topic handle on authenticated WS and WSS listeners. It checks that all refusals leave the first offset available, then compares actual delivery bytes with the supplied upsert and remove vectors after substituting the assigned handles, source offset, ingest timestamp, epoch, dseq and previous version. The conditional-producer vector needs durable storage and is refused on this memory topic. The peer trials use a separate journaled layout for successful strict writes.
