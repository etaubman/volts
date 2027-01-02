# Native WebSocket profiles, version 1

For the supplied AAPL bid/ask example and `volts.sbe.v1`, use the [fixed SBE wire guide](fixed.md) and [profile definition](fixed-profile.json). Its control exchange and required metadata have their own validator.

The `flux.sbe.v1` and `flux.protobuf.v1` experimental profiles carry a single fixed-layout SBE or canonical Protobuf business record per binary message. JSON remains the default. [ADR 0009](../../../docs/decisions/0009-native-envelope.md) records the compatibility decision. [profile.json](profile.json) specifies field types and byte offsets. The [layout guide](../../../docs/native-layouts.md) shows how to compile and inspect an approved schema. [vectors.py](vectors.py) independently encodes the sample quote, two valid frames and malformed examples using Python's standard library.

## Negotiate and bind

1. Connect to `/v1/ws` with exactly one requested subprotocol, `flux.sbe.v1` or `flux.protobuf.v1`. Check the server's selected subprotocol before sending credentials. An absent or different selection fails the connection. Open a separate explicit JSON session if needed.
2. Send a text HELLO with `versions:[1]`, a unique `rid`, any required token and the `codec_registry` capability. Add `strict_receipt` for written or durable publications. Check `WELCOME.native.version == 1` and match `WELCOME.native.protocol` to the HTTP selection. An echoed capability alone is insufficient. Enforce the returned frame and payload limits.
3. Send BIND for one authorized topic and action. Compare the returned topic, generation and fingerprint to the operator's approved identity. A write requiring storage also checks `journaled:true`. The following request uses the [memory quote](quote.yaml).

```json
{"op":"HELLO","rid":"hello","versions":[1],"capabilities":["codec_registry"]}
{"op":"BIND","rid":"bind","topic":"quotes","access":"subscribe","generation":1,"fingerprint":"e02f84bc83c5a7d47e3e7fb73419cdf566cea2d5b54c9d750bd1b797def2ffc8"}
```

4. Use the nonzero `BOUND.topicHandle` only on that socket and for that action. Use `access:"publish"` for a publisher. A subscriber requests a unique `sid`. With an illustrative handle of 7 the following controls start a snapshot and resume a different subscription from a processed position.

```json
{"op":"SUBSCRIBE","rid":"s1","sid":"open","topicHandle":7,"mode":"snapshot_live","where":{"field":"status","op":"eq","value":"OPEN"}}
{"op":"SUBSCRIBE","rid":"s2","sid":"recovery","topicHandle":7,"bookmark":"42"}
```

5. Match `ACCEPTED.sid`, `subHandle` and `epoch`. Stage a snapshot between `SNAPSHOT_BEGIN` and `SNAPSHOT_END` with the same decimal-string `cut`. A replay uses `REPLAY_BEGIN` and `REPLAY_END` and covers offsets strictly after the bookmark through the cut. Both end controls include a decimal-string row count. Only binary deliveries increment `dseq`, starting at 1 for the subscription and continuing across the end marker. The live-only option is `mode:"live"`. Do not infer sequence gaps from commit offsets, which can jump under a filter.
6. Invalidate all handles on disconnect or policy change. A reconnect requires a fresh handshake, authorization and BIND. Resume from a position saved after applying the data. Rebuild on `CURSOR_EXPIRED`. Stop consuming a stream on a sequence, generation, cut or epoch mismatch.

## Frame and metadata

Every integer in the envelope is unsigned and big-endian. The four-byte total length includes the 40-byte fixed header, four-byte extension length, all TLVs and the body. The major version is 1. Flags and ingest time are zero. Require exact consumption on WebSocket. The stream helper `decode_binary_frame_bounded` permits subsequent frames and rejects a declared total over its cap before requesting the remaining body. A successful structural decode alone never validates a native envelope.

The extension area is at most 1,024 bytes. Each TLV is a u16 type, u16 byte length and value. Exactly one type `0x8051` carries version-1 metadata. Reject duplicate required entries, any other high-bit type, overruns, truncated headers and trailing bytes. Skip bounded low-bit optional entries. Key and producer lengths count UTF-8 bytes. Each present name is 1 to 256 bytes without control characters. The manifest can further restrict the key. The first business byte is at offset `44 + extensionLength`.

| Header field | Publish, command 10 | Delivery, command 20 |
|---|---|---|
| Topic handle | Bound publisher | Bound subscriber |
| Subscription handle | Zero | Nonzero from ACCEPTED |
| Source offset | Zero | Committed offset of this row |
| Correlation | Nonzero request ID | Nonzero delivery sequence |

**Publish metadata** starts with four bytes for version, mutation, receipt floor and expected-version presence. Mutation 0 requires a complete body. Mutation 1 deletes by key and requires no body. Floor 0 requests APPLIED, 1 requests WRITTEN and 2 requests DURABLE. The next two u16s give key and producer ID lengths. Two u64s give expected version and producer sequence. Append the key and producer ID in that order. Presence 0 requires a zero expected-version slot. Presence 1 preserves all 64 bits, including zero. An absent producer has both zero length and zero sequence. A present producer requires a nonzero sequence.

The text ACK uses decimal-string `rid` matching correlation. Success requires `level:"APPLIED"`, the promised `achieved` floor or higher, and decimal-string `offset` and `version`. Version is the mutation's offset in this profile. A duplicate returns the original offset and `duplicate:true`. A conditional miss is REJECTED. Deleting an absent row is UNCHANGED. A missing, mismatched or insufficient receipt leaves the outcome uncertain. Use the original producer tuple, key, expected version and logical body for reconciliation. Changed content conflicts. See [storage and recovery](../../../docs/native-storage.md).

**Delivery metadata** starts with version, change and u16 key length, followed by u64 version, u64 subscription epoch and the key. Snapshot (1) and upsert (2) carry the complete record. Delete (3) and filter exit (4) have an empty body. A filter exit removes membership without disclosing the newly nonmatching row. Reject wrong-direction commands. The broker uses `INVALID_FRAME` for malformed binary envelopes, `INVALID_HANDLE` for unbound references, `SCHEMA_MISMATCH` for a changed bind identity and `BAD_SCHEMA` for invalid business records. Unsupported actions and denied access do not enter the owner.

## Application records

The SBE header comprises four little-endian u16s for block length 41, template 1, schema 42 and layout version 1. Offsets below are relative to the first byte after this eight-byte header. [quote.xml](quote.xml) and [quote.proto](quote.proto) model the same required fields. Protobuf uses ascending field numbers, exactly one occurrence of every declared field and minimal varints. A generic Protobuf library may accept encodings outside this profile.

| Field | SBE offset and representation | Protobuf | JSON |
|---|---|---|---|
| symbol | 0, 16 printable ASCII bytes, zero-padded on the right | 1, string | Immutable key |
| price | 16, signed i64 mantissa, scale 4 | 2, sfixed64 | Decimal string, e.g. `"123.4500"` |
| size | 24, unsigned u64 | 3, fixed64 | Unsigned decimal string |
| eventTime | 32, signed i64 nanoseconds | 4, sfixed64 | Signed decimal string |
| status | 40, u8, codes 1 through 4 | 5, enum | OPEN, FILLED, CANCELED, REJECTED |

See the [field compatibility table and fingerprint rules](../../../docs/native-layouts.md) for the existing orders example, which requires presence semantics outside this profile. The [journaled quote](quote-durable.yaml) has its own fingerprint despite using identical business bytes.

## Clients and verification

| Client | Coverage | Boundary |
|---|---|---|
| [Rust](../../../crates/volts-client/examples/native_quote.rs) | Explicit SBE and Protobuf sessions, typed publisher and subscriber, conditional versions, strict receipts, snapshot, filter exits, live and bookmark replay | Plain `ws://` on loopback or a secure tunnel, one binding and at most one pending publication per connection |
| [Java](../../../clients/java/native/NativePeer.java) | Same two profiles, generated business codecs, snapshot plus live and bookmark replay, written and durable receipt checks | Blocking API over `ws://` or `wss://`, one binding and one pending call per connection |
| [TypeScript](../../../clients/typescript/src/native_quote.ts) | Independent fixture readers, DataView, BigInt and decimal-string JSON export | Offline quote fixtures only, browser sessions remain JSON |
| Other SDKs | Existing compatibility modes | No new native transport |

Run from the repository root on Linux x86-64 with the pinned workspace Rust toolchain, JDK 21 including keytool, OpenSSL 3, curl, unzip, sha256sum and Python 3.11+ with `websockets==16.0`. The reference JDK is Eclipse Temurin `21.0.13.1+2`, archive `OpenJDK21U-jdk_x64_linux_hotspot_21.0.13.1_2.tar.gz`, SHA-256 `bb8a93f9ae6e7a693b2b721e85dbeff26ae1a77447985a8d7afcdd9c7cf6222e`.

```sh
cargo test --locked -p volts-protocol -p volts-client
./clients/java/test.sh
(cd clients/typescript && npm ci && npm run build && npm test)
./scripts/test-native-clients.sh
```

The last command verifies the original AAPL bytes with the upstream Java and Rust generators and an independent Python implementation. It tests authenticated AAPL sessions in both directions. It also verifies the independent ACME vectors, builds [the Java peer](../../../scripts/generate-native-java.sh), checks the generated codecs against the frozen bytes and runs both directions on all three profiles using a disposable durable broker. The harness enables the Cargo feature `native-codecs` and broker flags `--codec-registry --enable-protobuf --native-mixed`. It uses `--create-native-root` on a fresh temporary directory for each durable run. An independent observer confirms an SBE commit while the publisher abandons its receipt. A fresh Java Protobuf connection retries the original tuple, verifies the duplicate offset and then checks that changing the status produces `SEQUENCE_CONFLICT`. Each direction checks strict publications, delivery order, distinct removal reasons, exact visible bodies and replay from immediately before an exit. The harness also runs generated Java publishers and subscribers over WSS with a temporary JVM trust store. To use an existing build, pass `--bin-dir PATH` to `python3 -B scripts/test-native-clients.py`. That directory must contain `volts-broker`, `volts-layout` and `examples/native_quote`. Generate the Java peers first. This is a correctness exercise. It supplies no throughput, soak or production qualification.

### Repeat the TLS check separately

The Python parity test needs the broker and layout compiler, OpenSSL 3 and `websockets==16.0`. It runs without a JDK. Use a private local environment if the Python package is absent.

```sh
cargo build --locked -p volts-codec --bin volts-layout
cargo build --locked -p volts-broker --features native-codecs --bin volts-broker
python3 -B scripts/test-native-clients.py --tls-only
```

The driver runs both the [28-vector AAPL check](fixed.md#aapl-record-and-proofs) and the ACME trace on fresh plain and TLS loopback listeners. It generates a one-day certificate for 127.0.0.1 and checks that the default trust store rejects it. Only the test connection trusts that certificate. It compares the three strict receipts and twelve deliveries for SBE, Protobuf and JSON publishers against SBE, Protobuf, explicit JSON and no-subprotocol readers. The binary sends split the WebSocket message across the extension-length field. The test also checks an invalid token and a read-only principal attempting to bind for publication. Temporary certificates, principals and roots are removed on exit.

### Generator provenance

Run `./scripts/generate-native-java.sh` to build the standalone sample. It writes generated Java sources under `target/sbe/gen` and `target/sbe/aapl/gen`. It packages both sets of generated classes, the SBE and Protobuf schema definitions, manifests, layout sidecars, business vectors and project license in `target/sbe/volts-quote.jar`. Use `jar --list --file target/sbe/volts-quote.jar` to inspect it. Put this sample JAR, `sbe-all-1.35.6.jar` and `protobuf-java-4.31.1.jar` on the classpath alongside the Java SDK and Gson. Agrona requires the JVM flag `--add-opens java.base/jdk.internal.misc=ALL-UNNAMED` on this JDK.

The generator verifies checksums before use and caches artifacts under `target/sbe` and `target/java`. No native generator runs during a broker build or in response to a client. The toolchain uses Real Logic SBE 1.35.6 and bundled Agrona under Apache-2.0, Gson 2.13.2 under Apache-2.0 and Google Protobuf 4.31.1 under BSD-3-Clause. The bundled FIX SBE XSD is © 2014–2016 FIX Protocol Limited under CC BY-ND 4.0. It is extracted unmodified. The upstream tools and generated sources stay outside the distribution. Retain their upstream notices and applicable license terms if distributing any of those artifacts.
