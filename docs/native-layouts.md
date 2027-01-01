# Native business records

Build the broker with `--features native-codecs` to use operator-owned layouts under the experimental `codec_registry` switch. Plain JSON remains the default. These bindings apply to the standalone broker. Connect F05 has a separate schema pipeline.

## Compile a layout

A topic has one existing [manifest](../spec/sbe/v1/quote.yaml) and one [sidecar](../spec/sbe/v1/quote.layout.json). Run the offline tool from the repository root. The first invocation prints the manifest hash needed in the sidecar. The next prints the normalized descriptor and fingerprint.

```sh
cargo build --locked -p volts-codec --bin volts-layout
tool=target/debug/volts-layout
spec=spec/sbe/v1
"$tool" "$spec/quote.yaml"
"$tool" "$spec/quote.yaml" "$spec/quote.layout.json"
"$tool" "$spec/quote.yaml" "$spec/quote.layout.json" xml | diff - "$spec/quote.xml"
"$tool" "$spec/quote.yaml" "$spec/quote.layout.json" proto | diff - "$spec/quote.proto"
python3 scripts/import-native-xml.py "$spec/quote.yaml" "$spec/quote.layout.json" "$spec/quote.xml" > target/approved-layout.json
"$tool" "$spec/quote.yaml" target/approved-layout.json
```

The XML importer checks an external fixed layout against the approved mapping. It ignores indentation, namespace prefix spelling and attribute order. All elements, attributes, primitive ranges, numeric IDs, offsets, code values, names, scale descriptions and order must agree. It rejects entities, other declarations, processing instructions, variable data, groups and extra elements. It emits the normalized sidecar only on success. The [pinned Java build](../scripts/generate-native-java.sh) independently checks the sample with the upstream generator and XSD, then builds a Protobuf peer. Keep its downloads and generated sources off the broker. The broker reads the local manifest and sidecar at startup and requires neither Java nor schema downloads.

An operator with full read permission can inspect a single local business body. These commands do not take a transport frame, negotiate access or apply field redactions.

```sh
"$tool" "$spec/quote.yaml" "$spec/quote.layout.json" inspect-sbe "$spec/quote.sbe"
"$tool" "$spec/quote.yaml" "$spec/quote.layout.json" inspect-protobuf "$spec/quote.pb"
```

Both produce the logical values in [quote.json](../spec/sbe/v1/quote.json). The integer quantity exceeds JavaScript's exact Number range. Keep numeric strings intact.

## Import the supplied AAPL pilot

The package's [XML](../spec/sbe/v1/provisional/quote.xml), [manifest](../spec/sbe/v1/provisional/quote.yaml) and [binding](../spec/sbe/v1/provisional/binding.json) describe a separate `md.quotes` generation. Its [reviewed sidecar](../spec/sbe/v1/aapl.layout.json) binds schema 71, template 1, layout version 0 and a 32-byte little-endian block. The header adds eight bytes. The resulting fingerprint is `579df44b12282fb214a034fa389bc3ec1ada01345bd66a0527a666a0b983d03f`.

```sh
spec=spec/sbe/v1
pilot="$spec/provisional"
tool=target/debug/volts-layout
python3 -B scripts/import-native-xml.py "$pilot/quote.yaml" "$spec/aapl.layout.json" "$pilot/quote.xml" \
  --binding "$pilot/binding.json" --compiler "$tool" > target/aapl-import.layout.json
"$tool" "$pilot/quote.yaml" target/aapl-import.layout.json
"$tool" "$pilot/quote.yaml" target/aapl-import.layout.json inspect-sbe "$pilot/quote.sbe"
VOLTS_LAYOUT_BIN="$tool" python3 -B scripts/test_native_xml.py
```

The importer accepts the pinned binding bytes and compares the external XML structure with the reviewed schema. It resolves the named field types against their offsets, widths and approved domain rules, then checks the independently compiled fingerprint. Paths inside the binding are descriptive and never opened. This mode supports only the supplied pilot. The ordinary importer continues to require the generated XML structure.

| Alias | Bound value |
| --- | --- |
| `SymbolCode` | `AAPL` padded with four zero bytes in the eight-byte key |
| `PriceE6` | Signed mantissas 100250000 and 100270000, precision 18. The binding supplies scale 6, giving `"100.250000"` and `"100.270000"` |
| `TimeNs` | `"9007199254740993"` as a signed nanosecond count. `excludeSignedMin` rejects the reserved minimum in JSON, SBE and Protobuf |

Use the naked 40-byte `quote.sbe` for inspection. The supplied envelope examples are separate compatibility fixtures. Their proposed transport handles have no authority in an active session.

### Keep generated schemas separate

The ACME and AAPL messages are both named `Quote` and have different fields and scales. The published [ACME Protobuf descriptor](../spec/sbe/v1/quote.proto) defines `org.volts.protobuf.Quote`. Compile it once for the memory and journaled ACME bindings. Every other layout uses the package `org.volts.protobuf.layout_<fingerprint>`, with the full lowercase layout fingerprint. This keeps the AAPL type and later generations distinct in a shared descriptor pool. A source package changes neither binary tags nor broker identity checks.

Use distinct file names when compiling multiple definitions together. After the [pinned Java build](../scripts/generate-native-java.sh), check that one descriptor set accepts both quotes.

```sh
"$tool" "$pilot/quote.yaml" "$spec/aapl.layout.json" proto > target/aapl.proto
target/sbe/protoc-4.31.1-linux-x86_64.exe -I"$spec" -Itarget \
  --descriptor_set_out=target/quotes-descriptors.pb quote.proto aapl.proto
```

Keep any older unqualified AAPL output in a separate descriptor pool or regenerate that client using the qualified source. The supplied SBE XML already uses `io.volts.example` for AAPL and the ACME XML uses `org.volts.sbe`. Use the supplied AAPL XML for its generated reference classes. Isolate any other SBE outputs with overlapping generated class names.

## Identity and limits

* `profileVersion` is 1 and `byteOrder` is `littleEndian`. The manifest compiler supplies the normalized SHA-256 `manifestHash` over all manifest semantics, including mode, schema ID and schema version. Its schema ID is textual. The sidecar `schemaId`, `templateId` and `layoutVersion` are numeric with IDs from 1 to 65534. Layout versions range from 0 to 65534. Generation is a nonzero unsigned 64-bit integer.
* The nonempty `codecs` array lists distinct native readers, `sbe`, `protobuf` or both. The first selects the stored representation. A Protobuf-first topic requires the broker's separate Protobuf switch. A JSON document converts into that representation once on admission. A reader with restricted grants cannot use an unrestricted binary body.
* A descriptor has one field per declared manifest property. Sort fields by explicit byte offset and each enum by numeric code. Gaps, overlaps, empty widths, extra columns and implicit padding fail compilation. Field IDs increase strictly with offset, starting at 1 or higher, excluding 19000–19999 and 65535. The key is a required, immutable, nonempty string up to 256 bytes. Additional immutable fields are checked against the authoritative prior image.
* Maximums are 64 KiB each for a manifest or sidecar, 128 fields, 61440 bytes in the fixed block and 65535 bytes in a Protobuf body. The standalone broker caps active manifests at 128. The isolated registry benchmark exercises up to 10000 descriptors. These limits do not override smaller negotiated transport limits.
* Fingerprint input is the literal UTF-8 prefix `volts-codec/v1` followed by a zero byte and compact UTF-8 JSON of the normalized descriptor. Use the object member order in [quote.layout.json](../spec/sbe/v1/quote.layout.json), including field order `name,id,offset,width,scale,excludeSignedMin,codes` and enum order `label,code`. Omit absent scales, false `excludeSignedMin` and empty code lists. Preserve codec priority. The fingerprint is lowercase hexadecimal SHA-256. The compiler report is for human inspection and may display object keys in a different order.
* Canonical topic, profile, codec, generation, schema ID, template ID, layout version and fingerprint form a binding. The broker resolves aliases and authorizes before disclosing bindings. The registry rejects duplicate active topics and duplicate templates in a schema and version. Session handles have no durable meaning. Changing any bound meaning requires a separately migrated generation. The current profile has no mixed-version catalog.

The [memory fixture](../spec/sbe/v1/quote.layout.json) fingerprint is `e02f84bc83c5a7d47e3e7fb73419cdf566cea2d5b54c9d750bd1b797def2ffc8`. The [journaled fixture](../spec/sbe/v1/quote-durable.layout.json) fingerprint is `fb8ca7f83dd3c1358c75490fa11cfd94369910091c24ebe8d511aa2d87c6af6d`. Use [quote-durable.yaml](../spec/sbe/v1/quote-durable.yaml) with the journaled sidecar in a fresh [native storage root](native-storage.md).

## Wire and scalar semantics

The frozen [SBE message](../spec/sbe/v1/quote.xml) starts with four little-endian unsigned 16-bit integers, in order `blockLength`, `templateId`, `schemaId`, `version`. The quote uses `41,1,42,1`. Field offsets count from the first byte after this eight-byte header. Trailing bytes are forbidden. Transport header byte order is independent.

The [Protobuf message](../spec/sbe/v1/quote.proto) uses a strict proto2 subset with every required field present once, in ascending ID order, shortest varints, and no unknown fields. There is no inner SBE header. Tags, lengths, wire types and values are validated directly. Generic parsers that silently discard extra fields, accept dupes, default missing data or permit other encodings are more permissive. Both native readers validate the complete business record before returning any field. Both reject empty keys and out-of-domain values. The JSON adapter validates the corresponding manifest before encoding.

| Quote field | SBE block offset and width | Protobuf number and type | Exact logical value |
| --- | --- | --- | --- |
| symbol | 0, 16 | 1, string | Printable US-ASCII, no embedded NUL. SBE pads on the right with zeros only |
| price | 16, 8 | 2, sfixed64 | Signed mantissa at scale 4. JSON `"123.4500"` maps to 1234500 |
| size | 24, 8 | 3, fixed64 | Unsigned 64-bit, including its maximum |
| eventTime | 32, 8 | 4, sfixed64 | Signed 64-bit nanoseconds, including its minimum |
| status | 40, 1 | 5, enum | OPEN 1, FILLED 2, CANCELED 3, REJECTED 4 |

Signed and unsigned fixed numerics are little-endian. Numeric JSON values use canonical decimal strings. Exponents, leading zeros, negative zero and excess or insufficient fractional digits fail. Decimal precision is at most 18. The schema 42 fixture uses full-width required integers. A sidecar can set `excludeSignedMin` for signed integers or timestamps to reserve the SBE minimum on all input paths. A boolean maps to 0 or 1 only, using a single SBE byte or a Protobuf bool varint. Enum labels are explicit uppercase-initial identifiers and codes range from 1 to 254. Comparisons use labels. A non-key string can be empty. Bind scalar literals to the same field ordinal and fingerprint before comparing. Missing and null are distinct semantic states. This fixed profile refuses optional and nullable mappings at compilation because it has no presence map.

### Predicate compatibility

In a text expression, a quoted literal compares the original JSON string byte by byte. For a price of `"10.0000"`, the predicate `/price > '9.0000'` is false. The unquoted numeric expression `/price > 9.0000` and the typed filter below are true. The typed value must satisfy the declared scale and precision. Canonically spelled quoted equality can use the typed index because each numeric value has exactly one permitted wire spelling. A quoted `'10'` compares unequal to `"10.0000"`.

```json
{"v":1,"op":"gt","field":"/price","value":{"type":"decimal","value":"9.0000"}}
```

Native control messages and mixed JSON operations on bound topics must have distinct member names at every nesting level, including escaped names that decode to the same string. A repeated member yields `INVALID_FRAME` before binding or mutation.

### Compatibility of the existing order example

The [original orders manifest](../examples/manifests/orders.yaml) remains usable as JSON. The quote sidecars cannot be attached to it. A new native layout would need all of these mappings to work together.

| Order field | Current fixed profile |
| --- | --- |
| orderId | Required immutable key, width 64 with a printable ASCII restriction |
| symbol | Required width 16 with the same restriction |
| status | Requires explicit codes for OPEN, FILLED and REJECTED |
| leavesQty | Required full-width unsigned 64-bit, including 18446744073709551615 |
| limitPrice | Unsupported. The optional nullable decimal needs missing, null and scale-6 value states |
| eventTime | Unsupported. An absent timestamp must remain distinct from zero and all other signed 64-bit values |

Run `cargo test --locked -p volts-codec -- --nocapture` to exercise the corpus, precision boundaries, independent Prost checks, admission failures and allocation controls. See the [benchmark guide](native-bench.md) for isolated and loopback workload commands.

## Check generated Protobuf types together

Run `./scripts/generate-native-java.sh` followed by [`./scripts/test-native-descriptors.sh`](../scripts/test-native-descriptors.sh) on Linux x86-64 with Java 21. The second command uses the pinned compiler and runtime from the first. It compares the frozen ACME schema with both the volatile and durable output, compiles ACME and AAPL into one descriptor pool, and verifies the Java AAPL message in the Rust inspector against the supplied logical values. The generated files stay under `target/sbe`. The full [client check](../scripts/test-native-clients.sh) includes both commands.
