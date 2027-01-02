# Client capability matrix

The [live JSON matrix](SDK_CONFORMANCE.md) tracks current shared evidence, including Go and React. The original binding grid below describes the earlier APIs.

Volts has eight language bindings. The grid covers the original `flux.json.v1` sessions. The [application client guide](developer-experience.md) covers negotiated operations and the [live tests](../scripts/test-dx.py) exercise each binding against a broker.

For runnable programs per language, see [Examples by language](../examples/README.md).

## Experimental SBE and Protobuf

Rust and Java support the separate [fixed SBE](../spec/sbe/v1/fixed.md) and [shared codec](../spec/sbe/v1/README.md) profiles. These profiles require explicit broker and client opt-in. The JSON grid below applies to the existing sessions. Neither native SDK retries a write automatically. Open a new binding on reconnect and reconcile the last producer sequence before issuing another write.

| Client | SBE and Protobuf support | Tests and limits |
|---|---|---|
| [Rust](../crates/volts-client/README.md#experimental-sbe-and-protobuf) | Tokio publisher and subscriber over `ws://`, strict receipts, filtered snapshot, live delivery and bookmark replay | [Scripted sessions](../crates/volts-client/tests/native_session.rs). Use a secure tunnel for remote connections. |
| [Java](../clients/java/README.md#experimental-sbe-and-protobuf) | Blocking publisher and subscriber over `ws://` and `wss://`, strict receipts, filtered snapshot with live delivery and bookmark replay | [Scripted sessions](../clients/java/tests/NativeSessionTest.java) and [generated example](../clients/java/native/NativePeer.java). |
| [TypeScript](../clients/typescript/src/native_quote.test.ts) | ACME and AAPL quote fixture decoding with exact 64-bit values and decimal-string export | Offline only. Browser sessions use JSON. |
| Python, C, C++, C# and Go | No native sessions | Use existing JSON APIs. |

Both live clients accept application-encoded bytes and own each received row. Use one publisher or subscriber per connection and one pending operation per handle. The [interoperability suite](../spec/sbe/v1/README.md#clients-and-verification) tests both directions, altered retries, lost receipts and TLS with independently generated Java codecs. The original `flux.bin.v1` decoder does not negotiate these profiles.

## Summary tiers

| Tier | Languages | What you get |
|---|---|---|
| **Full session** | Rust (`volts-client`), TypeScript (`@volts/client`), Python (`volts_client`) | Async or Tokio sessions with multiplexed request and subscription routing, snapshot-of-world (SOW) plus live deltas, and automated loopback tests |
| **Decode / framing** | C (`libvolts_ffi`), C++ (`volts.hpp`) | Blocking FFI session plus **binary** `flux.bin.v1` frame decode; application code reads frames explicitly |
| **Async JSON session** | Java (`VoltsPipelinedSession`) | Future-based commands, subscription reads and checked streaming snapshots with the JDK WebSocket client |
| **.NET JSON session** | C# (`VoltsSession`) | Typed reads, cancellation, endpoint fallback and wire fixtures |
| **Go JSON session** | Go ([local module](../clients/go)) | Context deadlines, typed reads, paged queries and explicit reconnect |

## Capability grid for the original seven bindings

| Capability | Rust | TypeScript | Python | C | C++ | Java | C# |
|---|---|---|---|---|---|---|---|
| JSON WebSocket framing (`flux.json.v1`) | Yes | Yes | Yes | Yes | Yes | Yes | Yes |
| `HELLO` / `WELCOME` handshake | Yes | Yes | Yes | Yes | Yes | Yes | Yes |
| Multiplexed **request ID** (`rid`) dispatch | Yes | Yes | Yes | Partial¹ | Partial¹ | Yes⁷ | Partial¹ |
| Multiplexed **subscription ID** (`sid`) routing | Yes | Yes | Yes | Manual² | Manual² | Yes⁷ | Manual² |
| SOW snapshot + live `UPSERT` / `REMOVE` | Yes | Yes | Yes | Yes | Yes | Yes | Yes |
| Bounded snapshot sink (streaming pages) | No | Yes³ | Yes | No | No | Yes⁷ | No |
| Viewports / conflation (`VIEWPORT_*`, `CONFLATED`) | Via broker API | Via broker API | Via broker API | Via raw send | Via raw send | Via raw send | Via raw send |
| Reconnect / cursor / bookmark recovery | **Yes**⁴ | Partial⁵ | No⁶ | Manual | Manual | Manual | Manual |
| `flux.bin.v1` binary decode | Yes | Yes | No | Yes | Yes | No | No |
| Failover across leader URLs | **Yes** | No | No | No | No | No | No |
| In-session concurrent subs + pipelined writes | Yes | Yes | Yes | One caller/session | One caller/session | Yes⁷ | One caller/session |
| Loopback unit tests (scripted peer) | `cargo test -p volts-client` | `npm test` | `python -m unittest discover -s clients/python` | `clients/c/test.sh` | C++ tests in tree | `clients/java/test.sh` | `clients/csharp/test.sh` |
| Shared wire fixture conformance | Parity harness | Fixture tests | Native ABI + session tests | `test_volts.c` | `test_volts.cpp` | `VoltsWireConformance` | `WireConformance.cs` |

¹ **Partial:** C, C++ and C# expose blocking `send` / `receive` (or equivalent). The library queues deliveries for the application, but concurrent in-flight commands on one session are the caller's responsibility. Use distinct `rid` values and read until each reply arrives.

² **Manual:** Route every incoming frame by `sid` and `op` in application code. The Python and TypeScript full sessions also expose a shared live queue (`receive` / `onData`) for unsolicited frames.

³ TypeScript `VersionedSnapshotEpoch` and delivery waits; Python `subscribe_sow_sink`.

⁴ **Rust `FailoverClient`:** searches leaders, replays from bookmarks (`Start::After`), surfaces `FailedOver` / `Diverged`, and retries pipelined writes with the same producer identity. Verified by `cargo test -p volts-client`.

⁵ **TypeScript:** in-session multiplexing via `rid` and structured `waitForDelivery` by `sid` / `op` / `epoch`; reconnect requires a new `VoltsSession`. Examples document bookmark-style recovery at the application layer.

⁶ **Python:** one background reader demultiplexes by `rid` and `sid` on a **single** connection. Timeouts and disconnects raise `VoltsTimeoutError` / `VoltsDisconnectError`. There is no built-in leader failover or cross-connection cursor restore—open a new session and take a fresh snapshot after a gap.

⁷ **Java:** `VoltsPipelinedSession` provides `CompletionStage` results, request ID correlation, a single in-flight read per subscription ID, and one-page callbacks through `readSnapshotAsync`. The original `VoltsSession` remains a separate blocking API. Recovery after disconnect is manual.

## What each full session verifies

| Client | Multiplexing model | Notable verified behaviour |
|---|---|---|
| **Rust** | Tokio task + correlated outcomes | Leader failover, bookmark replay, pipelined durable receipts, backpressure limits |
| **TypeScript** | Single WebSocket `message` handler | Overlapping `rid` waits and structured delivery index; snapshot epoch reducer tests |
| **Python** | `asyncio` background `_read_frames` | Concurrent subs + `publish` with interleaved `UPSERT` and `ACK`; per-`sid` `SNAPSHOT_END`; deadline and disconnect propagation |

## C and C++ positioning

- **C** (`crates/volts-ffi`, `clients/c/`): production-oriented blocking session API **and** standalone binary decoders. No automatic reconnect.
- **C++** (`clients/cpp/volts.hpp`): RAII wrapper over the C session with the same manual interleaving rules documented in [the C++ README](../clients/cpp/README.md).

## Java and C# positioning

- **Java** (`clients/java/`) supports blocking and asynchronous JSON sessions. See [the Java guide](../clients/java/README.md#concurrent-publishing-and-snapshots) for flow control, deadlines and failure handling.
- **C#** (`clients/csharp/`): `ClientWebSocket` session, pipelined variant, and `WireConformance.cs` for offline framing checks.

These are first-class SDKs for integrators who want examples and tests in their language, not drop-in replacements for the Rust failover client.

## Related specification

- Wire format: [protocol.md](protocol.md)
- Parity capability inventory: [spec/v1/coverage-matrix.json](../spec/v1/coverage-matrix.json)
- Receipt semantics: [RECEIPT_LEVELS.md](RECEIPT_LEVELS.md)
