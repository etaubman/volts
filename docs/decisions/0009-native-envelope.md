# ADR 0009 — Separate WebSocket profiles for native records

**Status** Experimental, opt-in. This decision records the implemented contract for [S01](https://github.com/etaubman/volts/issues/532), [S02](https://github.com/etaubman/volts/issues/533) and [S13](https://github.com/etaubman/volts/issues/544). Release qualification is tracked separately in [S15](https://github.com/etaubman/volts/issues/546).

## Context

A client can request an arbitrary capability name in a JSON HELLO and receive it back. The frozen `flux.bin.v1` fixture uses a big-endian header and a JSON payload. Neither mechanism establishes which binary schema a server will validate.

## Decision

Use the existing WebSocket path and require explicit selection of `volts.sbe.v1`, `flux.sbe.v1` or `flux.protobuf.v1`. Keep HELLO, authentication, handles, subscription boundaries, receipts and errors in text controls. Require the server's selected subprotocol, a matching positive WELCOME profile and a generation and fingerprint match on BIND before sending data. Bind write and subscription privileges separately. Drop the handles on reconnect or revocation.

Reuse the network-order 40-byte structural header and four-byte extension length. Commands 10 and 20 already mean Publish and Rows. Each native profile validates command direction and one required metadata extension. The shared codec profiles use `0x8051` and carry delivery sequence in the full-width correlation slot. The supplied fixed SBE contract uses `0x8001`, reserves delivery correlation as zero and carries sequence and previous version in a trailer. The frozen command table and WELCOME fixture assign no meaning to these metadata containers. No frozen opcode, major version, flag, schema or fixture changes. A removal carries its reason and key with no business body.

Decode one complete envelope per WebSocket binary message. Separate structural boundaries, extension and command validation, authorization, and schema validation. The business record is the sole little-endian SBE region. Protobuf uses its own declared wire types and independent validation. The [wire specification](../../spec/sbe/v1/README.md) fixes each boundary.

## Reconciliation with the supplied SBE plan

The Performance 05–15 SBE handoff uses the `volts.sbe.v1` token and a bid/ask quote with schema 71 and layout version 0. Its [fixed profile](../../spec/sbe/v1/fixed.md) keeps the original wire vectors, including numeric metadata, exact six-place prices and the timestamp null sentinel. The [multi-codec profile](../../spec/sbe/v1/README.md) also supports a journaled sample with schema 42, layout version 1, a four-place price and explicit order status. Bind the application layout separately from the WebSocket dialect.

Select the validator from the negotiated protocol before inspecting any binary message. Never infer a profile from a payload or accept a foreign required extension. The fixed dialect requires `WELCOME.extensions.sbe_fixed_v1`, manifest and layout hashes, and `SUB_BOUND`. The shared profiles use `WELCOME.native`, generation and fingerprint, and `ACCEPTED`. Only binary deliveries advance the subscription sequence. Reject unsupported expiry and eviction reasons. A malformed envelope receives `INVALID_FRAME` before admission. No rejected input consumes an offset.

## Consequences and rollback

The native clients use one typed binding per connection. A caller reconnects with its original schema identity and reconciles uncertain producer outcomes explicitly. Unsupported modes fail closed. JSON clients and offline legacy decoders retain their current protocols. Operators can withdraw a memory-only pilot by removing the opt-ins. A [durable deployment](../native-storage.md) must keep its compatible reader and catalog through recovery or restore an independent pre-pilot backup.
