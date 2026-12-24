# Volts for C++

The [C++17 wrapper](volts.hpp) manages the lifetime of a blocking [C session](../c/README.md). On Linux with Rust, Cargo and a C++17 compiler, run the [orders example](../../examples/cpp/orders.cpp) against a temporary broker from the repository root.

```sh
./examples/run cpp
```

For an existing development broker, run `VOLTS_WS_URL=ws://127.0.0.1:9000/v1/ws ./examples/cpp/run.sh`. This writes an order and a fill to `orders`, then verifies the snapshot and the live event against the publish acknowledgement.

## Link a program

Include `volts.hpp` and make `volts.h` available alongside it. Link the matching Rust shared library and keep it available at runtime. With Cargo's default output directory, compile the example directly with

```sh
cargo build --locked --release -p volts-ffi
c++ -std=c++17 -Iclients/cpp -Icrates/volts-ffi/include examples/cpp/orders.cpp \
  -Ltarget/release -lvolts_ffi -Wl,-rpath,"$PWD/target/release" -o target/release/orders-cpp
```

## Session contract

Construct a move-only `volts::Session(url, timeout_ms, token)` to complete the opening handshake. The timeout defaults to 5,000 ms per I/O call. The token is optional. Use only a trusted local connection or a secure tunnel for credentials because the native transport supports plaintext `ws://`. Use one caller per session at a time. Destruction closes the connection.

| Call | Effect |
|---|---|
| `welcome()` | Return the handshake JSON with the session ID and negotiated limits. |
| `subscribe(rid, sid, topic, filter)` | Send a snapshot-and-live request. Omit the filter to select all keys. Collect `ROWS` for the subscription through `SNAPSHOT_END`. |
| `publish(rid, topic, key, data_json)` | Send an upsert with a JSON object. Check the matching `ACK` and its level. |
| `send(frame_json)` | Send another JSON command. |
| `next()` | Return an owning `std::optional<volts::Frame>`. An empty result means the read timed out. |

A frame owns `op`, `rid`, `sid`, `key`, `level`, `offset` and the complete JSON string in `json`. Use distinct request IDs. Reads include heartbeats and broker `ERROR` frames. The matching `UPSERT` may arrive before its `ACK`. Local failures throw exceptions. After a gap or disconnect, open a new session and take a fresh snapshot. Writes are never retried automatically, and an absent ACK leaves the outcome uncertain.

The [native test suite](../c/README.md#native-test-suite) checks the C++ wrapper against scripted WebSocket messages, timeouts, malformed payloads and exact-size buffers.
