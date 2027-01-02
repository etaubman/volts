# Volts for C++

## Five-minute quickstart

From the repository root, use a disposable local broker at the URL below. With the broker binary built, start it in another terminal with `target/debug/volts-broker`.

```sh
cargo build --locked -p volts-ffi
c++ -std=c++17 clients/cpp/quickstart.cpp -Ltarget/debug -Wl,-rpath,"$PWD/target/debug" -lvolts_ffi -o target/quick-6
target/quick-6 ws://127.0.0.1:9000/v1/ws
```

Session::open_streams requires changefeed version 1. Session::next returns an owned frame. The example prints the matching ACK or ERROR. Inspect the JSON code and retryable fields before acting on a refusal. After a disconnect, open a fresh session and subscribe from the last processed bookmark. Never resend an uncertain write automatically. See the [live matrix](../../docs/SDK_CONFORMANCE.md).


The [C++17 wrapper](volts.hpp) manages the lifetime of a blocking [C session](../c/README.md). Run the [order example](../../examples/cpp/orders.cpp) from the repository root with a C++17 compiler and the [local broker build tools](../../examples/README.md).

```sh
./examples/run cpp
```

Look for `Snapshot`, `Live` and `ACK`. The program creates an order, reads its snapshot and checks that the fill and its acknowledgement have the same offset. [Explore the C++ examples](../../examples/README.md#cpp) to update a quote, select rows, observe a filter exit or replay from a bookmark.

The launcher uses a temporary broker. To write to `orders` on an existing development broker, run `VOLTS_WS_URL=ws://127.0.0.1:9000/v1/ws ./examples/cpp/run.sh`.

## Link a program

Include `volts.hpp` and make `volts.h` available alongside it. Link the matching Rust shared library and keep it available at runtime. Set `CXX` to choose a compiler for the launcher. To compile the example directly using Cargo's default output directory, run these commands.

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
| `publish(rid, topic, key, data_json)` | Send an upsert with a JSON object. Match `ACK` or `ERROR` by request ID. |
| `send(frame_json)` | Send another JSON command. |
| `next()` | Return an owning `std::optional<volts::Frame>`. An empty result means the read timed out. |

Each `Frame` owns its `op`, `rid`, `sid`, `key`, `level`, `offset` and complete JSON string (`json`). You can keep frames across reads. Parse `json` for the document and the [achieved receipt level](../../docs/RECEIPT_LEVELS.md). The `level` field carries the legacy level.

## Handle interleaved frames and failures

- A successful send writes to the socket. Use distinct request IDs and keep reading for the broker's reply. The matching `UPSERT` can arrive before the `ACK`. Route deliveries by `sid` and handle heartbeats separately.
- `next()` returns broker `ERROR` frames as ordinary frames. Local failures throw `std::runtime_error`. An embedded NUL in an input string throws `std::invalid_argument`.
- A read timeout leaves the session open. A missing `ACK` leaves the write outcome uncertain. The wrapper never retries writes automatically. After a gap or disconnect, open a new session and take a fresh snapshot.

The [native test suite](../c/README.md#native-test-suite) checks the C++ wrapper against scripted WebSocket messages, timeouts, malformed payloads and exact-size buffers.
