# Volts for C

## Five-minute quickstart

From the repository root, use a disposable local broker at the URL below. With the broker binary built, start it in another terminal with `target/debug/volts-broker`.

```sh
cargo build --locked -p volts-ffi
cc -std=c11 -Icrates/volts-ffi/include clients/c/quickstart.c -Ltarget/debug -Wl,-rpath,"$PWD/target/debug" -lvolts_ffi -o target/quick-5
target/quick-5 ws://127.0.0.1:9000/v1/ws
```

Use volts_session_open_streams for changefeeds. Copy borrowed strings before the next read. The example prints the matching ACK or ERROR. Inspect the JSON code and retryable fields before acting on a refusal. After a disconnect, open a fresh session and subscribe from the last processed bookmark. Never resend an uncertain write automatically. See the [live matrix](../../docs/SDK_CONFORMANCE.md).


The [C header](../../crates/volts-ffi/include/volts.h) exposes blocking JSON WebSocket sessions and binary frame decoding. Run the [order example](../../examples/c/orders.c) from the repository root with a C11 compiler and the [local broker build tools](../../examples/README.md).

```sh
./examples/run c
```

Look for `Snapshot`, `Live` and `ACK`. The program creates an order, reads its snapshot and checks that the fill and its acknowledgement have the same offset. The launcher stops the temporary broker when the client exits. [Explore the C examples](../../examples/README.md#c) to update a quote, select rows, observe a filter exit or replay from a bookmark.

To write to `orders` on an existing development broker, run `VOLTS_WS_URL=ws://127.0.0.1:9000/v1/ws ./examples/c/run.sh`.

## Link a program

Build the shared library and compile the example directly with the default Cargo output directory.

```sh
cargo build --locked --release -p volts-ffi
cc -std=c11 -Icrates/volts-ffi/include examples/c/orders.c \
  -Ltarget/release -lvolts_ffi -Wl,-rpath,"$PWD/target/release" -o target/release/orders-c
```

For your own project, include `volts.h`, link `libvolts_ffi` and make the matching shared library available to the loader at runtime. Set `CC` to choose a compiler for the launcher. The binary decoder works without a broker.

## Session contract

Open a session with `volts_session_open(url, token, timeout_ms)`. Pass `NULL` for anonymous access and a positive timeout in milliseconds. The transport supports plaintext `ws://` only. Use a trusted local connection or a secure tunnel for credentials.

A successful open completes `HELLO` and `WELCOME`. Read the negotiated limits with `volts_session_welcome(session)`. Its JSON remains valid until close. Use one caller per session and NUL-terminated UTF-8 strings. The timeout applies separately to open and each blocking I/O call.

| Task | Call | What to read next |
|---|---|---|
| Subscribe to current and future rows | `volts_session_subscribe` with a filter such as `"/region = 'EMEA'"` or `NULL` | Collect `ROWS` for the matching `sid` through `SNAPSHOT_END`. Apply `UPSERT` and `REMOVE` by key. |
| Publish a document | `volts_session_publish` with a JSON object | Match `ACK` or `ERROR` to the request ID (`rid`). The live update can arrive first. |
| Send another command | `volts_session_send` with a complete JSON frame | Follow the [wire protocol](../../docs/protocol.md) for that command. |

All send functions return `0` after writing to the socket. Use distinct request IDs and read the broker's reply separately.

## Read frames safely

`volts_session_next(session, &frame)` returns `1` for a frame, `0` on idle timeout and `-1` on failure. Only inspect `frame` on success. A heartbeat or a broker `ERROR` is also a successful read.

**Copy any strings you need before the next read or close.** All frame fields are borrowed. An absent field is an empty string. Parse `frame.json` for the complete document and the [achieved receipt level](../../docs/RECEIPT_LEVELS.md). The `frame.level` field carries the legacy level.

On a failed open (`NULL`) or negative return, read `volts_last_error()` before the next failure on this thread. Close each successful session once with `volts_session_close`. After a gap or disconnect, reconnect and take a fresh snapshot. The client never retries writes automatically. A missing `ACK` leaves the outcome uncertain.

Run `cargo test --locked -p volts-ffi` for loopback and decoder tests. See also the [C++17 wrapper](../cpp/README.md).

## Native test suite

From the repository root, run `./examples/run python` once to prepare the Python WebSocket dependency. Run `./clients/c/test.sh` to compile both native tests with warnings as errors, check the binary fixtures and exercise the clients against a scripted loopback peer. To use an existing Python 3.11+ environment with `websockets`, set `PYTHON` to its interpreter path.

With GCC and gcov installed, run `COVERAGE=1 ./clients/c/test.sh` for annotated C and C++ results in `target/native-tests/native.gcov`. C calls the Rust library directly, so measure the implementation in `crates/volts-ffi` with Rust coverage tools.
