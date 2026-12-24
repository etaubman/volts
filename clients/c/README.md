# Volts for C

The [C header](../../crates/volts-ffi/include/volts.h) exposes blocking JSON WebSocket sessions and binary frame decoding. To try it on Linux, install Rust with Cargo and a C11 compiler, then run this from the repository root.

```sh
./examples/run c
```

The [orders example](../../examples/c/orders.c) creates a unique order, subscribes to that key, reads its snapshot, publishes a fill and checks that the live update and ACK have the same offset. The launcher stops the local broker when the client exits. To use an existing development broker, run `VOLTS_WS_URL=ws://127.0.0.1:9000/v1/ws ./examples/c/run.sh`. This writes to `orders`.

## Link a program

Build the shared library and compile the example directly with the default Cargo output directory.

```sh
cargo build --locked --release -p volts-ffi
cc -std=c11 -Icrates/volts-ffi/include examples/c/orders.c \
  -Ltarget/release -lvolts_ffi -Wl,-rpath,"$PWD/target/release" -o target/release/orders-c
```

For your own project, include `volts.h`, link `libvolts_ffi` and make the matching shared library available to the loader at runtime. The binary decoder works without a broker.

## Session contract

- Call `volts_session_open(url, token, timeout_ms)` with a positive timeout. It completes HELLO/WELCOME or returns NULL. Pass NULL for anonymous access. The transport supports plaintext `ws://` only. Use a trusted local connection or a secure tunnel for credentials.
- `volts_session_welcome(session)` returns the handshake JSON with the session ID and negotiated limits. This string is borrowed until close.
- Use one caller per session at a time. All input strings are NUL-terminated UTF-8. The timeout applies separately to connection setup and each blocking I/O call.
- `volts_session_subscribe` requests a snapshot followed by live changes. Pass a filter expression such as `"/region = 'EMEA'"` or NULL. Collect `ROWS` until the matching `sid` receives `SNAPSHOT_END`.
- `volts_session_publish` accepts a JSON object. `volts_session_send` accepts a complete JSON command. A send returns 0 when written. The broker reports acceptance or rejection separately. Use distinct request IDs and correlate an `ACK` or `ERROR` by `rid`.
- `volts_session_next` returns 1 for a frame, 0 for an idle timeout or -1 for a failure. It exposes all frames in wire order, including heartbeats and broker errors. An `UPSERT` can precede its `ACK`. Use `frame.json` for the complete document. Copy fields that must survive another read or session close.
- On a local failure, read `volts_last_error()` before another failure on this thread. Close each successful session once with `volts_session_close`. On a gap or disconnect, reconnect and take a fresh snapshot. The library never retries a write. A missing ACK leaves the write outcome uncertain.

Run `cargo test --locked -p volts-ffi` for loopback and decoder tests. See also the [C++17 wrapper](../cpp/README.md).

## Native test suite

From the repository root, run `./examples/run python` once to prepare the Python WebSocket dependency. Run `./clients/c/test.sh` to compile both native tests with warnings as errors, check the binary fixtures and exercise the clients against a scripted loopback peer. To use an existing Python 3.11+ environment with `websockets`, set `PYTHON` to its interpreter path.

With GCC and gcov installed, run `COVERAGE=1 ./clients/c/test.sh` for annotated C and C++ results in `target/native-tests/native.gcov`. C calls the Rust library directly, so measure the implementation in `crates/volts-ffi` with Rust coverage tools.
