# Volts for Rust

Run `./examples/run rust` from the repository root. The [complete example](../../examples/rust/first_order.rs) connects to a local broker, filters live orders by region, publishes a document, checks its receipt and reads the matching subscriber event.

## Use the client in another crate

For an application next to a checkout called `volts`, add these dependencies to its `Cargo.toml`. Adjust the relative path for your directory layout.

```toml
[dependencies]
volts-client = { path = "../volts/crates/volts-client" }
tokio = { version = "1", features = ["macros", "rt", "time"] }
serde_json = "1"
```

Copy the example to `src/main.rs`, start the [development broker](../../README.md#keep-a-broker-running) and run `cargo run` in your application. The client uses plain `ws://`. Keep it on a trusted loopback or private transport. The failover client can follow a leader URL supplied by the broker, so only configure trusted brokers.

## Select a starting point

`FailoverClient::connect(FailoverConfig::new([url]))` finds a primary. Use `Start::Now` for future changes or `Start::After(offset)` to replay retained changes after a known commit. The typed client uses bookmarks. The [JSON example](../../examples/javascript/first-order.mjs) shows how to request an initial state snapshot over the wire.

- `publish` and `delete` wait for a receipt. Inspect both `offset` and `achieved`.
- `next_event` returns updates, removals and failover information. Handle `Diverged` by rebuilding any state based on the old history. A revoked subscription needs new authorization.
- For higher throughput, pair `submit` with `next_outcome` and drain live events. See the [pipelined example](examples/pipelined_publish.rs). The client rejects new writes when its queues fill.
- `decode_binary_frame` and `decode_golden_payload` work on binary data independently of the JSON session.

Run `cargo test --locked -p volts-client` for the scripted failover and framing tests. Build the API reference with `cargo doc --locked -p volts-client --no-deps`.
