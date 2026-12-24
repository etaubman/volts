<a href="../README.md">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="../apps/console/public/brand/volts-horizontal-on-dark.svg">
    <img src="../apps/console/public/brand/volts-horizontal-on-light.svg" width="172" alt="Volts home">
  </picture>
</a>

# Live order examples

Run `./examples/run rust` from the repository root. The [launcher](../crates/volts-broker/examples/sdk.rs) starts the Volts WebSocket server on an operating-system assigned loopback port. It keeps data in memory, exposes no admin listener and closes the server when the client exits. Each example supplies its own data. You can run them in any order or in isolation.

Use Bash, Rustup and a C build toolchain on Linux. On Debian or Ubuntu the native build tools are in `build-essential`. Rustup reads [rust-toolchain.toml](../rust-toolchain.toml). The first build needs network access for dependencies. Install only the [additional tools](../README.md#choose-a-client) for the examples you want to run.

| Command | What to look for |
|---|---|
| `./examples/run rust` | [Subscribe from the current head](rust/first_order.rs) and match a live order to its receipt using the Rust failover client. |
| `./examples/run javascript` | [Inspect the JSON exchange](javascript/first-order.mjs) from HELLO through snapshot, partial fill, filter exit and unsubscribe. Uses Node's built-in WebSocket. |
| `./examples/run typescript` | [Build a versioned view](typescript/orders.mts) and check that the partial fill advances its version. |
| `./examples/run python` | [Read a snapshot and a live update](python/orders.py) in an async session. The script installs the local SDK in `target/examples/python`. |
| `./examples/run c` | [Read borrowed frame fields](c/orders.c) and copy offsets before advancing to the next frame. |
| `./examples/run cpp` | [Consume the same stream](cpp/orders.cpp) with the C++17 wrapper and automatic resource cleanup. |
| `./examples/run java` | [Subscribe and publish](java/FirstOrder.java) using the JDK WebSocket client. The build verifies the Gson download and builds a local JAR. |
| `./examples/run csharp` | [Receive an order asynchronously](csharp/Program.cs) using the local .NET project. |

With every toolchain installed, run **`./examples/run all`**. A missing tool, rejected request, timeout or mismatched delivery fails the run. Each client gets a fresh broker.

## Read the result

An `ACK` names a publish request by `rid`. An `UPSERT` belongs to a subscription identified by `sid`. Compare the order key and commit offset to check that the subscriber saw the write. Either frame can arrive first. An `APPLIED` acknowledgement on the temporary broker means the change was applied in memory. See [receipt levels](../docs/RECEIPT_LEVELS.md) for durable deployments.

A `snapshot_live` subscription first receives the current rows at a consistent point called the cut. `SNAPSHOT_END` marks the switch to live updates. Rust's typed example uses the `NOW` bookmark and starts with future changes. The [wire examples](../docs/wire-examples.md) show both flows.

## Use a broker you started

Run a language's `run.sh` directly to keep the data available for inspection. These commands write synthetic orders to the `orders` topic on the selected broker. Use a disposable development instance.

```sh
# Terminal 1
cargo run --locked -p volts-broker -- --ws-bind 127.0.0.1:9200 --admin-bind 127.0.0.1:9201
```

```sh
# Terminal 2
VOLTS_WS_URL=ws://127.0.0.1:9200/v1/ws ./examples/python/run.sh
curl -fsS 'http://127.0.0.1:9201/admin/v1/sow?topic=orders'
```

The language scripts default to `ws://127.0.0.1:9000/v1/ws`. The top-level launcher always supplies its own isolated URL. If a direct run cannot connect, check the broker's `/readyz` endpoint on the admin port and confirm the WebSocket URL ends in `/v1/ws`. The examples assume an anonymous development listener.

For a longer stream, use the simulator against the default development broker.

```sh
cargo run --locked -p volts-sim -- --seed 42 stream --rate 100 --events 1000
```
