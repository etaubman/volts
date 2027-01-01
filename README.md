<picture>
  <source media="(max-width: 600px)" srcset="docs/brand/repository-card.png">
  <img src="docs/brand/readme-banner.png" width="100%" alt="Volts — Rust messaging and live state engine">
</picture>

# From snapshot to stream.

Volts is a Rust messaging and live state engine. Get the latest document for each key, then follow changes on the same subscription. A trading screen can load every working order, apply partial fills and remove completed orders from the screen while the broker keeps the final records.

[User guide](https://volts.ethantaubman.com/) · [Roadmap](ROADMAP.md) · [Message lab](https://volts.ethantaubman.com/#lab) · [SDK examples](examples/README.md) · [Documentation](docs/README.md) · [Operations](docs/operations/README.md)

## Run your first order

From the root of this checkout on Linux, use Bash, a C compiler and [Rustup](https://rustup.rs/). The repository pins Rust 1.88.0. The first run downloads and builds dependencies.

```sh
./examples/run rust
```

The [Rust client](examples/rust/first_order.rs) subscribes to new EMEA orders, publishes one and checks the document it gets back. Expect two lines like these, with a fresh key and the full order on the second line.

```text
ACK rust-… at 1 (APPLIED)
UPSERT rust-… at 1 {"filled":"0",…}
```

**Match the key and offset.** The publisher’s `ACK` confirms that the broker applied the write. The subscriber’s `UPSERT` shows that the same change reached the client. Either frame can arrive first. The launcher stops its temporary in-memory broker when the program exits.

## Read one order or follow a ranked query

A read returns the row version and the topic position it observed. Use that position on a later lookup, page through a fixed cut, or track the top rows as orders change. The WebSocket session announces each supported operation family. [Implementation checklist](docs/dx-progress.md) · [Application guide](docs/developer-experience.md) · [Requests and limits](spec/dx/README.md) · [Live SDK test](scripts/test-dx.py)

## Try fixed-layout messages

The [standalone SBE and Protobuf pilot](docs/native-codecs.md) shares topic state with JSON readers and writers. Both binary codecs require explicit operator opt-in. See [qualification status](docs/native-qualification.md) before evaluating a deployment.

## Choose a client

Each SDK has five [runnable examples](examples/README.md). Pick a language for setup and API details, or open a program to see the whole exchange. All seven clients use JSON over WebSocket. The [client capability matrix](docs/CLIENT_CAPABILITY_MATRIX.md) explains which languages ship a full multiplexed session versus decode-only or fixture harness tooling.

| Overview | |
|---|---|
| [All SDK paths](clients/README.md) | Directory index with session tiers |
| [Capability matrix](docs/CLIENT_CAPABILITY_MATRIX.md) | Wire features, reconnect, and test coverage per language |

| SDK | Example | Additional tools |
|---|---|---|
| [Rust](crates/volts-client/README.md) | [Collect receipts for pipelined writes](examples/rust/pipeline.rs) · [All five](examples/README.md#rust) | None |
| [TypeScript](clients/typescript/README.md) | [Maintain a versioned view](examples/typescript/orders.mts) · [All five](examples/README.md#typescript) | Node.js 24 and npm |
| [Python](clients/python/README.md) | [Select working orders](examples/python/snapshot.py) · [All five](examples/README.md#python) | Python 3.11+ with venv and pip |
| [C](clients/c/README.md) | [Read a publish receipt](examples/c/publish.c) · [All five](examples/README.md#c) | C11 compiler |
| [C++](clients/cpp/README.md) | [Replay a missed fill](examples/cpp/replay.cpp) · [All five](examples/README.md#cpp) | C++17 compiler |
| [Java](clients/java/README.md) | [Watch an order leave a view](examples/java/FilterExit.java) · [All five](examples/README.md#java) | JDK 17+, curl and sha256sum or shasum |
| [C#](clients/csharp/README.md) | [Stop one of two subscriptions](examples/csharp/Unsubscribe.cs) · [All five](examples/README.md#csharp) | .NET 8 SDK |

List the commands, run a single task or run every example for one SDK. Each program gets its own broker on a free loopback port.

```sh
./examples/run --list
./examples/run python snapshot
./examples/run rust all
```

## Follow a working order

Step through the [message lab](https://volts.ethantaubman.com/#lab) in your browser or run `./examples/run javascript` with Node.js 24. The [plain JavaScript program](examples/javascript/first-order.mjs) uses a single WebSocket and no packages. Watch a subscription filtered by key and `/status = 'WORKING'`.

| Filled shares | What the subscriber receives | What the screen shows |
|---|---|---|
| 0 | A snapshot row between `SNAPSHOT_BEGIN` and `SNAPSHOT_END` | A working order for 120,000 shares |
| 54,000 | `UPSERT` for the same key | 66,000 shares remaining |
| 120,000 | `REMOVE` with reason `FILTER_EXIT` | The order leaves the working set |

A new subscription without the status filter can still read the completed order. See the [wire walkthrough](docs/wire-examples.md) for the exact messages and [receipt levels](docs/RECEIPT_LEVELS.md) for what survives a restart.

## Keep a broker running

For local development, start the broker in one terminal.

```sh
cargo run --locked -p volts-broker
```

In a second terminal, check readiness, run a client directly and find its key in the current orders. This script uses your running broker.

```sh
curl -fsS http://127.0.0.1:9100/readyz
./examples/rust/run.sh
curl -fsS 'http://127.0.0.1:9100/admin/v1/sow?topic=orders'
```

Clients connect to `ws://127.0.0.1:9000/v1/ws`. The HTTP admin API listens on `127.0.0.1:9100`. The default broker accepts anonymous connections and keeps data in memory. Stop it with Ctrl+C. For a custom port, [set the client URL](examples/README.md#use-a-broker-you-started). See [configuration](docs/CONFIG_REFERENCE.md) and [security](docs/SECURITY_AND_AUTH.md) before changing those defaults.

## Explore the console

With Docker Compose v2, start the broker, simulator and Volts Operations Console together from a clean checkout. Stop any other local broker using ports 9000 and 9100 first.

```sh
docker compose up --build
```

Open [the console](http://127.0.0.1:8080), select **Live Stream** and inspect an order. Run `docker compose down` to remove the containers. For a local Vite setup, follow the [console guide](docs/console.md).

## What's new in v0.0.0-f17

- **Sorted viewports:** `SUBSCRIBE_VIEWPORT` and `MOVE_VIEWPORT` share incremental indexes and deliver overlap-preserving `VIEWPORT_DELTA` frames when you scroll a blotter window.
- **Timed wire conflation:** `conflationScope:"replaceable_state"` (default 250 ms) coalesces replaceable updates on the wire, distinct from queue-full backpressure; fills, cancels and rejects bypass the window.
- **Multi-topic subscriptions:** `topics[]` sets and `md.*` prefix expansion fan out partitioned market-data topics on one subscription.
- **Strict pipelined receipts:** demand-driven WAL group sync lets you pipeline durable writes while honoring `receipt:"durable"` floors in order.
- **Safer version guards:** blank or malformed `expectedVersion` and `baseVersion` values are rejected with `BAD_SCHEMA` instead of being treated as absent or zero.

## Learn more

- [Run the user guide locally](docs/website.md) with search, screenshots and the interactive message lab.
- [Check supported features](docs/COMPATIBILITY.md) and [deployment limits](docs/LIMITATIONS.md).
- [Understand snapshots, filters and replay](docs/wire-examples.md) and [how the engine works](docs/architecture/README.md).
- [Run a seeded demo](docs/OPERATOR_RUNBOOK.md) or [set up durable storage](docs/operations/deployment.md).
- [Test changes](docs/operations/qualification.md) and review the [requirements](docs/REQUIREMENTS.md), [engineering addendum](docs/ADDENDUM-01.md) and [traceability matrix](docs/traceability.csv).
- [Get the Volts logos and repository artwork](docs/brand/README.md).

The protocol names `flux.json.v1` and `flux.bin.v1` retain the project's [original naming](docs/decisions/0001-project-naming-volts.md).

## License

Volts, its SDKs, examples and documentation are available under the [MIT License](LICENSE). Include the copyright and permission notice when redistributing copies or substantial portions of the software. Third-party dependencies and [bundled fonts](docs/brand/README.md) retain their own licenses.
