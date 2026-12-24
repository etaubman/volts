<picture>
  <source media="(max-width: 600px)" srcset="docs/brand/repository-card.png">
  <img src="docs/brand/readme-banner.png" width="100%" alt="Volts — Rust messaging and live state engine">
</picture>

# From snapshot to stream.

Volts is a Rust messaging and live state engine. Subscribe to a topic to get the latest document for each key, then follow changes on the same subscription. Apply a filter to track just the orders you care about, or resume from a saved offset.

[User guide](https://volts.ethantaubman.com/) · [SDKs](#choose-a-client) · [Examples](examples/README.md) · [Documentation](docs/README.md) · [Operations](docs/operations/README.md)

## Run your first order

Use a Linux shell with Bash, a C compiler and [Rustup](https://rustup.rs/). The checkout pins Rust 1.88.0. Run these commands from a directory where you keep source code.

```sh
git clone https://github.com/etaubman/volts.git
cd volts
./examples/run rust
```

The first run downloads and builds dependencies. The example starts an in-memory broker on a free loopback port, subscribes to EMEA orders, then publishes a synthetic order. Look for **ACK** and **UPSERT** with the same offset. The example checks the document and exits, taking the broker and its data with it.

## Choose a client

The SDKs use JSON over WebSocket. Choose a language to see how to use its local package in your own application. Each command starts its own broker.

| SDK | Run from the repository root | Additional tools |
|---|---|---|
| [TypeScript](clients/typescript/README.md) | `./examples/run typescript` | Node.js 24 and npm |
| [Rust](crates/volts-client/README.md) | `./examples/run rust` | None |
| [Python](clients/python/README.md) | `./examples/run python` | Python 3.11+ with venv and pip |
| [C](clients/c/README.md) | `./examples/run c` | C11 compiler |
| [C++](clients/cpp/README.md) | `./examples/run cpp` | C++17 compiler |
| [Java](clients/java/README.md) | `./examples/run java` | JDK 17+, curl and sha256sum or shasum |
| [C#](clients/csharp/README.md) | `./examples/run csharp` | .NET 8 SDK |

To see the wire messages behind the [message lab](https://volts.ethantaubman.com/#lab), run `./examples/run javascript` with Node.js 24. The [plain JavaScript example](examples/javascript/first-order.mjs) follows an order through a partial fill and a final fill. The completed order leaves the subscriber's working set while the broker keeps the latest document.

## Keep a broker running

For local development, start the broker in one terminal.

```sh
cargo run --locked -p volts-broker
```

In a second terminal, check readiness, run a client directly and read the current orders.

```sh
curl -fsS http://127.0.0.1:9100/readyz
./examples/rust/run.sh
curl -fsS 'http://127.0.0.1:9100/admin/v1/sow?topic=orders'
```

Clients connect to `ws://127.0.0.1:9000/v1/ws`. The HTTP admin API listens on `127.0.0.1:9100`. The default broker accepts anonymous connections and keeps data in memory. Stop it with Ctrl+C. See [configuration](docs/CONFIG_REFERENCE.md) and [security](docs/SECURITY_AND_AUTH.md) before changing those defaults.

## Explore the console

With Docker Compose v2, start the broker, simulator and Volts Operations Console together from a clean checkout. Stop any other local broker using ports 9000 and 9100 first.

```sh
docker compose up --build
```

Open [the console](http://127.0.0.1:8080), select **Live Stream** and inspect an order. Run `docker compose down` to remove the containers. For a local Vite setup, follow the [console guide](docs/console.md).

## Learn more

- [Run the user guide locally](docs/website.md) with search, screenshots and the interactive message lab.
- [Run the examples](examples/README.md) with a temporary broker or your own instance.
- [Understand snapshots, filters and replay](docs/wire-examples.md) and [how the engine works](docs/architecture/README.md).
- [Run a seeded demo](docs/OPERATOR_RUNBOOK.md) or [set up durable storage](docs/operations/deployment.md).
- [Test changes](docs/operations/qualification.md) and review the [requirements](docs/REQUIREMENTS.md), [engineering addendum](docs/ADDENDUM-01.md) and [traceability matrix](docs/traceability.csv).
- [Get the Volts logos and repository artwork](docs/brand/README.md).

The protocol names `flux.json.v1` and `flux.bin.v1` retain the project's [original naming](docs/decisions/0001-project-naming-volts.md). The project license is [undecided](docs/decisions/0002-license-unresolved.md). The packages are intended for local builds.
