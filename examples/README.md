<a href="../README.md">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="../apps/console/public/brand/volts-horizontal-on-dark.svg">
    <img src="../apps/console/public/brand/volts-horizontal-on-light.svg" width="172" alt="Volts home">
  </picture>
</a>

# SDK examples

Start with one order and two observations. The publisher gets an `ACK` with a commit offset. The subscriber sees an `UPSERT` for the same key and offset. The [Rust example](rust/first_order.rs) checks both, including the contents of the order.

```sh
./examples/run rust
```

Run commands from the repository root on Linux with Bash, [Rustup](https://rustup.rs/) and a C toolchain such as Debian's `build-essential`. The [pinned toolchain](../rust-toolchain.toml) and build dependencies download on first use. The [launcher](../crates/volts-broker/examples/sdk.rs) starts a fresh in-memory broker on a free loopback port, runs one client and shuts down. It opens no admin port. You can leave your usual broker running.

## Pick a starting point

Each SDK has five runnable programs. Start with `orders` to follow a single order. Use `publish` to inspect a receipt or `filter-exit` to see a row leave a view. The [JavaScript walkthrough](#javascript) shows the underlying WebSocket messages.

```sh
./examples/run --list
./examples/run python snapshot
./examples/run rust all
```

Omit the example name to run `orders`. Use `./examples/run all replay` to compare the SDKs that support the replay example. With every toolchain installed, `./examples/run all orders` runs the eight introductions and `./examples/run all` runs every program. A missing tool, rejected request, timeout or mismatch fails the run. For SDK tests and coverage reports, see [qualification](../docs/operations/qualification.md#coverage).

<!-- BEGIN EXAMPLES (scripts/sync-examples.mjs) -->

[Rust](#rust) · [TypeScript](#typescript) · [Python](#python) · [C](#c) · [C++](#cpp) · [Java](#java) · [C#](#csharp) · [JavaScript](#javascript)

## Rust

Rustup selects the pinned toolchain. [Run this set](rust/run.sh) with `./examples/run rust all`. [Rust SDK](../crates/volts-client/README.md)

| Source | Run from the repository root | What to check |
|---|---|---|
| [Follow an order](rust/first_order.rs) | `./examples/run rust orders` | Subscribe from the current head. Match the order key, document and offset in the live update to the acknowledged write. |
| [Publish a quote](rust/publish.rs) | `./examples/run rust publish` | Send two prices for the same key. Compare their receipt offsets to see which write came later. |
| [Pipeline writes](rust/pipeline.rs) | `./examples/run rust pipeline` | Submit three orders before awaiting their receipts. Map each result back to the right symbol by its producer sequence. |
| [Watch a filter exit](rust/filter_exit.rs) | `./examples/run rust filter-exit` | Fill a working order. Match the final write to the REMOVE event that takes it out of the subscriber’s view. |
| [Resume from a bookmark](rust/replay.rs) | `./examples/run rust replay` | Save an offset, publish a change and start a reader after the saved position. Check that it recovers the missed change. |

<details>
<summary>Sample output for Rust</summary>

Keys and long frames are abbreviated. Each command starts a fresh broker.

~~~text
$ ./examples/run rust orders
ACK rust-… at 1 (APPLIED)
UPSERT rust-… at 1 {"filled":"0","orderId":"rust-…","quantity":10,"region":"EMEA","status":"WORKING"}

$ ./examples/run rust publish
VOD.L-… bid 7230 at offset 1 (APPLIED)
VOD.L-… bid 7235 at offset 2 (APPLIED)

$ ./examples/run rust pipeline
VOD.L sequence 1 reached offset 1
AZN.L sequence 2 reached offset 2
SHEL.L sequence 3 reached offset 3

$ ./examples/run rust filter-exit
Visible order-…
FILTER_EXIT order-… remains on the topic

$ ./examples/run rust replay
Resumed after 1, recovered order-… at 2
~~~

</details>

## TypeScript

Use Node.js 24 and npm. [Run this set](typescript/run.sh) with `./examples/run typescript all`. [TypeScript SDK](../clients/typescript/README.md)

| Source | Run from the repository root | What to check |
|---|---|---|
| [Follow an order](typescript/orders.mts) | `./examples/run typescript orders` | Build a versioned view from a snapshot. Apply a partial fill and compare the resulting row version to the receipt. |
| [Publish a quote](typescript/publish.mts) | `./examples/run typescript publish` | Send two prices for the same key. Compare their receipt offsets to see which write came later. |
| [Select working orders](typescript/snapshot.mts) | `./examples/run typescript snapshot` | Write three orders, then verify that the initial snapshot contains only the two that match the filter. |
| [Watch a filter exit](typescript/filter_exit.mts) | `./examples/run typescript filter-exit` | Fill a working order. Match the final write to the REMOVE event that takes it out of the subscriber’s view. |
| [Resume from a bookmark](typescript/replay.mts) | `./examples/run typescript replay` | Save an offset, publish a change and start a reader after the saved position. Check that it recovers the missed change. |

<details>
<summary>Sample output for TypeScript</summary>

Keys and long frames are abbreviated. Each command starts a fresh broker.

~~~text
$ ./examples/run typescript orders
Snapshot TS-… fill 0
Live TS-… fill 25 ACK 2

$ ./examples/run typescript publish
VOD.L-… bid 7230 at offset 1 APPLIED
VOD.L-… bid 7235 at offset 2 APPLIED

$ ./examples/run typescript snapshot
Working orders: AIR.PA VOD.L

$ ./examples/run typescript filter-exit
TS-… left the working set FILTER_EXIT

$ ./examples/run typescript replay
Resumed after 1 recovered TS-… at 2
~~~

</details>

## Python

Use Python 3.11 or later with venv and pip. [Run this set](python/run.sh) with `./examples/run python all`. [Python SDK](../clients/python/README.md)

| Source | Run from the repository root | What to check |
|---|---|---|
| [Follow an order](python/orders.py) | `./examples/run python orders` | Await the initial order, then consume a partial fill from the asynchronous event stream. |
| [Publish a quote](python/publish.py) | `./examples/run python publish` | Send two prices for the same key. Compare their receipt offsets to see which write came later. |
| [Select working orders](python/snapshot.py) | `./examples/run python snapshot` | Write three orders, then verify that the initial snapshot contains only the two that match the filter. |
| [Watch a filter exit](python/filter_exit.py) | `./examples/run python filter-exit` | Fill a working order. Match the final write to the REMOVE event that takes it out of the subscriber’s view. |
| [Stop one subscription](python/unsubscribe.py) | `./examples/run python unsubscribe` | Subscribe twice. End one subscription, then verify that the other still receives the next change. |

<details>
<summary>Sample output for Python</summary>

Keys and long frames are abbreviated. Each command starts a fresh broker.

~~~text
$ ./examples/run python orders
Snapshot PY-… 0
Live PY-… fill 25 ACK 2

$ ./examples/run python publish
VOD.L-… bid 7230 at offset 1 APPLIED
VOD.L-… bid 7235 at offset 2 APPLIED

$ ./examples/run python snapshot
Working orders: AIR.PA VOD.L

$ ./examples/run python filter-exit
PY-… left the working set FILTER_EXIT

$ ./examples/run python unsubscribe
Panel closed
Audit received PY-… fill 25
~~~

</details>

## C

Use a C11 compiler. [Run this set](c/run.sh) with `./examples/run c all`. [C SDK](../clients/c/README.md)

| Source | Run from the repository root | What to check |
|---|---|---|
| [Follow an order](c/orders.c) | `./examples/run c orders` | Read an order through the C API. Copy borrowed fields before the next read and handle live data arriving ahead of its receipt. |
| [Publish a quote](c/publish.c) | `./examples/run c publish` | Publish a quote and check the broker’s acknowledgement for the request ID, receipt level and offset. |
| [Select working orders](c/snapshot.c) | `./examples/run c snapshot` | Write three orders, then verify that the initial snapshot contains only the two that match the filter. |
| [Watch a filter exit](c/filter-exit.c) | `./examples/run c filter-exit` | Fill a working order. Match the final write to the REMOVE event that takes it out of the subscriber’s view. |
| [Resume from a bookmark](c/replay.c) | `./examples/run c replay` | Save an offset, publish a change and start a reader after the saved position. Check that it recovers the missed change. |

<details>
<summary>Sample output for C</summary>

Keys and long frames are abbreviated. Each command starts a fresh broker.

~~~text
$ ./examples/run c orders
Snapshot {"op":"ROWS",…}
Live {"op":"UPSERT",…,"offset":"2",…}
ACK 2

$ ./examples/run c publish
Quote C-… applied at 1

$ ./examples/run c snapshot
{"op":"ROWS",…}
{"count":"2","cut":{"0":"3"},"dseq":"3","epoch":1,"op":"SNAPSHOT_END","sid":"desk"}

$ ./examples/run c filter-exit
{"op":"REMOVE","sid":"working","epoch":1,"dseq":"4","p":0,"offset":"2","key":"C-…","reason":"FILTER_EXIT"}

$ ./examples/run c replay
{"op":"REPLAY_BEGIN",…}
{"op":"UPSERT",…,"offset":"2",…}
{"count":"1","dseq":"3","epoch":1,"op":"REPLAY_END","sid":"catchup","through":{"0":"2"}}
~~~

</details>

<a id="cpp"></a>

## C++

Use a C++17 compiler. [Run this set](cpp/run.sh) with `./examples/run cpp all`. [C++ SDK](../clients/cpp/README.md)

| Source | Run from the repository root | What to check |
|---|---|---|
| [Follow an order](cpp/orders.cpp) | `./examples/run cpp orders` | Keep the snapshot and live frames in owning C++ objects. Check the update before the session goes out of scope. |
| [Publish a quote](cpp/publish.cpp) | `./examples/run cpp publish` | Publish a quote and check the broker’s acknowledgement for the request ID, receipt level and offset. |
| [Select working orders](cpp/snapshot.cpp) | `./examples/run cpp snapshot` | Write three orders, then verify that the initial snapshot contains only the two that match the filter. |
| [Watch a filter exit](cpp/filter-exit.cpp) | `./examples/run cpp filter-exit` | Fill a working order. Match the final write to the REMOVE event that takes it out of the subscriber’s view. |
| [Resume from a bookmark](cpp/replay.cpp) | `./examples/run cpp replay` | Save an offset, publish a change and start a reader after the saved position. Check that it recovers the missed change. |

<details>
<summary>Sample output for C++</summary>

Keys and long frames are abbreviated. Each command starts a fresh broker.

~~~text
$ ./examples/run cpp orders
Snapshot {"op":"ROWS",…}
Live {"op":"UPSERT",…,"offset":"2",…}
ACK 2

$ ./examples/run cpp publish
Quote CPP-… applied at 1

$ ./examples/run cpp snapshot
{"op":"ROWS",…}
{"count":"2","cut":{"0":"3"},"dseq":"3","epoch":1,"op":"SNAPSHOT_END","sid":"desk"}

$ ./examples/run cpp filter-exit
{"op":"REMOVE","sid":"working","epoch":1,"dseq":"4","p":0,"offset":"2","key":"CPP-…","reason":"FILTER_EXIT"}

$ ./examples/run cpp replay
{"op":"REPLAY_BEGIN",…}
{"op":"UPSERT",…,"offset":"2",…}
{"count":"1","dseq":"3","epoch":1,"op":"REPLAY_END","sid":"catchup","through":{"0":"2"}}
~~~

</details>

## Java

Use JDK 17 or later, curl and sha256sum or shasum. [Run this set](java/run.sh) with `./examples/run java all`. [Java SDK](../clients/java/README.md)

| Source | Run from the repository root | What to check |
|---|---|---|
| [Follow an order](java/FirstOrder.java) | `./examples/run java orders` | Read a filtered snapshot and a partial fill over one WebSocket session. Bound the wait for each phase. |
| [Publish a quote](java/PublishQuote.java) | `./examples/run java publish` | Send two prices for the same key. Compare their receipt offsets to see which write came later. |
| [Select working orders](java/SelectOrders.java) | `./examples/run java snapshot` | Write three orders, then verify that the initial snapshot contains only the two that match the filter. |
| [Watch a filter exit](java/FilterExit.java) | `./examples/run java filter-exit` | Fill a working order. Match the final write to the REMOVE event that takes it out of the subscriber’s view. |
| [Stop one subscription](java/Unsubscribe.java) | `./examples/run java unsubscribe` | Subscribe twice. End one subscription, then verify that the other still receives the next change. |

<details>
<summary>Sample output for Java</summary>

Keys and long frames are abbreviated. Each command starts a fresh broker.

~~~text
$ ./examples/run java orders
Snapshot JAVA-… working
Live JAVA-… fill 25 ACK 2

$ ./examples/run java publish
VOD.L-… bid 7120 -> 7125, ACK offsets 1 -> 2

$ ./examples/run java snapshot
Working order …-1
Working order …-3

$ ./examples/run java filter-exit
JAVA-… filled, removed from the working orders view

$ ./examples/run java unsubscribe
Panel stopped, audit received JAVA-…
~~~

</details>

<a id="csharp"></a>

## C#

Use the .NET 8 SDK. [Run this set](csharp/run.sh) with `./examples/run csharp all`. [C# SDK](../clients/csharp/README.md)

| Source | Run from the repository root | What to check |
|---|---|---|
| [Follow an order](csharp/Program.cs) | `./examples/run csharp orders` | Use one cancellation token to bound a snapshot, a publish and the matching live delivery. |
| [Publish a quote](csharp/PublishQuote.cs) | `./examples/run csharp publish` | Send two prices for the same key. Compare their receipt offsets to see which write came later. |
| [Select working orders](csharp/SelectOrders.cs) | `./examples/run csharp snapshot` | Write three orders, then verify that the initial snapshot contains only the two that match the filter. |
| [Watch a filter exit](csharp/FilterExit.cs) | `./examples/run csharp filter-exit` | Fill a working order. Match the final write to the REMOVE event that takes it out of the subscriber’s view. |
| [Stop one subscription](csharp/Unsubscribe.cs) | `./examples/run csharp unsubscribe` | Subscribe twice. End one subscription, then verify that the other still receives the next change. |

<details>
<summary>Sample output for C#</summary>

Keys and long frames are abbreviated. Each command starts a fresh broker.

~~~text
$ ./examples/run csharp orders
Snapshot CS-… working
Live CS-… fill 25 ACK 2

$ ./examples/run csharp publish
VOD.L-… bid 7120 -> 7125, ACK offsets 1 -> 2

$ ./examples/run csharp snapshot
Working order …-1
Working order …-3

$ ./examples/run csharp filter-exit
CS-… filled, removed from the working orders view

$ ./examples/run csharp unsubscribe
Panel stopped, audit received CS-…
~~~

</details>

## JavaScript

Use Node.js 24. No packages are needed. [Run this set](javascript/run.sh) with `./examples/run javascript all`. [Wire protocol](../docs/protocol.md)

| Source | Run from the repository root | What to check |
|---|---|---|
| [Follow a complete fill](javascript/first-order.mjs) | `./examples/run javascript orders` | Follow one order from a snapshot through a partial fill and a filter exit, then unsubscribe using the raw JSON protocol. |

<details>
<summary>Sample output for JavaScript</summary>

Keys and long frames are abbreviated. Each command starts a fresh broker.

~~~text
$ ./examples/run javascript orders
Snapshot JS-… working
Live JS-… fill 54000 ACK 2
Left the working set FILTER_EXIT
Unsubscribed. The filled order remains on the topic.
~~~

</details>

<!-- END EXAMPLES -->

## Read the result

The Rust client subscribes from `NOW`, then creates the order. The six other SDK examples create the order **before** subscribing. A `snapshot_live` subscription returns the current matching rows at a consistent point called the **cut**. After `SNAPSHOT_END`, a fill of `25` arrives as a live change.

The [JavaScript walkthrough](javascript/first-order.mjs) follows the [message lab](https://volts.ethantaubman.com/#lab) one step further. It filters for a single working order and fills it completely. Expect output like this, with a different key each run.

```text
Snapshot JS-… working
Live JS-… fill 54000 ACK 2
Left the working set FILTER_EXIT
Unsubscribed. The filled order remains on the topic.
```

The last fill brings the total to 120,000. The order now has status `FILLED`, so the `WORKING` subscription receives `REMOVE` with reason `FILTER_EXIT`. A new subscription without the status filter can still see the completed order.

When adapting the [wire examples](../docs/wire-examples.md), match replies by request ID (`rid`) and deliveries by subscription ID (`sid`). Either can arrive first. A write applied in memory can disappear when the broker stops. Check the [achieved receipt level](../docs/RECEIPT_LEVELS.md) before relying on durability.

## Use a broker you started

To inspect the completed order after the client exits, run a language's `run.sh` directly. Use a disposable, anonymous development broker. The examples write to `orders` or `quotes`. Pass a task name to the script just as you would to the launcher, for example `./examples/rust/run.sh pipeline`.

Start the broker in the first terminal.

```sh
cargo run --locked -p volts-broker -- --ws-bind 127.0.0.1:9200 --admin-bind 127.0.0.1:9201
```

In the second terminal, check readiness, run the walkthrough and read the current state.

```sh
curl -fsS http://127.0.0.1:9201/readyz
VOLTS_WS_URL=ws://127.0.0.1:9200/v1/ws ./examples/javascript/run.sh
curl -fsS 'http://127.0.0.1:9201/admin/v1/sow?topic=orders'
```

Find the printed key and `FILLED` in the response. For a longer stream on the same broker, run the simulator.

```sh
cargo run --locked -p volts-sim -- --seed 42 stream \
  --url ws://127.0.0.1:9200/v1/ws --rate 100 --events 1000
```

Stop the broker with Ctrl+C. If a direct run cannot connect, check the WebSocket port and the `/v1/ws` path. The language scripts default to `ws://127.0.0.1:9000/v1/ws`. The top-level `./examples/run` launcher always sets its own URL.
