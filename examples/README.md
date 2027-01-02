<a href="../README.md">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="../apps/console/public/brand/volts-horizontal-on-dark.svg">
    <img src="../apps/console/public/brand/volts-horizontal-on-light.svg" width="172" alt="Volts home">
  </picture>
</a>

# SDK examples

Start with one reading and two observations. The publisher gets an `ACK` with a commit offset. The subscriber sees an `UPSERT` for the same key and offset. The [Rust example](rust/first_reading.rs) checks both, including the contents of the reading.

```sh
./examples/run rust
```

Run commands from the repository root on Linux with Bash, [Rustup](https://rustup.rs/) and a C toolchain such as Debian's `build-essential`. The [pinned toolchain](../rust-toolchain.toml) and build dependencies download on first use. The [launcher](../crates/volts-broker/examples/sdk.rs) starts a fresh in-memory broker on a free loopback port, runs one client and shuts down. It opens no admin port. You can leave your usual broker running.

## Check prerequisites before building

Run `./examples/run --check python snapshot` for a local report or `./examples/run --check --json python snapshot` for machine-readable output. Use Linux, Bash 5 and GNU coreutils. Each tool probe has a two-second limit. The checker uses the catalog, reports the first failing phase and returns its exit code. It starts no broker and installs nothing. Cache checks indicate presence only. A successful check still needs a separate example run to verify the interaction.

## Pick a starting point

Each SDK has five runnable programs. Start with `readings` to follow a single reading. Use `publish` to inspect a receipt or `filter-exit` to see a row leave a view. The [JavaScript walkthrough](#javascript) shows the underlying WebSocket messages.

```sh
./examples/run --list
./examples/run python snapshot
./examples/run rust all
```

Omit the example name to run `readings`. Use `./examples/run all replay` to compare the SDKs that support the replay example. With every toolchain installed, `./examples/run all readings` runs the eight introductions and `./examples/run all` runs every program. A missing tool, rejected request, timeout or mismatch fails the run. For SDK tests and coverage reports, see [qualification](../docs/operations/qualification.md#coverage).

<!-- BEGIN EXAMPLES (scripts/sync-examples.mjs) -->

[Rust](#rust) · [TypeScript](#typescript) · [Python](#python) · [C](#c) · [C++](#cpp) · [Java](#java) · [C#](#csharp) · [JavaScript](#javascript)

## Rust

Rustup selects the pinned toolchain. [Run this set](rust/run.sh) with `./examples/run rust all`. [Rust SDK](../crates/volts-client/README.md)

| Source | Run from the repository root | What to check |
|---|---|---|
| [Publish and subscribe](rust/first_reading.rs) | `./examples/run rust readings` | Subscribe, publish one document, and match the live update key and offset to the ACK. |
| [Publish a document](rust/publish.rs) | `./examples/run rust publish` | Send two revisions for the same key. Compare their receipt offsets to see which write came later. |
| [Pipeline writes](rust/pipeline.rs) | `./examples/run rust pipeline` | Submit three sensors before awaiting their receipts. Map each result back to the right sensor by its producer sequence. |
| [Subscribe with a filter](rust/filter_exit.rs) | `./examples/run rust filter-exit` | Take an online sensor offline. Match the final write to the REMOVE event that takes it out of the subscriber’s view. |
| [Replay from a saved offset](rust/replay.rs) | `./examples/run rust replay` | Save an offset, publish a change and start a reader after the saved position. Check that it recovers the missed change. |
| [Query with a filter and projection](rust/query.rs) | `./examples/run rust query` | Publish one ONLINE sensor, query with a filter, projection, sort and limit, and print the row count. |

<details>
<summary>Sample output for Rust</summary>

Keys and long frames are abbreviated. Each command starts a fresh broker.

~~~text
$ ./examples/run rust readings
ACK rust-… at 1 (APPLIED)
UPSERT rust-… at 1 sensorId="rust-…" site="hall-a" status="ONLINE" value="0"

$ ./examples/run rust publish
sensor-a-… revision 7230 at offset 1 (APPLIED)
sensor-a-… revision 7235 at offset 2 (APPLIED)

$ ./examples/run rust pipeline
sensor-a sequence 1 reached offset 1
sensor-b sequence 2 reached offset 2
sensor-c sequence 3 reached offset 3

$ ./examples/run rust filter-exit
Visible reading-…
FILTER_EXIT reading-… remains on the topic

$ ./examples/run rust replay
Resumed after 1, recovered reading-… at 2

$ ./examples/run rust query
rows 1
~~~

</details>

## TypeScript

Use Node.js 24 and npm. [Run this set](typescript/run.sh) with `./examples/run typescript all`. [TypeScript SDK](../clients/typescript/README.md)

| Source | Run from the repository root | What to check |
|---|---|---|
| [Publish and subscribe](typescript/readings.mts) | `./examples/run typescript readings` | Subscribe, publish one document, and match the live update key and offset to the ACK. |
| [Publish a document](typescript/publish.mts) | `./examples/run typescript publish` | Send two revisions for the same key. Compare their receipt offsets to see which write came later. |
| [Read a filtered snapshot](typescript/snapshot.mts) | `./examples/run typescript snapshot` | Write three sensors, then verify that the initial snapshot contains only the two that match the filter. |
| [Subscribe with a filter](typescript/filter_exit.mts) | `./examples/run typescript filter-exit` | Take an online sensor offline. Match the final write to the REMOVE event that takes it out of the subscriber’s view. |
| [Replay from a saved offset](typescript/replay.mts) | `./examples/run typescript replay` | Save an offset, publish a change and start a reader after the saved position. Check that it recovers the missed change. |
| [Query with a filter and projection](typescript/query.mts) | `./examples/run typescript query` | Publish one ONLINE sensor, query with a filter, projection, sort and limit, and print the row count. |

<details>
<summary>Sample output for TypeScript</summary>

Keys and long frames are abbreviated. Each command starts a fresh broker.

~~~text
$ ./examples/run typescript readings
Snapshot TS-… value 0
Live TS-… value 25 ACK 2

$ ./examples/run typescript publish
sensor-a-… revision 7230 at offset 1 APPLIED
sensor-a-… revision 7235 at offset 2 APPLIED

$ ./examples/run typescript snapshot
Online sensors: sensor-a sensor-d

$ ./examples/run typescript filter-exit
TS-… left the online set FILTER_EXIT

$ ./examples/run typescript replay
Resumed after 1 recovered TS-… at 2

$ ./examples/run typescript query
rows 1 cut 1
~~~

</details>

## Python

Use Python 3.11 or later with venv and pip. [Run this set](python/run.sh) with `./examples/run python all`. [Python SDK](../clients/python/README.md)

| Source | Run from the repository root | What to check |
|---|---|---|
| [Publish and subscribe](python/readings.py) | `./examples/run python readings` | Subscribe, publish one document, and match the live update key and offset to the ACK. |
| [Publish a document](python/publish.py) | `./examples/run python publish` | Send two revisions for the same key. Compare their receipt offsets to see which write came later. |
| [Read a filtered snapshot](python/snapshot.py) | `./examples/run python snapshot` | Write three sensors, then verify that the initial snapshot contains only the two that match the filter. |
| [Subscribe with a filter](python/filter_exit.py) | `./examples/run python filter-exit` | Take an online sensor offline. Match the final write to the REMOVE event that takes it out of the subscriber’s view. |
| [Unsubscribe from a topic](python/unsubscribe.py) | `./examples/run python unsubscribe` | Subscribe twice. End one subscription, then verify that the other still receives the next change. |
| [Query with a filter and projection](python/query.py) | `./examples/run python query` | Publish one ONLINE sensor, query with a filter, projection, sort and limit, and print the row count. |

<details>
<summary>Sample output for Python</summary>

Keys and long frames are abbreviated. Each command starts a fresh broker.

~~~text
$ ./examples/run python readings
Snapshot PY-… 0
Live PY-… value 25 ACK 2

$ ./examples/run python publish
sensor-a-… revision 7230 at offset 1 APPLIED
sensor-a-… revision 7235 at offset 2 APPLIED

$ ./examples/run python snapshot
Online sensors: sensor-a sensor-d

$ ./examples/run python filter-exit
PY-… left the online set FILTER_EXIT

$ ./examples/run python unsubscribe
Panel closed
Audit received PY-… value 25

$ ./examples/run python query
rows 1 cut 1
~~~

</details>

## C

Use a C11 compiler. [Run this set](c/run.sh) with `./examples/run c all`. [C SDK](../clients/c/README.md)

| Source | Run from the repository root | What to check |
|---|---|---|
| [Publish and subscribe](c/readings.c) | `./examples/run c readings` | Subscribe, publish one document, and match the live update key and offset to the ACK. |
| [Publish a document](c/publish.c) | `./examples/run c publish` | Publish a config revision and check the broker’s acknowledgement for the request ID, receipt level and offset. |
| [Read a filtered snapshot](c/snapshot.c) | `./examples/run c snapshot` | Write three sensors, then verify that the initial snapshot contains only the two that match the filter. |
| [Subscribe with a filter](c/filter-exit.c) | `./examples/run c filter-exit` | Take an online sensor offline. Match the final write to the REMOVE event that takes it out of the subscriber’s view. |
| [Replay from a saved offset](c/replay.c) | `./examples/run c replay` | Save an offset, publish a change and start a reader after the saved position. Check that it recovers the missed change. |

<details>
<summary>Sample output for C</summary>

Keys and long frames are abbreviated. Each command starts a fresh broker.

~~~text
$ ./examples/run c readings
Snapshot row
Live C-… 2
ACK 2

$ ./examples/run c publish
Config C-… applied at 1

$ ./examples/run c snapshot
{"op":"ROWS",…}
{"count":"2","cut":{"0":"3"},"dseq":"3","epoch":1,"op":"SNAPSHOT_END","sid":"site"}

$ ./examples/run c filter-exit
{"op":"REMOVE","sid":"online","epoch":1,"dseq":"4","p":0,"offset":"2","key":"C-…","reason":"FILTER_EXIT"}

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
| [Publish and subscribe](cpp/readings.cpp) | `./examples/run cpp readings` | Subscribe, publish one document, and match the live update key and offset to the ACK. |
| [Publish a document](cpp/publish.cpp) | `./examples/run cpp publish` | Publish a config revision and check the broker’s acknowledgement for the request ID, receipt level and offset. |
| [Read a filtered snapshot](cpp/snapshot.cpp) | `./examples/run cpp snapshot` | Write three sensors, then verify that the initial snapshot contains only the two that match the filter. |
| [Subscribe with a filter](cpp/filter-exit.cpp) | `./examples/run cpp filter-exit` | Take an online sensor offline. Match the final write to the REMOVE event that takes it out of the subscriber’s view. |
| [Replay from a saved offset](cpp/replay.cpp) | `./examples/run cpp replay` | Save an offset, publish a change and start a reader after the saved position. Check that it recovers the missed change. |

<details>
<summary>Sample output for C++</summary>

Keys and long frames are abbreviated. Each command starts a fresh broker.

~~~text
$ ./examples/run cpp readings
Snapshot row
Live CPP-… 2
ACK 2

$ ./examples/run cpp publish
Config CPP-… applied at 1

$ ./examples/run cpp snapshot
{"op":"ROWS",…}
{"count":"2","cut":{"0":"3"},"dseq":"3","epoch":1,"op":"SNAPSHOT_END","sid":"site"}

$ ./examples/run cpp filter-exit
{"op":"REMOVE","sid":"online","epoch":1,"dseq":"4","p":0,"offset":"2","key":"CPP-…","reason":"FILTER_EXIT"}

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
| [Publish and subscribe](java/FirstReading.java) | `./examples/run java readings` | Subscribe, publish one document, and match the live update key and offset to the ACK. |
| [Publish a document](java/PublishReading.java) | `./examples/run java publish` | Send two revisions for the same key. Compare their receipt offsets to see which write came later. |
| [Read a filtered snapshot](java/SelectReadings.java) | `./examples/run java snapshot` | Write three sensors, then verify that the initial snapshot contains only the two that match the filter. |
| [Subscribe with a filter](java/FilterExit.java) | `./examples/run java filter-exit` | Take an online sensor offline. Match the final write to the REMOVE event that takes it out of the subscriber’s view. |
| [Unsubscribe from a topic](java/Unsubscribe.java) | `./examples/run java unsubscribe` | Subscribe twice. End one subscription, then verify that the other still receives the next change. |

<details>
<summary>Sample output for Java</summary>

Keys and long frames are abbreviated. Each command starts a fresh broker.

~~~text
$ ./examples/run java readings
Snapshot JAVA-… online
Live JAVA-… value 25 ACK 2

$ ./examples/run java publish
sensor-a-… revision 7120 -> 7125, ACK offsets 1 -> 2

$ ./examples/run java snapshot
Online sensor …-1
Online sensor …-3

$ ./examples/run java filter-exit
JAVA-… went offline, removed from the online sensors view

$ ./examples/run java unsubscribe
Panel stopped, audit received JAVA-…
~~~

</details>

<a id="csharp"></a>

## C#

Use the .NET 8 SDK. [Run this set](csharp/run.sh) with `./examples/run csharp all`. [C# SDK](../clients/csharp/README.md)

| Source | Run from the repository root | What to check |
|---|---|---|
| [Publish and subscribe](csharp/Program.cs) | `./examples/run csharp readings` | Subscribe, publish one document, and match the live update key and offset to the ACK. |
| [Publish a document](csharp/PublishReading.cs) | `./examples/run csharp publish` | Send two revisions for the same key. Compare their receipt offsets to see which write came later. |
| [Read a filtered snapshot](csharp/SelectReadings.cs) | `./examples/run csharp snapshot` | Write three sensors, then verify that the initial snapshot contains only the two that match the filter. |
| [Subscribe with a filter](csharp/FilterExit.cs) | `./examples/run csharp filter-exit` | Take an online sensor offline. Match the final write to the REMOVE event that takes it out of the subscriber’s view. |
| [Unsubscribe from a topic](csharp/Unsubscribe.cs) | `./examples/run csharp unsubscribe` | Subscribe twice. End one subscription, then verify that the other still receives the next change. |

<details>
<summary>Sample output for C#</summary>

Keys and long frames are abbreviated. Each command starts a fresh broker.

~~~text
$ ./examples/run csharp readings
Snapshot CS-… online
Live CS-… value 25 ACK 2

$ ./examples/run csharp publish
sensor-a-… revision 7120 -> 7125, ACK offsets 1 -> 2

$ ./examples/run csharp snapshot
Online sensor …-1
Online sensor …-3

$ ./examples/run csharp filter-exit
CS-… went offline, removed from the online sensors view

$ ./examples/run csharp unsubscribe
Panel stopped, audit received CS-…
~~~

</details>

## JavaScript

Use Node.js 24. No packages are needed. [Run this set](javascript/run.sh) with `./examples/run javascript all`. [Wire protocol](../docs/protocol.md)

| Source | Run from the repository root | What to check |
|---|---|---|
| [Publish and subscribe](javascript/first-reading.mjs) | `./examples/run javascript readings` | Subscribe, publish one document, and match the live update key and offset to the ACK. |

<details>
<summary>Sample output for JavaScript</summary>

Keys and long frames are abbreviated. Each command starts a fresh broker.

~~~text
$ ./examples/run javascript readings
Snapshot JS-… online
Live JS-… value 54000 ACK 2
Left the online set FILTER_EXIT
Unsubscribed. The offline sensor remains on the topic.
~~~

</details>

<!-- END EXAMPLES -->

## Read the result

The Rust client subscribes from `NOW`, then creates the reading. The six other SDK examples create the reading **before** subscribing. A `snapshot_live` subscription returns the current matching rows at a consistent point called the **cut**. After `SNAPSHOT_END`, a update of `25` arrives as a live change.

The [JavaScript walkthrough](javascript/first-reading.mjs) follows the [message lab](https://volts.ethantaubman.com/#lab) one step further. It filters for a single online sensor and fills it completely. Expect output like this, with a different key each run.

```text
Snapshot JS-… online
Live JS-… value 54000 ACK 2
Left the online set FILTER_EXIT
Unsubscribed. The offline sensor remains on the topic.
```

The last update brings the total to 120,000. The reading now has status `OFFLINE`, so the `ONLINE` subscription receives `REMOVE` with reason `FILTER_EXIT`. A new subscription without the status filter can still see the completed reading.

When adapting the [wire examples](../docs/wire-examples.md), match replies by request ID (`rid`) and deliveries by subscription ID (`sid`). Either can arrive first. A write applied in memory can disappear when the broker stops. Check the [achieved receipt level](../docs/RECEIPT_LEVELS.md) before relying on durability.

## Use a broker you started

To inspect the completed reading after the client exits, run a language's `run.sh` directly. Use a disposable, anonymous development broker. The examples write to `sensors` or `config`. Pass a task name to the script just as you would to the launcher, for example `./examples/rust/run.sh pipeline`.

Start the broker in the first terminal.

```sh
cargo run --locked -p volts-broker -- --ws-bind 127.0.0.1:9200 --admin-bind 127.0.0.1:9201
```

In the second terminal, check readiness, run the walkthrough and read the current state.

```sh
curl -fsS http://127.0.0.1:9201/readyz
VOLTS_WS_URL=ws://127.0.0.1:9200/v1/ws ./examples/javascript/run.sh
curl -fsS 'http://127.0.0.1:9201/admin/v1/sow?topic=sensors'
```

Find the printed key and `OFFLINE` in the response. For a longer stream on the same broker, run the simulator.

```sh
cargo run --locked -p volts-sim -- --seed 42 stream \
  --url ws://127.0.0.1:9200/v1/ws --rate 100 --events 1000
```

Stop the broker with Ctrl+C. If a direct run cannot connect, check the WebSocket port and the `/v1/ws` path. The language scripts default to `ws://127.0.0.1:9000/v1/ws`. The top-level `./examples/run` launcher always sets its own URL.
