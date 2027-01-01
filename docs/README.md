<a href="../README.md">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="../apps/console/public/brand/volts-horizontal-on-dark.svg">
    <img src="../apps/console/public/brand/volts-horizontal-on-light.svg" width="172" alt="Volts home">
  </picture>
</a>

# Volts documentation

Start with [one order in Rust](../README.md#run-your-first-order) or open the [interactive message lab](https://volts.ethantaubman.com/#lab) without installing anything. Both show a write from the publisher’s and subscriber’s points of view.

## Build a client

| I want to… | Run or inspect | Read next |
|---|---|---|
| Read keys, page a query and follow changes | [Application API](developer-experience.md) · [Implementation checklist](dx-progress.md) | [JSON extensions](../spec/dx/README.md) · [Live session test](../scripts/test-dx.py) |
| Pick a client and install its local package | [Seven SDKs](../README.md#choose-a-client) | [Examples by language](../examples/README.md) · [Capability matrix](CLIENT_CAPABILITY_MATRIX.md) |
| Try SBE or Protobuf on a standalone broker | [Run a quote](native-codecs.md) · [Compile a layout](native-layouts.md) | [Native wire profile](../spec/sbe/v1/README.md) · [Qualification](native-qualification.md) |
| See the JSON exchange | [Plain JavaScript](../examples/javascript/first-order.mjs) | [Handshake, snapshot and live messages](wire-examples.md#session-lifecycle-json) |
| Load the current rows before following changes | [TypeScript reducer](../examples/typescript/orders.mts) · [Python snapshot](../examples/python/snapshot.py) | [Subscription options](wire-examples.md#subscription-options) |
| Handle a record leaving a filtered view | [Java filter exit](../examples/java/FilterExit.java) | [Filter builder](https://volts.ethantaubman.com/#filters) |
| Stop a feed without closing the socket | [C# unsubscribe](../examples/csharp/Unsubscribe.cs) | [Protocol reference](protocol.md) |
| Track writes and decide when to report success | [C receipt](../examples/c/publish.c) · [Rust pipeline](../examples/rust/pipeline.rs) | [Publish receipt levels](RECEIPT_LEVELS.md) · [Strict pipelined durable receipts](protocol.md#durable-write-failures) |
| Scroll a sorted desk window or fan out `md.*` topics | [Viewport wire tests](../crates/volts-broker/tests/viewport_wire.rs) | [Subscription options](protocol.md#subscription-options) |
| Reconnect without missing a change | [C++ replay](../examples/cpp/replay.cpp) · [Rust bookmark](../examples/rust/replay.rs) | [Bookmarks and replay](wire-examples.md#bookmarks-and-replay) |

Run `./examples/run --list` at the repository root to find a command. Use [your own development broker](../examples/README.md#use-a-broker-you-started) when you want to inspect the resulting records.

## Run and operate Volts

1. **Start locally.** [Launch a broker](../README.md#keep-a-broker-running), [seed a demo](OPERATOR_RUNBOOK.md) or [explore the Volts Operations Console](console.md).
2. **Choose the operating profile.** Check [compatibility](COMPATIBILITY.md) and [current limits](LIMITATIONS.md), then review [configuration](CONFIG_REFERENCE.md), [security](SECURITY_AND_AUTH.md) and [deployment](operations/deployment.md).
3. **Verify the instance.** Check [health and metrics](operations/metrics.md), rehearse [backup and recovery](runbooks/recovery.md) and record an [upgrade and rollback plan](runbooks/upgrade-rollback.md). Before promoting a replica, follow the [writer fencing and failover runbook](runbooks/multi-site-dr.md).

### Diagnose a surprising result

| Symptom | First check |
|---|---|
| The example passed but the console shows no order | The launcher discards its broker. [Run the language script directly](../examples/README.md#use-a-broker-you-started) against the instance the console uses. |
| A working order disappeared after the last fill | Inspect the removal reason. [A filter exit](../README.md#follow-a-working-order) leaves the completed document on the topic. |
| A subscriber missed a change | Check the subscription’s delivery sequence, then [replay or take a fresh snapshot](wire-examples.md#bookmarks-and-replay). Two updates to one key can have nonconsecutive offsets. |
| An acknowledged write disappeared after restart | Check `ACK.achieved`, the data directory and the [recovery procedure](runbooks/recovery.md). |
| A listener is unreachable or a client cannot keep up | Start with [operator runbooks](operations/runbooks.md) and [broker metrics](operations/metrics.md). |

## Understand and change the engine

- [Architecture](architecture/README.md) follows a write through routing, storage and delivery. The [crate map](../AGENTS.md#repository-layout) locates the code.
- [Protocol contracts](../spec/v1/) and [fixtures](../fixtures/) define wire behavior. [Requirements](REQUIREMENTS.md), the [engineering addendum](ADDENDUM-01.md) and [traceability matrix](traceability.csv) connect behavior to verification.
- [Qualification](operations/qualification.md) lists test commands and [coverage reports](operations/qualification.md#coverage). Use the [benchmark methodology](PERFORMANCE_BENCHMARKS.md) to interpret performance results. [Repository statistics](REPOSITORY_STATS.md) pin revision, test counts and the latest public benchmark headline. [v0.1.4 release notes](releases/v0.1.4.md) record defaults, the journal upgrade, and open gates. [Unreleased notes](releases/unreleased.md) record the neutral default topic and template names.
- [Website maintenance](website.md) covers local previews, example generation and browser checks. [Brand assets](brand/README.md) includes logos, colors and repository artwork.

The [online guide](https://volts.ethantaubman.com/) is also [available in this checkout](../website/). For a specific revision, read the guide and run the broker from the same checkout.
