# Volts for Rust

Use `FailoverClient` to follow a topic, resume from a bookmark and keep writes in flight across leader changes. The [first order](../../examples/rust/first_order.rs) subscribes to future EMEA orders, publishes a new one and checks both the delivered document and its offset.

Run from the repository root with the [local broker build tools](../../examples/README.md).

```sh
./examples/run rust
```

Look for `ACK` and `UPSERT` with the same key and offset. The launcher stops its temporary broker on exit. [Explore the Rust examples](../../examples/README.md#rust) to try a quote update, a filter exit, replay or a pipeline of writes.

## Use the client in another crate

For a Tokio application next to a checkout called `volts`, add these dependencies to its `Cargo.toml`. Adjust the path to suit your directory layout.

```toml
[dependencies]
volts-client = { path = "../volts/crates/volts-client" }
tokio = { version = "1", features = ["macros", "rt", "time"] }
serde_json = "1"
```

Copy [first_order.rs](../../examples/rust/first_order.rs) to `src/main.rs`. Start a [development broker](../../README.md#keep-a-broker-running) and run `cargo run` in your application. The example defaults to `ws://127.0.0.1:9000/v1/ws`. Set `VOLTS_WS_URL` to choose another endpoint.

`FailoverConfig::new([url])` accepts one or more candidate leaders. The client uses plaintext `ws://` and can follow a leader URL supplied by the broker. Use trusted endpoints over loopback or a secure tunnel, especially when passing credentials with `with_token`.

## Select a starting point

Pass the starting point as the last argument to `subscribe(sid, topic, filter, start)`. Use a distinct `sid` per subscription.

| Goal | Starting point |
|---|---|
| Follow future changes | `Start::Now` begins after the current head. |
| Recover missed changes | `Start::After(offset)` replays changes strictly after the saved offset, then continues live. See [replay.rs](../../examples/rust/replay.rs). |
| Read all retained changes | `Start::After(0)` begins at the oldest retained change. |

For an initial snapshot of current rows, see the [JSON WebSocket example](../../examples/javascript/first-order.mjs). The typed subscription API uses bookmarks.

Call `next_event(wait)` and route `Upsert` and `Remove` by `sid` and key. `Ok(None)` means the wait expired. Save each processed offset with your application state. The client's `delivered(sid)` tracks the subscription position and may advance before your application commits its work.

## Publish and collect receipts

`publish` and `delete` wait for a receipt. Use `offset` to identify the commit and `achieved` to check [durability](../../docs/RECEIPT_LEVELS.md).

For a [bounded pipeline](../../examples/rust/pipeline.rs), store each sequence returned by `submit` or `submit_delete`. Collect a `WriteOutcome` for each sequence using `next_outcome(wait)` and check `result`. Keep draining until you account for every sequence. `outstanding()` counts unanswered writes only, so completed outcomes may still be waiting.

By default the client allows 256 unanswered writes, 4 MiB of encoded requests and 65,536 queued events. A single larger write can travel alone. On `ClientError::Backlogged`, drain events or outcomes before resubmitting the unsent write.

## Recover after a connection change

The default request timeout is 5 seconds. The client searches for a leader for up to 15 seconds and retries unanswered writes using the same producer ID and sequence.

| Signal | Action |
|---|---|
| `Event::FailedOver` | Record the new leader and epoch. The client resumes subscriptions automatically. |
| `Event::Diverged` | Rebuild state based on the old history. The new leader's log ends before a previously delivered offset. |
| `Event::Revoked` or `ClientError::AuthRevoked` | Check permissions and credentials before reconnecting or resubscribing. |
| `ClientError::Rejected` | Inspect the returned JSON for the refusal and correct the request. |
| `ClientError::NoLeader` or `Timeout` during a write | Reconcile the result before issuing another write. `abandon_outstanding()` stops retries and returns sequences whose outcomes remain unknown. |

## Test and inspect the API

Run `cargo test --locked -p volts-client` for the scripted failover and framing tests. Build the API reference with `cargo doc --locked -p volts-client --no-deps`. The binary helpers `decode_binary_frame` and `decode_golden_payload` work independently of a live session.

The [throughput example](examples/pipelined_publish.rs) compares sequential publishing with windows of 8, 32 and 128. Use a disposable development broker. This command writes 80,000 updates to `example.pipelined`.

```sh
cargo run --locked --release -p volts-client --example pipelined_publish -- ws://127.0.0.1:9000/v1/ws
```

## Experimental SBE and Protobuf

Use [native::Session](src/native.rs) with a trusted `ws://` endpoint and the local operator's exact generation and fingerprint. Choose `Profile::Sbe` or `Profile::Protobuf` explicitly. JSON failover and the frozen fixture decoder keep their existing APIs.

```rust
use volts_client::native::{Floor, Profile, Session, Start};

let settings = Session::new(url, Profile::Sbe, "quotes", 1, fingerprint);
let mut reader = settings.subscriber(Start::Snapshot, None).await?;
let mut writer = settings.publisher(Floor::Durable).await?;
let receipt = writer.publish("ACME", quote_bytes, ("desk-7", 1), None).await?;
```

Supply the exact local [journaled layout](../../spec/sbe/v1/quote-durable.layout.json) fingerprint for a durable publisher. The Rust SDK uses `ws://` and does not enable a TLS provider. Use a secure tunnel when passing credentials through `.token(...)`.

An empty byte slice to `publish` deletes by key. Pass `Some(version)` as the last argument for a conditional write. Both handles own separate connections and keep at most one request in flight. Keep the original producer ID, sequence and bytes until reconciliation. A dropped write future or `Error::Unknown` fences the publisher. Reopen it and reconcile with the same identity.

Every `Event::Row` owns its bytes. Validate them against the bound application schema. Save a snapshot only at `Event::End`, then keep each processed position with application state. On a stream error or cancelled read, drop the reader and use `Start::After(position)` on a new one. Use `Start::Live` for future changes only.

The [runnable quote peer](examples/native_quote.rs) checks receipts, conflicts, ordered changes and replay against a generated Java client. See the [wire profile and test recipe](../../spec/sbe/v1/README.md).

### Fixed SBE handoff profile

For `volts.sbe.v1`, use `Session::fixed_sbe(url, topic, generation, layout_hash, layout)`. Construct `native::FixedLayout` from the approved manifest hash, schema ID, template ID, version and block length. Check `subscriber.fixed_metadata()` after a successful row for its authoritative previous version and ingest timestamp. The fixed profile supports `Floor::Applied` or `Floor::Durable`. The [AAPL example](../../spec/sbe/v1/fixed.md) uses a memory topic and the applied floor.
