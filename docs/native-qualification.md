# Standalone broker codec qualification

**Decision — retain the opt-in pilot.** The broker can run fixed SBE, the constrained Protobuf profile and authorized JSON adapters on a single standalone topic owner. The [operator guide](native-codecs.md) describes that scope. The current release packet has **0 of 76 qualifying experiments**. Production support, the E05 speed target and the 500-user desk remain open.

The [E05 epic](https://github.com/etaubman/volts/issues/350) integrates the [SBE plan](https://github.com/etaubman/volts/issues/352). This work targets the standalone broker on base `c26a91ff30463dff70ff0687d5222fe2315a9117`. The supplied VOLTS Performance 05–15 archive has SHA-256 `8959132a0e983fe9c5c335d9fb2c9b1c77cfe32b0a0baeb1bd910aa50b768b73`. The local P00–P16 identifiers in its SBE directory correspond to S00–S16 below. The [release checker](../scripts/check_native_release.py) checks the original experiment tables and source hashes. The public roadmap and issue states are unchanged.

## What the evidence establishes

| Work | Implementation and verification | Limit or pending evidence |
| --- | --- | --- |
| [P21](https://github.com/etaubman/volts/issues/468), [S00](https://github.com/etaubman/volts/issues/531) | [Archived JSON controls](native-baseline.md), [sealed registry](../crates/volts-codec/src/layout.rs), alias grants, disabled builds and startup rejection. The [microbenchmark](../crates/volts-codec/examples/codec_bench.rs) checks fresh and cached authorizations with 1, 100 and 10000 descriptors. | The broker caps configured native topics at 128. The registry benchmark does not open 10000 topics. Reproduce controls on owner hardware. |
| [S01](https://github.com/etaubman/volts/issues/532), [S02](https://github.com/etaubman/volts/issues/533) | [Negotiated profiles](decisions/0009-native-envelope.md), [wire tests](../crates/volts-protocol/tests/native.rs), [supplied vectors](../spec/sbe/v1/provisional/vectors.json). The parser checks stream boundaries separately from WebSocket and command semantics. | Keep the legacy v1 digests frozen. The two native metadata encodings are separate wire contracts. |
| [S03](https://github.com/etaubman/volts/issues/534), [S04](https://github.com/etaubman/volts/issues/535) | [Offline layout and compatibility rules](native-layouts.md), [checked views](../crates/volts-codec/src/wire.rs), upstream generator, differential tests and allocation checks. | A descriptor has one active layout version. Reject unapproved acting versions and nullable, grouped and variable SBE fields. |
| [P22](https://github.com/etaubman/volts/issues/469), [S05](https://github.com/etaubman/volts/issues/536), [S06](https://github.com/etaubman/volts/issues/537) | [Socket dispatch](../crates/volts-broker/src/server/native.rs), [owner](../crates/volts-broker/src/native/owner.rs), [admission and contention](../crates/volts-broker/src/native/admission_tests.rs). Capabilities require positive negotiation. A queued operation survives loss of its response channel. | Strict storage receipts are local. Reconcile a lost ACK using the same producer tuple. |
| [S07](https://github.com/etaubman/volts/issues/538), [S08](https://github.com/etaubman/volts/issues/539) | [Pinned stream](../crates/volts-broker/src/native/stream.rs), [typed plans](../crates/volts-broker/src/native/plan.rs), [short writes](../crates/volts-broker/src/ws_io.rs) and [owner tests](../crates/volts-broker/src/native/tests.rs). Filter exits use both images at the original position. | A slow consumer gets an explicit error. Initial replay holds the topic lock during its bounded scan. |
| [S09](https://github.com/etaubman/volts/issues/540), [S10](https://github.com/etaubman/volts/issues/541) | [Mixed policy, snapshot, paging, rank and protected delivery tests](../crates/volts-broker/tests/native_codecs.rs), [DX adapter](../crates/volts-broker/src/server/dx/codecs.rs), [window reconciliation](../crates/volts-broker/src/server/native/window.rs). | Single-topic display. Rendering, long-term churn and desk latency require separate evidence. |
| [P23](https://github.com/etaubman/volts/issues/470), [S11](https://github.com/etaubman/volts/issues/542), [S12](https://github.com/etaubman/volts/issues/543) | [Journal and recovery record](native-storage.md), [fault injection](../crates/volts-storage/tests/native_journal.rs) and [process drill](../scripts/native_recovery.py). Tests cover incompatible readers, ledger recovery, restoration, policy barriers and withdrawal. | The native owner handles its own sync and checkpoint work. R2 worker tuning does not apply. The complete fault cross-product and power-loss campaign remain open. |
| [S13](https://github.com/etaubman/volts/issues/544) | [Rust](../crates/volts-client/src/native.rs) and [Java](../clients/java/src/volts/client/NativeSession.java) live peers. [TypeScript](../clients/typescript/src/native_quote.ts) decodes exact values offline. [Generated peers](../scripts/test-native-clients.sh) exercise the supplied and extended fixtures. | The synchronous request limit is one per publisher. Reconnect and reconciliation are explicit. Browser delivery is outside this client scope. |
| [Protobuf](https://github.com/etaubman/volts/issues/504) | An independent canonical Protobuf reader, Prost and Java differentials, invalid payloads and a Protobuf-first owner. Both codecs share the same version and producer history. | Requires its own opt-in. Any broader Protobuf compatibility or performance claim needs its own agreed criteria and S15 review. Connect F05 is unchanged. |
| [S14](https://github.com/etaubman/volts/issues/545), [S15](https://github.com/etaubman/volts/issues/546) | [Measurements, negative controls and release procedure](native-bench.md), [76 experiments](../spec/sbe/v1/s15-experiments.csv). Every missed schedule remains visible. | Keep release and desk decisions separate. No qualifying paired A/A baseline or signed release is available. |
| [S16](https://github.com/etaubman/volts/issues/547) | Unsupported modes fail closed. The supplied P16 plan places independent extension decisions after S15. | No replication, cluster, transactions, multi-version layouts, new transport or browser worker rollout. |

## JSON dependencies and admission points

| Surface | Behavior for a native topic |
| --- | --- |
| Upgrade, HELLO, binding, receipts, heartbeat, cursor and policy controls | Text controls. Neither the header parser nor an echoed capability authorizes a binary operation. No client-supplied schema, path or plugin is evaluated. |
| Fast publish, prepared writes, coalescing, state and retries | Native requests enter the topic commit lane with a validated owned image. The owner checks expected version, key budget, immutable values and identity in order. No JSON shadow row is maintained. The legacy engine refuses writes to a native owner. |
| Data selection, filters, indexes and fan-out | Bind scalar ordinals once. Evaluate old and new membership against checked bytes. Reuse a body across compatible readers. A different binary representation requires a typed conversion. JSON business conversion requires the mixed switch. |
| Query, counts, snapshots, replay, projection and sorting | Enforce field and row grants before visibility or conversion. Only approved operations use the bounded adapters. Historical queries, derived views, SQL and joined plans cannot use the legacy store for a bound generation. |
| Bulk, transactional, queue, agent and replicated access | Refuse incompatible features before startup or before mutation. No transaction or replica acknowledgment can be obtained from a native write. |
| WAL, checkpoint, producer ledger, direct history, repair and backup | Distinct reader floor and catalog. Native checksummed records and frontiers replace the legacy JSON log for each registered topic. Never point a legacy tool at an active root. |
| Admin, metrics and console | The private stats API reports binding failures, row paths and frontiers. Raw administrative SOW and view queries cannot convert a native row implicitly. Use an authorized subscription or DX query for visible data. |
| SDKs, CLI and wire fixtures | Existing JSON and legacy binary clients retain their fixtures. Only the explicit clients in the [capability table](CLIENT_CAPABILITY_MATRIX.md) should select a native profile. The offline layout inspector assumes full local file access. |

## Reproduce the functional checks

Run these commands in a disposable checkout using the pinned Rust toolchain. The integration recipe also requires JDK 21, Python 3.11 with `websockets==16.0`, OpenSSL and the [generator prerequisites](../spec/sbe/v1/README.md). A generated peer is a test dependency. Neither the broker nor a connecting client downloads a schema.

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
cargo clippy --workspace --all-targets --locked --features volts-broker/native-codecs -- -D warnings
cargo test --workspace --locked --features volts-broker/native-codecs
cargo build --locked -p volts-codec --bin volts-layout
./scripts/test-native-clients.sh
python3 -B -m unittest discover -s scripts -p 'test_native_*.py'
python3 -B scripts/native_recovery.py --out target/recovery-drill --auth --graceful
```

Use a new output directory on each recovery run. The [storage guide](native-storage.md) describes the optional blocked-sync and archived binary checks. The [benchmark guide](native-bench.md) explains how to audit a complete release packet. Preserve all invalid runs, original denominators, compiler settings and binary hashes.

## Promotion and withdrawal

The local mixed-codec smoke test verified 2,560 receipts and 5,120 deliveries. All 12 native arms reported zero JSON business inputs and outputs. Scheduling failed in 27 of 32 arms, and repeated JSON CPU measurements varied materially. These results establish functional evidence only. Release review still requires a pinned control and reproducible builds on the target host, the 15% codec CPU gate, zero eligible-path JSON business materialization, matched performance and correctness campaigns, durability review, the 24-hour soak and signed operational review. The desk decision separately requires authenticated scaling through 500 clients and measured browser rendering.

Withdraw new bindings first. Stop admissions, preserve acknowledged positions and unknown producer tuples, and drain to a recorded cut. Back up the closed root, descriptor bundle, auth state and compatible binary. Restore separately with the same catalog and a read-only compatible reader. Reconcile before resuming. See [recovery and downgrade](native-storage.md#recovery-retention-and-downgrade) for exact switches and guard files.

## Wire review

[Q16](https://github.com/etaubman/volts/issues/520) covers transport parity. The [boundary tests](../crates/volts-protocol/tests/native_boundaries.rs) split multibyte envelope metadata at every byte, append incomplete successors and compare bounded owned and borrowed decoding around the transport cap. The [native vector suite](../crates/volts-protocol/tests/native.rs) checks absent, zero and full-width expected versions. An explicit null in an unsupported business field fails admission.

The live client harness interleaves PING and CLOSE with an unfinished publication and checks that the first complete write still receives offset 1. For both WS and WSS it records HTTP upgrade time separately from publication through the final reader, verifies all three durable receipts and twelve deliveries, and compares logical outputs. This is a correctness check. The Q16-B1 sustained wire-cost grid requires separate paired trials.
