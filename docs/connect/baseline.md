# Connect F00 baseline

Pinned checkout: `main` at [`a787056ace52fcea19805c1b659807a992573028`](https://github.com/etaubman/volts/commit/a787056ace52fcea19805c1b659807a992573028). Working branch for this record: `cursor/connect-f00-baseline-dece`. Worktree was clean before the files in this directory and [`scripts/connect`](../../scripts/connect/README.md) were added.

Connect is opt-in. This phase records the broker, client and protocol facts later connector crates must reuse. It does not add a connector process, listener or broker dependency.

## Host and toolchain

| Item | Observed |
|---|---|
| Guest | Linux 6.12.120+, 4 CPUs, 15 GiB RAM |
| Rust | 1.88.0 from [`rust-toolchain.toml`](../../rust-toolchain.toml) |
| Node | 24.24.0 |
| Python | 3.12.3 |
| Docker Compose services | `broker`, `simulator`, `web` on loopback ports 9000, 9100 and 8080 |
| Default broker listeners | WebSocket `127.0.0.1:9000`, admin `127.0.0.1:9100` |

Owner i9-13900KF paired `roadmap_bench.py` rounds are **BLOCKED** on this guest. No Connect throughput number is recorded.

## Checks

[`docs/connect/evidence/f00/checks.txt`](evidence/f00/checks.txt) holds the command results.

- `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets --locked -- -D warnings` and `cargo test --workspace --locked` passed. Workspace tests: 1328 passed, 0 failed, 11 ignored.
- `docker compose config --quiet` passed.
- Console checks need the TypeScript client built first. After `clients/typescript` built, console typecheck, 86 tests and the production build passed.
- CI jobs on this checkout: `sdks`, `rust-lint`, `rust-test`, `verify-v-early`, `verify-v-mid`, `verify-x-through-r4`, `verify-r1-r3`, `verify-r5`, `verify-r6`, `frontend`.

## Frozen binaries

Release build: `cargo build --release --locked -p volts-broker --bin volts-broker --bin volts_stress_bench`.

| Artifact | SHA-256 |
|---|---|
| `target/release/volts-broker` | `5ab6a2d894471c8ea74f7703965a1a5a4ae7734f6ce89f20cbe1e3e0ee7957c5` |
| `target/release/volts_stress_bench` | `e2e73e7a61a000a1ff6408dc4e5cb1c3e0ab82eb6dec0c841b864b14b4a1cb3e` |
| `Cargo.lock` | `b79237f7fbfabde365a95bc8e34e468a113ada71e6d1ec0f36a5fc74ada7c7b2` |

`cargo tree --locked -p volts-broker` digest at capture: `40b84fbb62085a91b819abf12120f8fe172c569edb3ed3c975a74bb2947b67e8`.

## Symbol reconciliation

Every path named by the Connect repository anchors exists on this checkout. Line ranges still match the pinned review. Connect will **reuse** public protocol constants and **replace** failover-client progress defaults with a dedicated session in `connect/crates/volts-io`. No broker file is modified in F00.

| Symbol | Decision | Evidence |
|---|---|---|
| `SUBPROTOCOL` `flux.json.v1`, `WS_PATH` `/v1/ws` | reuse | [`crates/volts-protocol/src/lib.rs`](../../crates/volts-protocol/src/lib.rs) |
| Default limits 1,048,576 / 262,144 / 256 / 32 / 128 | reuse | [`crates/volts-protocol/src/limits.rs`](../../crates/volts-protocol/src/limits.rs) |
| `PublishAck` reduced to offset and achieved | replace for Connect writes | [`failover.rs`](../../crates/volts-client/src/failover.rs) lines 44–51 |
| `Event` omits snapshot markers | replace for Connect reads | same file lines 147–175 |
| `FailoverClient::open` starts a new producer | replace; persist caller identity | same file lines 411–443 |
| `reserve_write` assigns sequence | replace; caller supplies identity | same file lines 762–786 |
| `settle` accepts ACK with parsed offset | replace; require `APPLIED` and the declared floor | same file lines 904–933 |
| `deliver` advances the reconnect cutoff at enqueue | replace; advance after destination proof | same file lines 1100–1166 |
| DX HELLO offers `dx_extensions_v1` without `strict_receipt` | extend only in the Connect session | same file lines 1264–1308 |
| ACK `level`, `achieved`, `offset`, `duplicate` | reuse | [`ack.rs`](../../crates/volts-broker/src/ack.rs) lines 58–78 |
| Producer duplicate, conflict, unknown window | reuse | [`engine.rs`](../../crates/volts-broker/src/engine.rs) lines 4478–4544 |
| `PRODUCER_WINDOW` 16,384 | reuse | [`extras.rs`](../../crates/volts-storage/src/extras.rs) |
| Console navigation in `wireNavigation` | extend later in F11; no change now | [`apps/console/src/app.ts`](../../apps/console/src/app.ts) |
| Arrow 54 / Parquet 54 in `volts-cli` | reuse as fixture versions, not Flight | [`crates/volts-cli/Cargo.toml`](../../crates/volts-cli/Cargo.toml) |

`git diff --stat a787056ace52fcea19805c1b659807a992573028 HEAD -- Cargo.toml crates clients apps/console docs scripts` was empty before these Connect files.

## Capability transcripts

Full frames: [`evidence/f00/report.json`](evidence/f00/report.json). Capture command: [`scripts/connect/f00_capture.py`](../../scripts/connect/f00_capture.py).

Observed rules:

- A legacy `HELLO` with no capabilities returns `WELCOME` version 1, role `primary`, empty capability list and no `extensions`.
- Offering `strict_receipt` alone echoes that capability and still omits `extensions.strict_receipt`. The report marks `strict_receipt` false for that profile.
- Offering `strict_receipt` and `dx_extensions_v1` returns `extensions.strict_receipt.floor = DURABLE` on both the in-memory broker and the journaled broker.
- In-memory default publish achieved `APPLIED`. Journaled publish with `VOLTS_WAL_SYNC_MODE=inline` and `receipt:DURABLE` achieved `DURABLE`.
- An identical producer retry returned `duplicate: true` and the original offset. A changed payload with the same producer sequence returned `SEQUENCE_CONFLICT`.
- `BOOKMARK_ACK` returned `level: PERSISTED`. Resume with `MOST_RECENT` started after the stored offset, so the replay ended with no further `UPSERT`. That is the documented bookmark rule in [`docs/protocol.md`](../protocol.md#bookmarks).

## Feature reconciliation

Reconcile by observed code, not by plan date.

| Area | Observed on this checkout | Connect consequence |
|---|---|---|
| JSON sessions | Default path remains `flux.json.v1` | Keep using it. Do not require a binary session. |
| Strict receipts | Negotiated; floor appears only with `dx_extensions_v1` | F03 must check the floor, not the echoed capability. |
| Viewport module | Present in `volts-broker` | Outbound export uses unfiltered lossless subscribe, not viewport batches. |
| Shared memory | `crates/volts-shm` exists for X12 | Independent of Connect JSON workers. |
| SBE | No SBE codec or negotiated SBE session in this tree | Aeron/SBE adapter stays blocked until that work lands. JSON mapping remains the fallback. |
| Desk Performance | Open pull requests change publish batching, live subscription processing, conflation and shared query execution | Connect does not edit those broker paths. |

## Acceptance

**F00-C01.** The commands in [`scripts/connect/README.md`](../../scripts/connect/README.md) and this page resolve on a clean checkout of the recorded commit plus these files. Known baseline issue: console typecheck fails until `clients/typescript` is built. Isolation: treat that as a documented prerequisite, not a Connect defect.

**F00-C02.** [`scripts/connect/f00_verify.py`](../../scripts/connect/f00_verify.py) passed on the captured report. Changing the broker commit, changing the stress-client bytes, or marking `strict_receipt` enabled on the legacy memory transcript each failed the verifier. Transcript: [`evidence/f00/c02-negative.txt`](evidence/f00/c02-negative.txt). Unit controls: `python3 -B scripts/connect/test_f00_verify.py`.

## Active neighbouring work

Open Desk Performance pull requests on this repository change broker hot paths. F00 records that fact so later Connect phases keep connector crates separate. This baseline does not merge or rebase those pull requests.

## Rollback

Keep `a787056ace52fcea19805c1b659807a992573028` as the immutable broker baseline. Remove `docs/connect` and `scripts/connect` to unwind this phase. No broker data format changed.
