# Agent and contributor instructions

## Product

**Volts** — standalone Rust messaging and live state engine. Requirements: [`docs/REQUIREMENTS.md`](docs/REQUIREMENTS.md) (draft name "Flux"; see [ADR 0001](docs/decisions/0001-project-naming-volts.md)). Engineering Addendum 01: [`docs/ADDENDUM-01.md`](docs/ADDENDUM-01.md) (X01–X15, apply alongside the requirements).

## Scope by release

| Release | Agent focus |
|---|---|
| R0 | Contracts, oracle, deterministic generator, fixtures, offline CI |
| R1 (F1–F3) | Broker, volatile replay, worker-backed console, seeded demo, V01–V12, P01–P03, U01–U05 |
| R3 (F8–F9) | Views/joins/SQL, policy, durable queues, WASM isolation, console completion, V20–V22, U06, X11 |
| R4 (F10–F11) | Consensus, qualification, packaging, multi-site DR, ordering profiles, V23–V24, P07, X12–X14 |

## Repository layout

| Path | Purpose |
|---|---|
| `crates/volts-types` | IDs, errors, key encoding, shared types (no I/O) |
| `crates/volts-model` | Independent sequential reference oracle |
| `crates/volts-protocol` | v1 framing and limits |
| `crates/volts-broker` | R1 JSON WebSocket broker + health/metrics |
| `crates/volts-storage` | R2 journal, checkpoints, recovery, replay, queues |
| `crates/volts-raft` | F10 deterministic Raft core |
| `crates/volts-cluster` | F10 cluster metadata, fault harness, V23 |
| `crates/volts-shm` | F10–F11 Linux shared-memory transport (X12) |
| `crates/volts-qualify` | R4 F11 upgrade/soak/trace audit (V24, P07) |
| `deploy/` | R4 container image and manifest (F11.2) |
| `crates/volts-client` | Rust `flux.bin.v1` decoder (F5) and failover-aware JSON session |
| `crates/volts-embed` | In-process embeddable engine API (X07) |
| `crates/volts-views` | Incremental views, joins, bounded SQL (F8) |
| `crates/volts-schema` | Schema-to-type generation (X09) |
| `crates/volts-cli` | Developer CLI and analytical exports (X10) |
| `crates/volts-policy` | Identity, authorization policy, audit, runtime profiles (F9) |
| `crates/volts-wasm` | Sandboxed WASM transform isolation (X11) |
| `crates/volts-parity` | Coverage matrix, differential harness, performance lab, C01–C05 |
| `tools/sim` | Deterministic synthetic event generator |
| `clients/` | TypeScript, Python, C, C++, Java and C# SDKs |
| `crates/volts-ffi` | Shared library for C and C++ |
| `examples/` | Runnable client examples and isolated broker launcher |
| `apps/console` | Embedded operations UI shell |
| `website/` | Static user guide, interactive examples and Markdown exports. See [website checks](docs/website.md). |
| `xtask` (`volts-xtask`) | Verification runner, fixture digests, C01 parity reports |
| `tests/conformance` | V02 and contract tests |
| `spec/v1/` | Frozen v1 schemas, ops, errors |
| `spec/parity/` | C01 capability inventory |
| `fixtures/` | JSONL traces (accepted / rejected) |
| `docs/decisions/` | ADRs |
| `docs/ADDENDUM-01.md` | Engineering Addendum 01 (X01–X15) |
| `docs/traceability.csv` | Requirement → test mapping |

## Commands from the repository root

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
cargo run --locked -p volts-xtask --release -- verify --id V01   # … through V24, P01–P07, B01–B08, U01–U08, C01–C07, G01–G06, X01–X15
cargo run --locked -p volts-xtask --release -- r1-evidence
cargo run --locked -p volts-xtask --release -- r3-evidence
cargo run --locked -p volts-xtask --release -- r4-evidence
cargo run --locked -p volts-xtask --release -- r5-evidence
cargo run --locked -p volts-xtask --release -- r4-release-bundle
./scripts/test-sdks.sh  # All live examples and SDK tests, see examples/README.md
node scripts/sync-examples.mjs --check  # Regenerate without --check after editing examples
node scripts/test-website.mjs  # Playwright setup in docs/website.md
(cd clients/typescript && npm ci && npm run build && npm test)
(cd apps/console && npm ci && npm run typecheck && npm test && npm run build)
docker compose config --quiet
cargo run --locked -p volts-xtask -- fixtures digest
cargo run --locked -p volts-xtask -- parity inventory --reference ./private/reference.toml
cargo run --locked -p volts-xtask -- parity report --formats json,markdown
```

Unsupported phase IDs must exit nonzero with a clear message.

## Rules

- Do not add networking, production matcher, persistence, clustering, or performance claims in F0.
- Preserve existing owner-approved content; record conflicts in `docs/decisions/`.
- Keep the [MIT notice](LICENSE) with distributions and preserve third-party notices. See [ADR 0002](docs/decisions/0002-mit-license.md).
- PRs must list scope, test commands, evidence, and risks.

## Conflicts with requirements text

| Topic | Repository choice |
|---|---|
| Crate prefix | `volts-*` not `flux-*` |
| xtask package | `volts-xtask` |
| Subprotocol string in spec | `flux.json.v1` frozen per requirements §6 |
