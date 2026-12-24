# Volts

**Volts** is a standalone, open-source Rust messaging and live state engine—an open alternative to commercial messaging brokers. One repository ships the broker, deterministic reference oracle, SDKs (TypeScript, Rust, and conformance starters in other languages), the **Operations Console**, synthetic load tools, verification gates, and an reference parity matrix with honest `EXTERNAL_UNATTACHED` status when no licensed reference is attached.

> **Naming.** The requirements draft uses the product name **Flux** (`flux.json.v1`, `flux-server`). The shipped project name is **Volts** (`volts-*` crates, `volts-broker` binary). See [ADR 0001](docs/decisions/0001-project-naming-volts.md). Requirements text remains verbatim in [`docs/REQUIREMENTS.md`](docs/REQUIREMENTS.md).

## Architecture

```mermaid
flowchart TB
  subgraph clients
    TS["@volts/client\n(TypeScript)"]
    RS["volts-client\n(Rust binary)"]
    GUI["Operations Console\napps/console"]
  end
  subgraph broker["volts-broker"]
    WS["WebSocket flux.json.v1\n/v1/ws"]
    ADM["Admin HTTP\n/metrics /admin/v1/*"]
    ENG["TopicRegistry + Engine"]
    STO["Optional DurableLane\nvolts-storage"]
  end
  subgraph cluster
    RAFT["volts-raft / volts-cluster"]
  end
  subgraph truth
    ORA["volts-model oracle"]
  end
  TS --> WS
  RS --> WS
  GUI --> WS
  GUI --> ADM
  WS --> ENG
  ADM --> ENG
  ENG --> STO
  ENG --> RAFT
  ENG -.-> ORA
```

Deep dive: [`docs/architecture/core-engine.md`](docs/architecture/core-engine.md) · Wire reference: [`docs/protocol.md`](docs/protocol.md) · Wave 4 runbooks: [`docs/OPERATOR_RUNBOOK.md`](docs/OPERATOR_RUNBOOK.md), [`docs/AI_SOW_TOPICS.md`](docs/AI_SOW_TOPICS.md), [`docs/CONFIG_REFERENCE.md`](docs/CONFIG_REFERENCE.md) · Wave 10 turnkey: [`docs/WAVE10_TURNKEY.md`](docs/WAVE10_TURNKEY.md)

## Feature matrix vs reference broker (summary)

| Area | Volts (native gates) | reference broker comparative |
|---|---|---|
| SOW + filters + OOF | `V06`–`V10`, `C02` | Oracle-verified; external run `EXTERNAL_UNATTACHED` |
| Durable journal / recovery | `V17`–`V19`, `P05` | Oracle-verified |
| Views / joins / SQL admin | `V20`–`V22`, `U06` | Oracle-verified |
| Queues / policy | `V21`–`V22`, `X08` | Oracle-verified |
| HA / consensus | `V23`, `X13`–`X14` | Oracle-verified |
| Console + qualification | `U05`, `R6_*`, `P07`, `V24` | Native; reference broker SDK parity blocked without reference |
| Comparative perf ratios | `C04` lab | `C05` rejects claims without measured reference broker |

Full matrix: [`docs/COVERAGE-MATRIX.md`](docs/COVERAGE-MATRIX.md) · [`spec/v1/coverage-matrix.json`](spec/v1/coverage-matrix.json)

## Demo quickstart (Trader Desktop topology)

```bash
cargo run --locked -p volts-broker -- --demo
# WebSocket ws://127.0.0.1:19851/v1/ws · admin http://127.0.0.1:19852/readyz
curl -fsS http://127.0.0.1:19852/healthz | jq .
curl -fsS http://127.0.0.1:19852/admin/v1/monitor | jq '.sowTopicCount,.latencyUs'
```

## Quickstart (3 commands)

```bash
# 1) Broker
cargo run --locked -p volts-broker -- --ws-bind 127.0.0.1:9000 --admin-bind 127.0.0.1:9100

# 2) Synthetic stream
cargo run --locked -p volts-sim -- stream --url ws://127.0.0.1:9000/v1/ws --rate 1500 --events 20000

# 3) Operations Console (install deps once per clone)
cd apps/console && npm install && npm run dev
# → http://127.0.0.1:8080
```

## SDK examples

**TypeScript** (`clients/typescript`):

```typescript
import { VoltsSession } from "@volts/client";

const s = new VoltsSession({
  url: "ws://127.0.0.1:9000/v1/ws",
  hello: { rid: "demo", client: "readme" },
});
await s.open();
await s.send({
  op: "SUBSCRIBE",
  rid: "sub-1",
  topic: "orders",
  mode: "snapshot_live",
  where: "/region = 'EMEA'",
});
```

**Rust binary decode** (`crates/volts-client`): see [`docs/protocol.md`](docs/protocol.md).

## Release roadmap

| Release | Scope | Key exits |
|---|---|---|
| **R0** | Contracts, oracle, fixtures, offline CI | `V02`, traceability |
| **R1** | Single-node WS broker, sim, console shell, demo | `V01`–`V12`, `P01`–`P03`, `U01`–`U05` |
| **R2** | Durable journal, binary transport | `V13`–`V19`, `P04`–`P05` |
| **R3** | Views, queues, policy, SQL admin | `V20`–`V22`, `P06`, `U06` |
| **R4** | Raft, qualification packaging | `V23`–`V24`, `P07`, `U07` |
| **R5** | reference parity matrix & gap closure | `C01`–`C07`, `G01`–`G06`, `U08` |
| **R6** | Production hardening, console completion, tail/chaos/soak/SDK gates | `R6_E2E`, `R6_TAIL`, `R6_CHAOS`, `R6_SOAK`, `R6_SDK`, `DESKTOP_ACCEPT` |

## Health endpoints (admin listener)

| Path | Purpose |
| --- | --- |
| `/healthz` | Liveness JSON |
| `/livez` | Accepting traffic (not draining) |
| `/readyz` | Readiness + demo `sowTopicCount` |
| `/startupz` | Boot / topic visibility |
| `/admin/v1/monitor` | Backend Monitor snapshot (counters, latency estimates, safety, multi-agent) |

## Verification gates

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
cargo test --workspace --locked
cargo run --locked -p volts-xtask --release -- verify --id W10_TURNKEY
cargo run --locked -p volts-xtask --release -- verify --id V02   # … through V24, P01–P07, B01–B08, U01–U08, C01–C07, G01–G06, X01–X15
cargo run --locked -p volts-xtask --release -- verify --id R6_E2E
cargo run --locked -p volts-xtask --release -- verify --id R6_TAIL
cargo run --locked -p volts-xtask --release -- verify --id P07
VOLTS_FULL=1 cargo run --locked -p volts-xtask --release -- verify --id DESKTOP_ACCEPT
cd clients/typescript && npm run build && npm test
cd apps/console && npm run typecheck && npm run test && npm run build
```

Qualification guide: [`docs/operations/qualification.md`](docs/operations/qualification.md)

## Documentation index

| Doc | Description |
|---|---|
| [Requirements & plan](docs/REQUIREMENTS.md) | Draft 1.1 specification (Flux naming inside) |
| [Engineering Addendum X01–X15](docs/ADDENDUM-01.md) | Engineering contracts |
| [Architecture](docs/architecture/README.md) | Engine, protocol, replication |
| [Operations](docs/operations/README.md) | Deploy, metrics, runbooks, qualification |
| [Console guide](docs/console.md) | Operations Console UI |
| [Runbooks](docs/runbooks/README.md) | Recovery, upgrade, DR |
| [Traceability](docs/traceability.csv) | Requirement → test mapping |
| [Agent instructions](AGENTS.md) | Contributor / agent commands |

## License

Apache-2.0 is *proposed* for original code. The owner has not decided the license; **no `LICENSE` file** until recorded ([ADR 0002](docs/decisions/0002-license-unresolved.md)).