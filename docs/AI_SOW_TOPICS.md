# AI agent and desk SOW topic catalog

Volts exposes **keyed SOW topics** for Trader Desktop (`td.*`), stack health, and the AI Agent Fleet (`agent.*`, `desk.state`). This document is the broker-side catalog for operators and integrators working under `control-plane/volts/`.

Wire transport: `flux.json.v1` WebSocket (`/v1/ws`), subscribe mode typically `snapshot_live` or stack-specific `SOW_AND_DELTA` aliases in TypeScript clients.

## Envelope shapes (two families)

### 1. Agent Fleet `AgentSowEnvelope` (execution-stack)

Used by `agent-fleet` live bridge and Trader Desktop ingest for high-frequency AI projections:

| Field | Type | Description |
|---|---|---|
| `topic` | string | Wire topic name (e.g. `agent.proposals`) |
| `seq` | u64 | Monotonic per-topic sequence |
| `kind` | string | Usually `"sow"` |
| `emitted_at_ms` | i64 | Wall time (ms) |
| `data` | object | Topic-specific payload |

Rust reference: `crates/agent-fleet/src/live_bridge/sow_envelope.rs` (read-only; not modified in this crate).

### 2. `volts-agent` typed envelope (guardrails + tooling)

Canonical schema for off-hot-path tooling (`volts-agent` crate):

```json
{
  "kind": "proposal",
  "topic": "agent.proposals",
  "sowKey": "agent:proposal:fleet-7:ord-42@orders",
  "headers": {
    "agentId": "fleet-7",
    "correlationId": "01HX…",
    "sessionId": "desk-session-1",
    "emittedAtMs": 1734892800000,
    "schemaVersion": 1
  },
  "body": { }
}
```

SOW key layout (`SowKeyConvention`): `{prefix}:{agent_id}:{suffix}` with optional `@target_sow_topic`.

Validation before publish: `volts_agent::validate_agent_publish` (`GuardrailConfig` limits payload size to `DEFAULT_LIMITS.max_payload_bytes`).

## Wave 6 extended channels (`volts-agent::wave6`)

See [`WAVE6_AI_WIRING.md`](WAVE6_AI_WIRING.md). Additive topics: `agent.advisory`, `agent.triage`, `agent.copilot.query`, `agent.copilot.response`, `agent.safety.telemetry`. Demo cold-start seeds them via offline replay.

## Canonical `agent.*` topics (`volts-agent::bus_schema`)

| Topic | `AgentMessageKind` | Key prefix | Purpose |
|---|---|---|---|
| `agent.proposals` | Proposal | `agent:proposal` | HITL action proposals awaiting approval |
| `agent.decisions` | Decision | `agent:decision` | Approval / rejection / defer outcomes |
| `agent.audit` | Audit | `agent:audit` | Append-only audit chain (hash-linked in `AgentAuditPublisher`) |
| `agent.alerts` | Alert | `agent:alert` | Structured situational alerts |
| `agent.heartbeat` | Heartbeat | `agent:heartbeat` | Fleet liveness (`HeartbeatBody.status`) |

`topics::ALL` lists exactly these five names for guardrail allowlists.

### Extended AI topics (demo seed + fleet)

Cold-start demo (`--demo`) also seeds topics aligned with Agent Fleet constants (not all are in `volts-agent::topics::ALL`):

| Topic | Demo payload highlights | Typical publisher | Typical consumer |
|---|---|---|---|
| `agent.debates` | `debate_id`, `consensus`, `dissent` | Agent Fleet negotiation export | Trader Desktop debate / timeline UI |
| `agent.timeline` | `entries[]` with `kind`, `summary` | ROI / timeline modules | Timeline, MCP audit views |
| `agent.roi` | `cumulative_bps_saved`, `prevented_risk_breaches` | Analytics agents | ROI scorecard |
| `desk.state` | `desk_id`, `scenario`, `walkthrough_ready` | Desk snapshot service | Copilot grounding |

Seed implementation: `volts_broker::demo::snapshot::ai_sow_topic_names()`.

### Payload reference (demo / showcase)

Demo rows embed fleet-compatible JSON under `data` (see `ai_envelope` in `demo/snapshot.rs`):

| Topic | `data` fields (demo) |
|---|---|
| `agent.alerts` | `alert_id`, `severity`, `headline` |
| `agent.debates` | `debate_id`, `consensus`, `dissent[]` |
| `agent.proposals` | `proposal_id`, `action`, `autonomy` (`hitl_required`) |
| `agent.decisions` | `decision_id`, `state`, `counterfactual_bps` |
| `agent.audit` | `mcp_tool`, `outcome` (typed audits use `AgentAuditBody` in tooling) |
| `agent.roi` | `cumulative_bps_saved`, `cumulative_usd_saved` |
| `agent.timeline` | `entries[]` |
| `desk.state` | `desk_id`, `scenario`, `walkthrough_ready` |

Production payloads may add fields; consumers should honor `schemaVersion` / inner `v` fields when present.

### `AgentAuditBody` (tooling)

| Field | Description |
|---|---|
| `action` | Human-readable action name |
| `targetSowTopic` / `targetSowKey` | Optional trading topic/key affected |
| `beforeSummary` / `afterSummary` | Redacted text snapshots |
| `approvalStatus` | `pending` \| `approved` \| `rejected` \| `not_required` |
| `auditSeq` | Monotonic sequence |
| `chainHash` | SHA-256 chain link |

### `TopicAnomalyBody` (`agent.alerts` generator)

`TopicAnomalyDetector` publishes alerts when rate, payload size, or staleness exceeds rolling-window sigmas (`AnomalyDetectorConfig`).

## Trader Desktop `td.*` topics (broker semantics)

| Topic | Loss / coalesce | Notes |
|---|---|---|
| `td.quotes` | Latest-by-key coalesce when behind | Quote storm protection |
| `td.orders` | Lossless | Protected feed |
| `td.executions` | Lossless | Protected feed |
| `td.control` | Lossless | Commands + acks |
| `td.control_ack` | Lossless | Protected (paired with control) |

Publisher-side field shapes for the full execution stack are documented in the repository root `docs/protocols/volts-sow-topics.md` (read-only reference for integrators).

Trader Desktop broker service subscribes on connect to `td.quotes`, `td.orders`, `td.executions`, `td.control` and merges `agent.proposals` / `agent.decisions` into HITL UI state (`agentSowStore.ts` in trader-desktop).

## TTL, eviction, and retention

| Mechanism | Applies to | Rule |
|---|---|---|
| Volatile retention | In-memory topics | `volatile_retention_entries` / `VOLTS_VOLATILE_RETENTION_ENTRIES` (entry count) |
| Byte retention | Large profiles | `VOLTS_RETENTION_BYTES_PER_TOPIC` per-topic replay log cap |
| SOW key cap | Keyed topics | `sow_max_keys` / `VOLTS_SOW_MAX_KEYS`; evicts lowest-version keys first (`volts-model`) |
| Row expiration | Per-publish TTL | `publish_with_expiration` deadlines → SOW remove at version |
| WAL retention | Durable topics | `wal_retain_entries` / `VOLTS_WAL_RETAIN_ENTRIES`; older sealed segments deleted |
| Bookmark expiry | Replay | `CURSOR_EXPIRED` when retention moves past cursor |

Agent topics in demo mode are **volatile** (no `--data-dir`): restart clears unless re-seeded.

## How consumers subscribe

```json
{
  "op": "SUBSCRIBE",
  "rid": "ai-1",
  "sid": "agent-proposals",
  "topic": "agent.proposals",
  "mode": "snapshot_live"
}
```

Trader Desktop uses the same pattern with optional `where` / `filter` predicates per symbol or desk.

## How publishers emit (Agent Fleet)

1. Build `AgentSowEnvelope` or `AgentEnvelope<T>` JSON.
2. `PUBLISH` with stable SOW `key` (showcase uses `showcase-{seed}`).
3. Pass `validate_agent_publish` in agent tooling before hitting a hardened broker.

Fleet live bridge constants mirror topic names in `TOPIC_AGENT_*` — keep names synchronized with this catalog and `volts-agent::topics`.

## Wave 7 extended topics

See [WAVE7_MULTI_AGENT.md](WAVE7_MULTI_AGENT.md) for handoffs, coordination, activity feed, QoS lanes, copilot query presets, and demo incident replay (`agent.handoffs`, `agent.coordination`, `agent.activity`).

## Related crates

| Crate | Role |
|---|---|
| `volts-agent` | Schema, guardrails, audit publisher, anomaly detector, SOW introspection, Wave 7 multi-agent/copilot helpers |
| `volts-broker::demo` | Deterministic cold-start seeds for AI + `td.*` |
| `volts-bridge` (stack) | Publishes `td.*` from execution events |

Smoke: `volts_agent::verify_agent_bus_schema()` (also gate-covered in broker tests).