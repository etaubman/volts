# Wave 7 — Multi-agent showcase & copilot SOW depth

Scope: `control-plane/volts/` only. Library entry point: `volts-agent`.

## Collaboration channels

| Topic | Purpose |
|---|---|
| `agent.handoffs` | Structured `HandoffEnvelope` between fleet roles with partition-scoped SOW keys |
| `agent.coordination` | Subscribe/ack/nack coordination fan-out (`CoordinationMessage`) |
| `agent.activity` | Ordered activity feed (observations, proposals, approvals) with correlation IDs |

SOW key sharding uses `AgentRole::key_shard_prefix()` so risk, triage, algo, trader, analytics, and copilot agents do not contend on the same key band.

## QoS lanes

`volts_agent::lane_for_topic` classifies topics into `critical` → `background`. Scheduler helpers (`sort_topics_by_qos`, `compare_delivery_tasks`) ensure `agent.alerts` and `td.*` preempt `agent.roi` / `agent.heartbeat` under backlog.

## Copilot read model

- **Query DSL:** `CopilotQuery` + presets (`ActiveRiskAlerts`, `PendingProposals`, …) with symbol, severity, role, time window, and top-N sort — `apply_copilot_query`.
- **Aggregation:** `build_copilot_read_model` joins alerts, proposals, slow-consumer advisories, topic health (`build_query_snapshot`), and activity tail.

HTTP (broker admin, off hot path):

- `GET /admin/v1/copilot/snapshot` — copilot JSON snapshot
- `GET /admin/v1/multi-agent/monitor` — Backend Monitor payload
- `GET /admin/v1/diagnostics` — includes `wave7MultiAgent` block

## Demo incident replay

`volts_agent::replay_multi_agent_incident(base_ms, correlation_id)` emits deterministic publish drafts for:

market-data spike → risk alert → algo urgency proposal → trader approval → activity close.

Demo cold-start seeds the three Wave 7 topics via `volts_broker::demo::ai_sow_topic_names()`.

## Tests

```bash
cd control-plane/volts
cargo test -p volts-agent --test wave7_multi_agent
cargo test -p volts-agent
```