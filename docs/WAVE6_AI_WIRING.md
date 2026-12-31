# Wave 6 — live AI integration with Volts

Brief contract for operators and integrators. The Wave 6 channels below are the live AI topic catalog for this checkout.

## New telemetry channels (`volts_agent::wave6`)

| Topic | Purpose |
|---|---|
| `agent.advisory` | Structured desk/agent advisories |
| `agent.triage` | Alert triage projections |
| `agent.copilot.query` | Copilot NL query envelope |
| `agent.copilot.response` | Copilot grounded response |
| `agent.safety.telemetry` | Safety-guard and HITL telemetry |

Schema generation: `WAVE6_SCHEMA_VERSION` (2); brokers accept version ≥ `WAVE6_SCHEMA_VERSION_MIN` (1).

## Subscribe mode

Use `snapshot_live` (or stack `SOW_AND_DELTA` aliases). AI telemetry subscriptions default to **`conflate`** with a 4096-key hold (`volts_agent::default_ai_telemetry_slow_policy`) so slow MCP/analytics consumers cannot stall `td.orders` / `td.executions` publishers.

## Envelope families

1. **Fleet** `AgentSowWireEnvelope` — `topic`, `seq`, `kind`, `emitted_at_ms`, `data` (optional `data.provenance`).
2. **Typed** `AgentEnvelope` — `headers.agentId`, `headers.correlationId`, `headers.schemaVersion`.

Validate before publish (tooling): `volts_agent::validate_live_ai_publish`. Stamp trace ids: `volts_agent::attach_provenance_to_envelope_json`.

## Offline demo replay

`--demo` seeds Wave 6 topics via `volts_agent::generate_offline_replay` (deterministic, no LLM). See `volts_broker::demo::wave6_ai_topic_names`.

## Metrics

Broker `/metrics` includes `aiTopics`: publishes, bytes, active subscribers, max lag, slow-consumer drops, SOW row count.

## Crates

| Crate | Role |
|---|---|
| `volts-agent` | Topics, schema, SOW stream helpers, query slices, fan-out policy, replay, metrics |
| `volts-broker` | `ai_wiring` hooks on publish/subscribe/metrics |