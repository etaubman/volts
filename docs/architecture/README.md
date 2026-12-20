# Architecture guides

Volts is a standalone Rust messaging and live-state engine: SOW (state of the world), filtered pub/sub, durable journaling, Raft-backed replication, incremental views/joins, and a read-only SQL admin surface.

| Document | Contents |
|---|---|
| [Core engine](core-engine.md) | `volts-model` oracle, broker engine, `TopicRegistry`, fan-out, tail optimizations |
| [Replication & storage](../adr/0005-consensus.md) | Raft quorum, durable partition format (ADR 0004), recovery |
| [Wire protocol](../protocol.md) | `flux.json.v1` / `flux.bin.v1`, commands, admin HTTP |
| [Operations](../operations/README.md) | Deployment, metrics, qualification gates, runbooks |
| [Operations Console](../console.md) | `apps/console` GUI |

Repository map (crates): see [`AGENTS.md`](../../AGENTS.md).