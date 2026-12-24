# Architecture guides

Volts keeps the current row for each key and delivers changes to filtered subscriptions. A [working order](../wire-examples.md#session-lifecycle-json) illustrates how these fit together. A snapshot loads the row, a partial fill updates it, and a final fill removes it from the working-orders screen. The completed order stays in the topic.

| Question | Where to look |
|---|---|
| How does a publish reach subscribers? | [Core engine](core-engine.md) covers the topic registry, routing, filter exits and delivery. |
| What does a client put on the wire? | [Protocol reference](../protocol.md) covers the JSON WebSocket session, binary codec and HTTP endpoints. |
| When can I trust a write after restart? | [Receipt levels](../RECEIPT_LEVELS.md), [partition format](../decisions/0004-r2-storage-format.md) and [recovery](../runbooks/recovery.md) cover the journal and checkpoints. |
| Where is leadership decided? | [Broker leadership and log shipping](core-engine.md#cluster--raft-volts-raft-volts-cluster) describes live behavior. [ADR 0005](../adr/0005-consensus.md) covers the separate consensus design. |
| How do I observe a running broker? | [Operations](../operations/README.md) covers deployment, metrics, qualification and runbooks. The [Operations Console](../console.md) offers a visual inspection path. |

Use the [crate map](../../AGENTS.md#repository-layout) to find the implementation and the [runnable examples](../../examples/README.md) to test client behavior.
