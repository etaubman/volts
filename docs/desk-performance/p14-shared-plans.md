# P14 shared-plan identity and shadow registry

P14 defines a private structural identity for live queries and a broker-scoped registry. `--dx-share-plans` still requires `--dx-commit-wake`. `--dx-plan-shadow` still requires `--dx-share-plans`. Every switch stays off by default. Private evaluators remain authoritative. No new capability is advertised.

## Identity

Public `planHash` values are unchanged. Sharing uses a descriptor that includes:

- broker instance, canonical topic, partition, generation and engine incarnation
- schema fingerprint and comparator version
- bound predicate, selection, sort direction, missing/null order and exact decimal mode
- plan limit
- proven access scope: tenant, policy revision, field allowlist and canonical row policy

Hash equality is only a lookup hint. Two descriptors that collide still compare in full. Equal plan text with a different policy closure, decimal sort mode or generation does not join.

Canonical topic identity does not bypass field restrictions. A session that asked for `events` still sees `events` in `sourceCut`. A session that asked for the deprecated `orders` alias still sees `orders`.

When the broker cannot prove equivalent access, the attach stays private and is isolated by principal.

## Registry

The registry lives on the broker runtime, never as a process-wide static. Entries move through Building, Ready, Retiring and Failed. One builder serves equivalent waiters. Cancelling the first waiter does not cancel the rest. The last detach cancels an unfinished builder. A stale release compares the instance token before removing a replacement.

`VOLTS_DX_FORCE_PRIVATE_PLANS=1` forces a private evaluator. Diagnostics under `deskPerformance.planRegistry` record attaches, joins, builds, waits and fragmentation reasons. Reasons never include filter text.

Until Track B P08 lands, shadow attach uses the existing live snapshot path. Shared delivery stays off.

## Tests

```bash
cargo test --locked -p volts-broker --lib plan_
cargo test --locked -p volts-broker --test desk_performance_p14
```

| Case | Result |
| --- | --- |
| P14-AC1 | Alias attach keeps the public topic and field scopes. Restricted rows stay masked. |
| P14-AC2 | 50 equivalent attaches share one builder. Cancelling the first leaves the rest. |
| P14-AC3 | Equal plan text with different policy closures does not join. |
| P14-AC4 | Forced hash collisions do not join. A stale release leaves the replacement registered. |
