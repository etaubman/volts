# P10 latest-state protocol and client compatibility

P10 freezes the latest-state contract. It does not emit `QUERY_DIFF_BATCH` frames. Default JSON sessions stay unchanged. `--dx-view-batches` remains off by default and still requires `--dx-commit-wake`.

The decision is [ADR 0008](../decisions/0008-latest-state-view-batches.md). Ratified Track C thresholds are recorded for later measurement. This phase does not run the paired C benchmark.

## Negotiation truth table

| HELLO / WELCOME | Latest-state result |
| --- | --- |
| no offer | exact query only |
| `dx_view_batch_v1` without `dx_extensions_v1` | echo is not proof; no optimized data |
| root plus offer, switch on, P10 | capability omitted until the sender works |
| positive `extensions.dx_view_batch_v1.version = 1` | reserved for a later phase |
| unknown version | omitted |
| `delivery: "latest"` without positive negotiation | `UNSUPPORTED_CAPABILITY` |
| latest-state fields on a changefeed | `UNSUPPORTED` |
| latest-state fields on an unapproved topic | `UNSUPPORTED` after negotiation; P10 never negotiates |

Declared capability stays separate from per-request activation.

## Request and downgrade

An eligible request names `delivery: "latest"`, `scope: "replaceable_state"` and an advertised period. Missing scope, an unknown period or a topic absent from the positive list is refused. Downgrade is a new connection: the client offers capabilities again and must not reuse a previous welcome.

Snapshot recovery still rebuilds from `SUBSCRIBE_QUERY` with a checkpoint. Edit ACK and `QUERY_DIFF_*` framing stay on the legacy path.

## Batch structure

`QUERY_DIFF_BATCH` carries `sid`, `epoch`, `dseq`, `queryRevision`, `fromRevision`, `toRevision`, `baseOffset`, `cut`, `sourceCut`, `group`, `part`, `parts`, `count`, `removes`, `upserts` and `moves`.

- `group` is the first `dseq` of the group.
- Parts start at 0 and stay consecutive. Other subscriptions may interleave.
- `baseOffset` must equal the last committed cut.
- Each key appears in only one of removes, upserts or moves.
- Final ranks form `0 .. count-1`.
- Size accounting includes envelope bytes. Pilot caps: 16 parts, 256 changed keys, 4 MiB group, existing 1 MiB frame limit.

Hard failure marks the previous complete window stale and does not advance the checkpoint.

## Quote state and protected events

Ordinary quote replacements may later collapse to the newest eligible version. Deletes, expirations, filter exits, window exits, fills, `FILLED`, `REJECTED`, `CANCELED` and `CANCELLED` are fences. A query cannot promise delivery for a row outside its window. Protected workflows keep a separate exact feed.

## Fixture consumers

```bash
python3 -B scripts/test_desk_p10_view_batch.py
(cd clients/typescript && npm test)
cargo test --locked -p volts-broker --test desk_performance_p10
```

`clients/typescript/src/view_batch.ts` and `scripts/desk_p10_view_batch.py` consume [the frozen fixtures](../../fixtures/dx/view-batch.json). `QueryStore` still accepts `ROWS` only during snapshots. An unnegotiated `QUERY_DIFF_BATCH` is unexpected delivery.

## Rollback

Leave the switch off. Exact `SUBSCRIBE_QUERY` traffic continues on the previous frames.
