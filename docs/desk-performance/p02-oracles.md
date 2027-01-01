# P02 independent oracles

P02 adds a reference schedule, a strict ordered checker and named scenarios. It does not change the broker, the original desk script or default JSON behavior. Thresholds were later ratified and frozen; P02 oracle runs did not measure against them.

## Workload

`scripts/desk_p02_oracle.py` builds a seeded producer schedule with per-topic offsets, monotonic source IDs, visible rank, authorization revision and receipt level. The same logical events feed every named arm.

| Scenario | Role |
| --- | --- |
| `steady` | Full consumption. May claim full delivery only after the oracle agrees. |
| `bounded-stall` | One screen freezes after a few paints. All-sample age continues to rise. |
| `persistent-overload` | Rate gate fails. The trial cannot claim continuous full delivery. |
| `reconnect` | Same schedule after a reconnect marker. |

The original `scripts/dx_desk_load.py` remains the negative control.

## Checker

The independent checker rejects a duplicate source ID, a rank permutation with the same key set, a cut gap and a row mismatch. It does not import broker ranking or TypeScript `QueryStore`.

Changed-only samples keep the original T1 rule: a paint records age only when a visible row changed. All-sample measurement records every eligible paint, including a frozen screen.

## Evidence

```bash
python3 -B scripts/test_desk_p02_oracle.py
python3 -B scripts/desk_p02_oracle.py --out /tmp/p02-oracle --seed 5031
```

A valid trace must pass the same checker that rejects the two corruptions.
