# COVERAGE-MATRIX (C01)

Machine-readable source: [`spec/v1/coverage-matrix.json`](../spec/v1/coverage-matrix.json). Provisional YAML inventory: [`spec/parity/capabilities.yaml`](../spec/parity/capabilities.yaml).

## Reference attachment

| Field | Value |
|---|---|
| reference broker build | `UNKNOWN` (not bundled) |
| Attach status | `EXTERNAL_UNATTACHED` |
| Endpoint env | `REFERENCE_ENDPOINT` — optional hook only; CI never fabricates reference broker observations |
| Native oracle | `volts-model` sequential reference |

## Scoring axes

| Axis | R5 batch 1 status |
|---|---|
| Semantic (oracle-verified) | Rows with `ORACLE_VERIFIED` and passing `C02` differential |
| Wire / codec drop-in | Not claimed; JSON + `flux.bin.v1` documented |
| Operational / SDK | Console + CLI covered by native gates; reference broker SDK parity `BLOCKED_REFERENCE` |
| Comparative performance | `C04` oracle lab only; `C05` rejects reference broker ratio claims without measured reference |

## Mandatory families

Each family below must appear in the JSON matrix (denominator is never shrunk).

| Family | Representative gates | reference broker verdict pattern |
|---|---|---|
| Connections and framing | V01, V03, V15 | `BLOCKED_REFERENCE` until external run |
| Publish and subscribe | V02, V08–V10 | `ORACLE_VERIFIED` |
| Payloads | V04 | JSON verified; extended codecs `BLOCKED_REFERENCE` |
| SOW | V06, V07, V13, C02 | `ORACLE_VERIFIED` |
| Delivery | V10, V14, C02 | `ORACLE_VERIFIED` |
| Journal | V17–V19 | `ORACLE_VERIFIED` |
| Analytics | V20, P06 | `ORACLE_VERIFIED` (G02/G03 gaps) |
| Queues | V21, X08 | `ORACLE_VERIFIED` |
| HA | V23, X13, X14 | `ORACLE_VERIFIED` (availability divergence documented) |
| Operational surface | V22, U06, V24, P07 | `ORACLE_VERIFIED` |
| Wire and filters | V05, X04 | `ORACLE_VERIFIED` |

## Gap closures (G01–G06)

R5 Batch 2 closed all six C06 gap tickets (status `CLOSED` in JSON `gaps`). Verification is oracle-backed via `cargo run --locked -p volts-xtask --release -- verify --id C06`. External reference broker head-to-head for these extensions remains `EXTERNAL_UNATTACHED`.

## Verification

```bash
cargo run --locked -p volts-xtask --release -- verify --id C01
cargo run --locked -p volts-xtask -- parity report --formats json,markdown
```

Evidence: `target/evidence/C01/manifest.json`.