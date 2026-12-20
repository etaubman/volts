# PARITY-DECISION (C03)

## Verdict

- Status: **PASS**
- Oracle-verified Volts parity: **true**
- Full reference parity claim: **false** (blocked without licensed reference runs)
- External reference broker attach: `EXTERNAL_UNATTACHED`

## Coverage accounting

| Metric | Count |
|---|---|
| Matrix rows | 21 |
| Oracle-verified rows | 18 |
| reference-broker-blocked / unknown rows | 3 |
| Intentional gaps (G01–G06) | 0 |
| C02 scenarios matched | 5 / 5 |

## Decision

ORACLE_VERIFIED_VOLTS: differential C02 matches independent oracle; external reference broker comparison remains EXTERNAL_UNATTACHED — full reference parity claim blocked.

## Evidence

- Matrix: `spec/v1/coverage-matrix.json`
- Differential: `target/evidence/C02/manifest.json`
- This manifest: `target/evidence/C03/manifest.json`
