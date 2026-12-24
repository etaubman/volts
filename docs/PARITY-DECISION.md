# PARITY-DECISION (C03)

## Verdict

- Status: **PASS**
- Oracle-verified Volts parity: **true**
- Full reference parity claim: **false** (blocked without external reference runs)
- External reference attach: `EXTERNAL_UNATTACHED`

## Coverage accounting

| Metric | Count |
|---|---|
| Matrix rows | 21 |
| Oracle-verified rows | 18 |
| Blocked or unknown rows | 3 |
| Closed gaps (G01–G06) | 6 |
| C02 scenarios matched | 5 / 5 |

## Decision

ORACLE_VERIFIED_VOLTS: C02 matches the independent oracle. The external reference remains EXTERNAL_UNATTACHED, so full parity is unverified.

## Evidence

- Matrix: `spec/v1/coverage-matrix.json`
- Differential: `target/evidence/C02/manifest.json`
- This manifest: `target/evidence/C03/manifest.json`
