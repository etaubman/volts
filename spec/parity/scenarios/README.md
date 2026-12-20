# Differential parity scenarios (C02)

Built-in scenarios ship in `crates/volts-parity/src/scenarios.rs`. Each scenario lists `capability_ids` from `spec/v1/coverage-matrix.json`.

Run:

```bash
cargo run --locked -p volts-xtask --release -- verify --id C02
```

Raw canonical traces are written to `target/evidence/C02/manifest.json`.