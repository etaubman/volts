# Connect verification scripts

These commands record and check the Connect baseline. They do not start connectors and they do not change broker defaults.

```sh
python3 -B scripts/connect/test_f00_verify.py
cargo build --release --locked -p volts-broker --bin volts-broker --bin volts_stress_bench
python3 -B scripts/connect/f00_capture.py \
  --broker target/release/volts-broker \
  --stress-client target/release/volts_stress_bench \
  --out docs/connect/evidence/f00/report.json
python3 -B scripts/connect/f00_verify.py \
  --report docs/connect/evidence/f00/report.json \
  --broker-commit "$(git rev-parse HEAD)" \
  --stress-client target/release/volts_stress_bench
```

`f00_verify.py` fails when the broker commit or stress-client hash no longer matches the report, and when a capability is marked enabled without transcript evidence. See [the F00 baseline](../../docs/connect/baseline.md).

F01 contract checks:

```sh
cargo test --manifest-path connect/Cargo.toml --workspace --locked
cargo run --manifest-path connect/Cargo.toml --locked -p connect-cli -- validate connect/fixtures/kafka_inbound.json
```

See [the F01 contract notes](../../docs/connect/contracts.md).

F04 reader checks:

```sh
cargo test --manifest-path connect/Cargo.toml -p connect-volts-io --locked
```

See [the F04 reader notes](../../docs/connect/reader.md).

F05 codec checks:

```sh
cargo test --manifest-path connect/Cargo.toml -p connect-codecs --locked
```

See [the F05 codec notes](../../docs/connect/codecs.md).

F06 runtime checks:

```sh
cargo test --manifest-path connect/Cargo.toml -p connect-runtime --locked
```

See [the F06 runtime notes](../../docs/connect/runtime.md).

F07 operations checks:

```sh
cargo test --manifest-path connect/Cargo.toml -p connect-control --locked
docker compose -f connect/deploy/docker-compose.connect.yml --profile connect config --quiet
```

See [the F07 operations notes](../../docs/connect/control.md).

