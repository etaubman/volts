# Connect F01 contracts

Connect builds as its own Cargo workspace under [`connect/`](../../connect/Cargo.toml). The root workspace excludes that directory, so `cargo tree -p volts-broker` stays free of connector crates.

## Packages

| Package | Role in F01 |
|---|---|
| `connect-contract` | Manifest, envelope identity, settlement types, offline compiler |
| `connect-runtime` | Re-exports contract types until F06 |
| `connect-volts-io` | Reuses `flux.json.v1`, `/v1/ws` and default limits |
| `connect-testkit` | Fixture home |
| `connect-cli` (`volts-connect`) | `validate` command; no network |

## Validation

`volts-connect validate` compiles one or more route files. It rejects, before any socket opens:

- contract version other than 1
- unknown fields
- empty key with no `null_key` rule
- inline secrets or a `credentials_ref` that is not `secret://…`
- reliable inbound profiles that request `APPLIED` or set `allow_lossy`
- inbound and outbound topics that overlap, including `orders.*`

Canonical fixtures live in [`connect/fixtures`](../../connect/fixtures). Positive examples follow the Connect route envelope. Rejected examples are the F01-C02 cases.

Aeron routes fail compilation in this revision because that adapter is waiting on the SBE profile.

## Commands

```sh
cargo metadata --manifest-path connect/Cargo.toml --locked
cargo test --manifest-path connect/Cargo.toml --workspace --locked
cargo fmt --manifest-path connect/Cargo.toml --all -- --check
cargo clippy --manifest-path connect/Cargo.toml --workspace --all-targets --locked -- -D warnings
cargo run --manifest-path connect/Cargo.toml --locked -p connect-cli -- validate connect/fixtures/kafka_inbound.json
```

## Isolation

Compare `cargo tree --locked -p volts-broker` and `Cargo.lock` with the F00 baseline. F01 must not add a broker dependency.

## Rollback

Remove `connect/`, revert the root `exclude`, and leave broker data and `flux.json.v1` unchanged.
