# Known limitations (R4 / F11.2)

Volts R4 completes replicated-service qualification (`V23`, `V24`, `P07`, `X12`–`X14`). The items below are explicit boundaries for operators and integrators.

## Product scope

- No public `LICENSE` until owner decision ([ADR 0002](decisions/0002-license-unresolved.md)).
- R5 native gates (`C01`–`C07`, `G01`–`G06`, `U08`, `X15`) use an independent oracle. A claim of full parity requires separate measurements from a reference broker on a qualified host. See the [coverage matrix](COVERAGE-MATRIX.md) for the current status.
- The [SDK checks](../scripts/test-sdks.sh) verify live examples. Full SDK qualification also requires the shared wire suite in [requirements §19](REQUIREMENTS.md#19-implementation-plan).

## Replication and geography

- **Asynchronous geographic replication does not provide zero RPO** for asynchronously acknowledged traffic (`X13` evidence documents unreplicated ranges on promotion).
- WAN lab harness uses time-compressed simulation in CI; full `VOLTS_SOAK_HOURS=72` endurance requires operator hardware and optional `VOLTS_SOAK_FULL=1`.
- Split-brain fencing rejects stale writers; operators must follow runbooks for promotion and failback.

## Ordering

- `basic-v1` rejects `global-sequenced` and durable-topic capabilities not in the subset matrix.
- Loss of sequencing authority **halts** strong-group progress until recovery (`X14`).

## Packaging

- Release bundle is reproducible from workspace lockfiles; image signing and external registry push are operator responsibilities.
- Shared-memory transport (`X12`) is **Linux-only**; other platforms must use TCP/WebSocket.

## Development profile

- `dev` runtime profile allows relaxed TLS and CORS; **do not** use for production (see `volts-policy::RuntimeProfile`).

## Rollback

- Revert container image digests listed in `target/release-bundle/manifest.json` and restore the last verified checkpoint per `docs/runbooks/upgrade-rollback.md`.