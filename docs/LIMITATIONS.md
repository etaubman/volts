# Known limitations (R4 / F11.2)

Use the repository checks to establish what works for a specific build. Production readiness depends on the workload, hosts, persistence mode, failure scenarios and recovery objectives you verify. The [compatibility matrix](COMPATIBILITY.md) separates live broker behavior from the protocol libraries and simulations.

## Product scope

- The R5 native checks (`C01`–`C07`, `G01`–`G06`, `U08`, `X15`) include comparisons with an independent oracle. Full parity claims require separate measurements against a reference broker on a qualified host. Consult the [coverage matrix](COVERAGE-MATRIX.md).
- The [SDK checks](../scripts/test-sdks.sh) exercise live examples and language-specific tests. The `R6_SDK` gate checks binary codec fixtures. Review the [implementation plan](REQUIREMENTS.md#19-implementation-plan) for the wider qualification scope.
- A default local broker keeps state in memory. Configure `--data-dir` to retain a journal, then verify [receipt levels](RECEIPT_LEVELS.md). A successful publish can precede the local disk sync.
- Negotiated application APIs stay off until a client offers `dx_extensions_v1`. Transactions stay off until `--transactions` is set. The first transaction upgrades the journal to segment version 65537. See [ADR 0006](adr/0006-transaction-journal.md) and [v0.1.4 notes](releases/v0.1.4.md).
- `--transactions` is refused with cluster mode, synchronous replica receipts, demo mode, and volatile storage. A local transaction receipt does not prove that an asynchronous replica received the commit.

## Replication and geography

- An asynchronous replica can lag behind acknowledged writes. Promotion may lose that range. Record the per-topic offsets and fence the former writer before switching traffic. Rehearse [promotion and failback](runbooks/multi-site-dr.md) on the intended topology.
- Broker sync-ack requires one eligible replica's journal write. Assess replica fsync and quorum requirements separately. The optional shared-directory leadership harness depends on filesystem locking. [V23](../crates/volts-cluster/src/gates.rs) and [X13](../crates/volts-cluster/src/multisite.rs) exercise simulated cluster faults and WAN recovery.
- [P07](../crates/volts-qualify/src/soak.rs) scales a synthetic workload and includes checkpoint and WebSocket reconnect drills. `VOLTS_SOAK_HOURS=72` requests virtual hours. `VOLTS_SOAK_FULL=1` removes the virtual-duration cap. Compare `virtualSeconds` with `elapsedSecs` in the evidence. A 72-hour endurance claim requires a separate run measured in wall-clock time.

## Ordering

- The `basic-v1` library profile excludes durable topics and `global-sequenced` delivery. [X14](../crates/volts-model/src/ordering.rs) exercises strong groups that stop progressing when sequencing authority is lost.
- For live consumers, check `dseq` within a subscription. The default `drop_newest` policy can lose messages under pressure. Choose [disconnect and replay](protocol.md#slow-consumers) when each change matters, and plan a fresh snapshot if retained history expires.

## Packaging

- [Release packaging](COMPATIBILITY.md#container-images) builds locked binaries and an SBOM. Image publication, signing and verification belong to the deployment process.
- The shared-memory ring and peer authorization in [`volts-shm`](../crates/volts-shm/) are Linux-only (`X12`). Use the [JSON WebSocket](protocol.md#transports) for portable live clients.

## Development profile

Keep the `dev` runtime profile on trusted development systems. Before exposing a broker, verify the [deployment configuration](operations/deployment.md), TLS, allowed origins, client permissions and admin network isolation. Protect the admin listener separately from the WebSocket listener. Check both an authorized request and a rejected request.

## Rollback

Record the deployed image digest, configuration and offsets before an upgrade. Retain a complete, tested backup from that release. If the candidate accepts new writes, account for them before restoring the earlier state. Follow the [upgrade and rollback runbook](runbooks/upgrade-rollback.md) for the sequence and checks.
