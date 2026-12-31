# Volts compatibility matrix (R4 / F11.2)

Use this matrix to plan a client change, storage migration or deployment rehearsal. Each check covers a specific implementation or fixture. See [known limitations](LIMITATIONS.md) for what still needs verification on your hosts.

## On-disk storage (R2 format)

| From | To | Status | Evidence |
|---|---|---|---|
| `format_version` 1 | 1 | Reopen an existing partition and compare its state digest. | [V24 upgrade rehearsal](../crates/volts-qualify/src/upgrade.rs) |
| `format_version` 1 | 65537 | After the first committed transaction, later segments use version 65537. Version 1 frames stay readable by this release. | [ADR 0006](adr/0006-transaction-journal.md) |
| `format_version` 65537 | 1 | Refuse an in-place downgrade. Export and restore into a fresh generation, or restore the pre-upgrade backup. | [ADR 0006](adr/0006-transaction-journal.md) |
| `format_version` 2+ | 1 | Refuse the downgrade. Restore a backup from the target version. | [Storage format and downgrade check](../crates/volts-storage/src/format.rs) |

Ordinary publishes keep segment version 1. The reopen check covers that format. Test the candidate binary on a separate copy of your own data before switching writers. Keep the original backup for [rollback](runbooks/upgrade-rollback.md).

Transaction journals use segment version `65537` after the first committed transaction. A v0.1.3 reader rejects the new header. See [ADR 0006](adr/0006-transaction-journal.md).

## Cluster metadata

The [cluster library](../crates/volts-cluster/src/metadata.rs) versions its metadata independently of the partition format. These migrations apply to the cluster model. The broker's file-based leadership harness uses [separate state](architecture/core-engine.md#cluster--raft-volts-raft-volts-cluster).

| From | To | Procedure |
|---|---|---|
| V1 (`metadata_version: 1`) | V2 | Use `migrate_v1_to_v2` and check voters, cluster epoch and partition generations. |
| V2 | V1 | In-place downgrade is unsupported. Restore a compatible backup. |

## Wire protocol (JSON WebSocket)

Connect to `/v1/ws` with `flux.json.v1` and include version 1 in `HELLO.versions`. The [live server](../crates/volts-broker/src/server.rs) returns `UNSUPPORTED_VERSION` if that version is missing. It echoes the requested capabilities in `WELCOME`. An echoed value alone gives no guarantee that the broker implements a requested feature. Test the operation you plan to use with a [live client](../examples/README.md).

The separate [protocol profile library](../crates/volts-protocol/src/profiles.rs) checks version, compatibility, ordering and filter capabilities through `negotiate`. The table describes that library's contract.

| Profile | Wire version | Ordering modes | Scope |
|---|---|---|---|
| `volts-v1` | 1 | `per-key`, `per-partition`, `global-sequenced` | Durable topics, ordered groups, basic filters plus `is-null` and `in-set` |
| `basic-v1` | 1 | `per-key`, `per-partition` | Volatile topics with `eq`, `and`, `or` and `not` filters |

## Multi-site profiles (X13)

| Configuration | Write authority | How to assess it |
|---|---|---|
| Standalone broker | One node | Test volatile or durable [restart behavior](runbooks/recovery.md) against your selected storage mode. |
| Primary and replicas | Primary only, until promotion | Inspect per-topic lag and [replica confirmations](RECEIPT_LEVELS.md#replication). Fence the old writer before routing traffic to the new one. |
| Asynchronous geographic lab | Primary, then promoted secondary | [X13](../crates/volts-cluster/src/multisite.rs) simulates a WAN interruption, backlog and promotion. Use its unreplicated ranges to understand possible loss. |

The broker ships logs with `--replicate-from`. For sync-ack, upgrade durable replicas before the primary so they advertise their storage capability. [V23](../crates/volts-cluster/src/gates.rs) separately exercises a simulated cluster with injected faults. Rehearse [multi-site recovery](runbooks/multi-site-dr.md) with the intended network and storage.

## Ordering profiles (X14)

| Mode | Scope in the model | Strong sequencer required |
|---|---|---|
| `per-key` | One key | No |
| `per-partition` | One partition, the profile library's default | No |
| `global-sequenced` | Strong groups across partitions | Yes |

[X14](../crates/volts-model/src/ordering.rs) tests the ordering model. On a live JSON subscription, track [delivery sequence and commit offsets](protocol.md#identifiers-and-ordering) in their own scopes. Separate subscriptions can interleave on one socket.

## Container images

The [Dockerfile](../deploy/Dockerfile) packages `volts-broker` and `volts-cli` in one image with the broker as the entrypoint. The release command below builds the binaries and generates a CycloneDX software bill of materials (SBOM) and a manifest. It replaces the existing `target/release-bundle/` directory.

```sh
cargo run --locked -p volts-xtask --release -- verify --id V24
cargo run --locked -p volts-xtask --release -- r4-release-bundle
```

Inspect `target/evidence/V24/manifest.json` for the rehearsal result. The [bundle manifest](../xtask/src/release.rs) contains SHA-256 digests for the binaries, lockfiles and [MIT notice](../LICENSE), plus the SBOM component count. Keep `LICENSE` with the binaries when redistributing them. Record the deployed image digest separately. Run the [qualification checks](operations/qualification.md) independently of packaging.
