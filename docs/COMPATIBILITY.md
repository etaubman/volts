# Volts compatibility matrix (R4 / F11.2)

This table records supported upgrade paths, wire negotiation, and deployment profiles qualified through `V24`, `X13`, and `X14`.

## On-disk storage (R2 format)

| From | To | Status | Evidence |
|---|---|---|---|
| `format_version` 1 | 1 | Supported in-place reopen | `cargo run --locked -p volts-xtask --release -- verify --id V24` |
| `format_version` 2+ | 1 | **Refused** (unsafe downgrade) | `volts-storage::format::downgrade_allowed` |

## Cluster metadata

| From | To | Status | Notes |
|---|---|---|---|
| V1 (`metadata_version: 1`) | V2 | Supported migration | `volts-cluster::metadata::migrate_v1_to_v2` |
| V2 | V1 | **Refused** | Replay from backup; do not downgrade metadata in place |

## Wire protocol (JSON WebSocket)

| Subprotocol | Version | Ordering modes | Compatibility profile |
|---|---|---|---|
| `flux.json.v1` | 1 | `per-key`, `per-partition`, `global-sequenced` | `volts-v1` |
| `flux.json.v1` | 1 | `per-key`, `per-partition` | `basic-v1` |

Negotiation is fail-closed: unsupported capabilities, ordering modes, or profile combinations return `UNSUPPORTED` (see `volts-protocol::profiles::negotiate`).

## Multi-site profiles (X13)

| Profile | Write authority | Async replication | Qualified |
|---|---|---|---|
| Standalone | Single node | N/A | R1–R3 gates |
| Active-passive | Primary only | Sync bookmark optional | V23 |
| Async geographic lab | Primary + promoted secondary | WAN bridge with bookmark lag | `verify --id X13` |

## Ordering profiles (X14)

| Mode | Use | Strong sequencer required |
|---|---|---|
| `per-key` | Key-local order | No |
| `per-partition` | Partition order (default) | No |
| `global-sequenced` | Cross-partition strong groups | Yes |

## Container images

| Image | Binaries | Manifest |
|---|---|---|
| `volts-broker` | `volts-broker` | `deploy/Dockerfile` |
| `volts-cli` | `volts-cli` | bundled in release SBOM |

Build evidence: `cargo run --locked -p volts-xtask --release -- r4-release-bundle`.