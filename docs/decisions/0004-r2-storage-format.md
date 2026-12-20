# ADR 0004: R2 durable storage format

**Status:** Accepted (R2 freeze)  
**Date:** 2026-12-20

## Context

Milestone R2 requires a versioned WAL/journal with CRC32C, checkpoints, and recovery semantics before the first durable byte is written in production paths.

## Decision

- Little-endian records; segment magic `VLOG`, snapshot magic `VSNP`, format version `1`.
- Segment header is 48 bytes with CRC32C over the prefix including a zero CRC placeholder field.
- Journal records are JSON `JournalEntry` payloads framed as `u32` length + payload + `u32` CRC32C(payload).
- Checkpoint files embed a JSON `SnapshotBody` (committed `OwnerStore` + producer high-water marks) with a JSON footer and CRC.
- Partition directory holds `manifest.json`, immutable `segment-*.log`, and `checkpoint-*.snap`.
- Defaults: 256 MiB segments, sparse seek every 1024 records, group commit 1 MiB (1 ms in runtime wiring).

Golden vectors live under `fixtures/storage/` and are verified by gate `V17`.

## Consequences

- Future incompatible changes require `format_version` bump and migration tooling.
- Rollback: mount previous broker binary and retain prior checkpoint + segment set; do not auto-truncate acknowledged prefixes.

## Evidence

- `cargo run --locked -p volts-xtask --release -- verify --id V17`
- `spec/v1/storage-r2.json`