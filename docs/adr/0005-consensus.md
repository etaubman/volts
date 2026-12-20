# ADR 0005: Cluster consensus and replication transport

## Status

Accepted (F10.1, December 2026)

## Context

F10 requires three-node partition ownership, strict leader fencing, snapshot catch-up, deterministic fault injection for verification (V23), and eventual shared-memory colocated transport (X12). Volts must remain independent of external broker runtimes and preserve the in-process oracle as a fallback.

## Decision

1. **Consensus protocol** — Implement a **deterministic in-process Raft variant** in `crates/volts-raft` (library crate) rather than binding to an external C++/network Raft implementation. The log replicates opaque command blobs that delegate to `volts-storage` durable apply semantics on the leader. This keeps CI fully offline and makes the V23 fault harness reproducible with a seeded PRNG.

2. **Cluster coordination** — `crates/volts-cluster` holds cluster metadata (epoch, generation migrations, membership, partition routing), the simulated transport fault harness, client redirect/retry, disk-pressure watermarks, and the V23 verification gate.

3. **Fencing** — Authoritative writes require `(term, leader_epoch)` strictly greater than the highest observed pair on each voter. Stale leaders receive `NotLeader` with the current leader hint.

4. **Metadata migrations** — Versioned JSON records under `ClusterMetadataV1` → `ClusterMetadataV2` with explicit `metadata_version`, `cluster_epoch`, and per-partition `generation` tokens. Migrations are single-step forward only in F10.

5. **Snapshots** — Followers behind the retention window install checkpoints produced by the leader’s `volts-storage` snapshot format; installation is resumable and abortable (F10.2 / F10.3).

6. **Shared memory (X12)** — `crates/volts-shm` provides Linux `memfd` + `mmap` ring segments with cache-line isolated sequence counters, local Unix-socket peer authentication, and TCP/WebSocket fallback when SHM is unavailable.

## Consequences

- No new runtime dependency on openraft/raft-rs/tikv-raft; consensus behavior is fully specified by Volts tests.
- Multi-Raft production tuning (batching, pipelining) is deferred to F11; F10 optimizes for correctness and V23 coverage.
- SHM is Linux-only; other platforms skip X12 with a documented BLOCKED platform status (unchanged from addendum rules).

## Rollback

- Disable clustering: run single-node `volts-broker` / `volts-storage` without `volts-cluster`.
- Revert metadata version by restoring prior `cluster-metadata.json` from backup before mixed-version rollout.