# Flux engineering addendum 01

**For the lead development agent · Apply alongside Flux Draft 1.1**

Base file — `Flux_Rust_Architecture_and_Requirements.md`  
Base SHA-256 — `862d2ba86e82839aac6016e1e63eb592705200c41282880df7ece6ceb7cd9693`

## Start here

Continue from the current branch and working implementation. Do not restart F0, regenerate the original specification or replace working modules simply to match suggested crate names. This addendum supplies the missing engineering contracts. Keep Flux independent of the trader desktop, including its repository, runtime, operations UI, seeded offline demo, test data and build pipeline.

1. Check the base revision and inspect the repository, tests and existing decisions. If the digest differs, reconcile the affected sections and record any conflicts. Continue unaffected work.
2. Add X01–X15 below to the existing traceability file. For each, record owner, phase, implementation paths, test entry point, dependencies, status, evidence and remaining gap. Accept existing implementations when verified. Never infer a pass from code inspection.
3. Preserve all original V, P, U, B, C and G cases. Extend the existing verification runner so each new case runs by ID, for example `cargo run --locked -p flux-xtask -- verify --id X01`. Keep the original exit-code and evidence rules. A skipped platform test is BLOCKED for that platform.
4. Implement the earliest incomplete dependency, including the tests, and continue through the phase plan. If a phase is already closed, add a focused catch-up ticket and rerun affected gates. Do not silently invalidate an already issued release or claim that it satisfies the new gates.
5. This is an implementation directive. A gap analysis alone does not complete the assignment. Finish each work package with working code, automated evidence and updated operator documentation.

The original safety, durability, entitlement and correctness invariants prevail. The requirements below expand the earlier design. Specific crate choices and initial tuning values are engineering defaults. Record measured alternatives in an ADR. Preserve all existing public contracts unless a migration is explicitly approved.

## Scope and sequencing

| Phase | Additional work | Release consequence |
|---|---|---|
| F0–F3 | Instrument allocation, queues and telemetry. Establish portable reference implementations and test interfaces. | Preserve the existing R1 schedule and UI qualification. |
| F4–F5 | X01–X05 and X07 | Required for R2. Keep the portable path as an oracle and fallback. |
| F6–F7 | X06 and X08 | Required for R2. Run against the durable implementation. |
| F8–F9 | X09–X11 | Required for R3. |
| F10–F11 | X12–X14 | Required for the complete product. Qualify each optional deployment mode separately. |
| F12 | X15 | Required for R5 alongside C01–C07 and G01–G06. |

“Optional deployment mode” means the operator can leave the feature disabled. Implement and test the feature before marking the expanded product complete. Schedule capable hosts for hardware-specific evidence. Missing resources block the affected claim, not unrelated development.

## X01 — Allocation and buffer ownership

**Base §§3–5, 14, 17.** Build a fixed-schema fast path using stable field IDs, reusable decoder scratch space, pre-sized key tables, generational slots, pooled payload blocks and bounded per-worker freelists. Route immutable payload handles. Send reclamation back to the owner when storage is shared across threads. A slot cannot be reused while a snapshot, socket writer or replay reader can still observe it. Limit backing-buffer retention by copying small long-lived slices when measured retention warrants it.

Instrument allocation count, bytes allocated, pool hits, misses, retained bytes, high-water mark and rejected reservations by stage. Use a thread-local counting allocator in a dedicated test build. Exclude setup, telemetry export, network drivers and the harness from the core count. Include lookup, matching, handoff and recycling. Report end-to-end allocation separately.

**Pass.** Warm 100,000 iterations, then route 10 million 128-byte fixed-schema messages through one publisher and one draining subscriber with a static filter and bounded preallocated buffers. Zero steady-state heap allocations inside the measured route, zero missing IDs and zero unreported fallback allocations. Repeat with 32 recipients and report references and payload copies separately. Deplete the pool deliberately, verify bounded rejection or backpressure, then recover without restart. For JSON, inserts, patches and snapshots report bytes/event and p99 allocation counts separately. Never extrapolate the simple-route result to those workloads.

## X02 — CPU topology and tail latency

**Base §3.** Discover the process CPU allowance, physical core siblings, heterogeneous core classes and NUMA nodes. Default to portable scheduling. Offer explicit thread affinity, placement diagnostics and configurable blocking, spin-then-park and dedicated polling modes. Do not infer physical topology from consecutive CPU numbers.

Example only for 16 equivalent physical cores: two ingress, eight state owners, two egress, two journal/replication workers, one query worker and one control worker. On smaller or hybrid systems reserve control capacity and reduce worker count. Allocate shard storage on its local node when possible. Separate frequently written counters and ring cursors to avoid false sharing.

**Pass.** Run B01, B04 and B13 with default and pinned placement at identical load. Record actual CPU masks, migrations, context switches, cache misses where available, idle CPU, queue delay and latency through p99.99. Test a two-CPU container and an invalid affinity map. Never bind outside allowed CPUs. Enable tuned defaults only after a reproducible benefit and no correctness regression. Publish separate evidence for multi-NUMA claims.

## X03 — Cross-thread communication

**Base §§3–4, 14.** Start with bounded channels. Use SPSC rings for stable one-producer/one-consumer lanes when profiling justifies them, bounded MPSC for shared admission and separate completion/control capacity. Maintain ownership of a rejected item at the sender. Reserve bytes before enqueue, return credits exactly once on consumption or cancellation and account for retained shared payloads. Keep timer, shutdown and journal progress possible under data saturation.

For a custom ring, document acquire/release publication, initialization, wraparound, drop and shutdown invariants. Prefer a reviewed safe library. No unsafe optimization without a portable fallback and independent review.

**Pass.** Exercise capacities 1, 2, 3 and 1,024 where supported, including refusal of unsupported capacities. Model-check small schedules with Loom or equivalent. Test wraparound using a reduced-width counter model, cancellation during handoff and receiver death. Reconcile 10 million unique IDs, credits and destructor counts. Saturate one lane for 60 seconds and verify another active partition continues committing every second.

## X04 — Compiled expression engine

**Base §7.** Preserve the existing grammar and three-valued semantics. Lower a typed AST to immutable instructions with a constant pool, resolved field IDs and fixed evaluation stack. Minimum operations include LOAD_FIELD, CONST, CMP, IN_SET, IS_NULL, IS_MISSING, NOT, AND, OR, JUMP_IF_TRUE, JUMP_IF_FALSE and RETURN. Short-circuit only on decisive values. UNKNOWN AND FALSE must return FALSE. UNKNOWN OR TRUE must return TRUE.

Verify operand types, constant bounds, jump targets, stack depth and termination before executing. Disallow backward jumps, unbounded recursion and remote bytecode uploads. Default maximum 512 instructions and 64 stack slots. Cache plans by normalized expression, codec, schema and authorization epoch. Retain an independent scan interpreter.

**Pass.** Run V05 through both engines with identical results across all 10 million expression-row pairs. Reject malformed instruction streams without panic. Verify permissions on cache reuse after policy changes. Demonstrate zero allocations during repeated evaluation of a compiled fixed-schema equality filter. Report compile time separately from evaluation time.

## X05 — Extended indexing

**Base §§5, 7.** Add composite equality and range keys with explicit left-prefix rules, ordered UTF-8 prefix search and inverted indexes for tags. Declare tokenizer, case sensitivity, separator escaping and null handling. Avoid accidental cross-field key collisions. Include expected selectivity, candidate count, residual predicates, build progress, memory and write cost in EXPLAIN.

Build from a pinned root, catch up from the retained suffix, validate at a common cut and switch atomically. On index corruption or rebuild failure fall back to an authorized scan or explicitly fail if the scan exceeds budget.

**Pass.** On 1 million rows, compare 10,000 seeded queries to the scan oracle, including Unicode, duplicate tags, nulls and composite collisions. During 100,000 changes build, cancel, replace and remove an index. Require zero mismatches and no stale slot reuse. Re-run B04/B05 with each index enabled and disabled.

## X06 — Observability and reproducible operations

**Base §§13–14.** Ship Prometheus metrics, OpenTelemetry traces via OTLP, example dashboards, alert rules and Compose monitoring profile. Correlate admission, sequencing, commit, projection and delivery with sampled trace context. Use bounded labels. Do not record payloads, secrets or user-supplied filters by default. Separate journal wait, match time and outbound queue delay.

Provide versioned configuration, schema validation, dry-run diff, effective configuration hash, expected-revision apply, rollback and a documented Git-managed deployment example. Keep secrets outside tracked files.

**Pass.** Demonstrate a sampled publish-to-delivery trace, three injected alerts and return to normal. Disconnect collectors for ten minutes. Exporter queues stay within caps, discarded telemetry reconciles, and P01 still passes. Compare metrics disabled versus production sampling with identical load. Target ≤5% throughput overhead. Reject stale revisions and invalid reloads without partial activation.

## X07 — Embedded Rust application interface

**Base §§3, 12.** Provide a public Rust library exposing a builder, topic definitions, publish and conditional mutation, query, snapshot-plus-live, bounded event streams, checkpoints, metrics and explicit drain/shutdown. No implicit listener, global singleton or forced ownership of the caller's async runtime. Return typed errors. Surface ownership and thread-safety for handles and borrowed records. Use the same state machine as the server.

**Pass.** Run the section 21 trace and V04–V08 in process and over WebSocket against the independent oracle. Start two isolated engines with identical topic names, shut down one with a blocked reader and prove the other remains correct. Repeat 100 create/drop cycles with no leaked workers or handles. Add an offline inventory example.

## X08 — Durable scheduling and priority queues

**Base §11.** Implement scheduled enqueue with an absolute UTC eligibility timestamp, priority bands, deterministic tie-breaking by original offset, per-queue fairness settings and dead-letter redrive. Persist schedule, attempts, deduplication identity and policy revision. Do not compare absolute timestamps using monotonic clock values. Recheck eligibility after a clock change or failover. Reuse lease fencing.

**Pass.** With a fake clock schedule 10,000 items across four priority bands. No early delivery, exact FIFO within equal priority and eligibility, and no duplicate active lease. In weighted mode use weights 8:4:2:1, continuously backlogged queues and 1,500 equal-cost claims. Expect 800/400/200/100 claims at cycle boundaries. Crash immediately before eligibility and immediately after claim. Replay the accepted ledger and rerun V21.

## X09 — Language bindings and schema generation

**Base §§5, 6, 12.** Provide Rust, TypeScript, Java, Python and C++ packages with versioned support tables. Share schemas and canonical fixtures, but keep independent decoding checks. Include generated typed records, signed and unsigned 64-bit tests, fixed decimals, explicit null versus absence, cancellation, reconnect, backpressure, OOF, delta repair, historical replay and typed errors. Define lifecycle and threading guarantees for every binding.

**Pass.** Build and install each package into a clean sample project. Generate twice and require identical artifacts. Run the same golden traces and disconnect suite in every language. Test both old and new clients against additive fields. Reject incompatible scale and key changes. Prove cancellation releases the subscription. Publish local package artifacts and examples without uploading to public registries.

## X10 — Analytical extensions and developer tooling

**Base §§9–10, 12.** Deliver versioned Protobuf schemas, Arrow IPC query results and Parquet export with explicit decimal scales, nulls, time zones and lineage. Support rolling variance, weighted averages, rank, distinct count and documented quantiles. Specify exact or approximate behavior per function, including retractions. Add CLI commands for topic discovery, publish, query, subscribe, history, replay, export and plan explanation. Enforce identical authorization in CLI and UI.

**Pass.** Round-trip 100,000 typed rows through each applicable format with zero unexplained differences. Compare aggregates after late changes, deletions and group moves to an independent rescan. For approximations predeclare the error bound and show observed error. Cancel a large export and verify cleanup. Test CLI exit codes for empty result, invalid query, expired cursor and denied access.

## X11 — Extension isolation

**Base §§6, 10, 13.** Define a versioned codec and transform interface. Declare supported operations, schema mapping, determinism, resource caps and upgrade policy. Use sandboxed WebAssembly for untrusted transforms. Deny filesystem, network, wall-clock and randomness by default. Apply memory, output and instruction limits. Never run unbounded extension code on a partition owner. Persist the module digest and revision needed for replay or journal the canonical transformed result.

**Pass.** Test a valid transform, infinite loop, allocation exhaustion, prohibited import, oversized output, trap and rollback during traffic. Fail the affected operation explicitly, preserve unrelated progress and reproduce the same committed result after restart. Require zero unauthorized host calls.

## X12 — Shared-memory transport

**Base §§3, 6, 14.** Implement a Linux same-host transport alongside TCP and WebSocket. Authenticate the peer over a local control socket, authorize the session and pass scoped handles to bounded per-direction rings. Define alignment, lengths, endianness, generation, producer/consumer sequence, publication ordering, maximum frame and reclamation. No process-local pointers on the wire. Treat shared input as mutable and untrusted. Validate and take an owned snapshot before relying on it. Never expose another principal's unread payload.

**Pass.** Run V03, V06, V08 and V15 over this transport. Kill either peer before and after frame publication, restart with a fresh generation and prove stale handles cannot advance new cursors. Test wrap, saturation, denied peer and malformed lengths. Compare p50 through p99.99, CPU and throughput with loopback TCP under identical semantics. Do not claim zero-copy without a measured copy inventory.

## X13 — Multi-site operation and disaster recovery

**Base §15.** Define standalone, active-passive, replicated partition and asynchronous geographic profiles. Document write authority, fencing, read freshness, ordering, conflict handling, replica placement, failback and backup independence. Require a declared recovery point objective (RPO) and recovery time objective (RTO) per profile before testing. Expose confirmed remote offset, measured lag and oldest unreplicated timestamp. Distinguish failover of a quorum member from loss of an entire region.

**Pass.** Rerun V23. For a proposed asynchronous lab profile use two sites, 80 ms round-trip delay, 10,000 events/s and a 60 s broken link. Demonstrate catch-up within 120 s after restoring adequate bandwidth. During a separate forced promotion with pending writes, fence the old writer, report the exact unreplicated range against the source ledger and prevent silent divergence. Never claim zero regional data loss for asynchronously acknowledged traffic. Test restoration from an independent archive with no original host available.

## X14 — Ordering and compatibility profiles

**Base §§4, 15, 24.** Implement explicit partition, topic and ordered-group modes. For a strong group, assign the order through one authoritative sequencer, record terminal commit or abort outcomes, track contiguous processed watermarks and release the next eligible result only after preceding positions are resolved. Account for filtered messages and idle partitions. Reject unsupported group combinations before acceptance. Preserve ordering when switching between replay and live.

**Pass.** Four concurrent producers, eight partitions, three topics, one million writes, two full subscribers, one filtered subscriber and a forced leader failure. Full subscribers and replay must agree exactly on the ordered group. Filtered output must be the matching subsequence. Measure p99 head-of-line delay versus partition mode. Loss of sequencing authority must halt strong progress explicitly. Record reference broker availability differences separately in C01. A quorum profile alone cannot satisfy a leaderless multi-writer availability case.

## X15 — Qualification and release accounting

**Base §24.** Expand C01 with every X case, link it to the corresponding capability or label it a Flux-only extension with an independent oracle. For each shared behavior run the same logical trace against the pinned authorized reference broker build. Include the exact reference configuration, observable differences and unresolved items. Retain the original C05 strict non-regression rule and G04–G06 improvement targets. Distinguish the 5% engineering margin from an at-least-as-fast claim.

**Pass.** Regenerate the report from raw artifacts on a clean host. Remove a required X case, corrupt one histogram, disable the reference adapter and substitute an outdated broker build in separate trials. Each trial must invalidate the relevant claim. The standalone broker, local UI and demo must remain usable offline even when comparison is unavailable. Missing reference broker evidence blocks R5.

## Required handoff after each implementation batch

Return the commit and branch, completed IDs, exact reproduction commands, before/after measurements, remaining failed or blocked IDs, evidence paths and next unblocked work. Include a rollback path for changed storage, protocol or operational behavior. Explain any departure from these defaults with data. Keep the base specification and this addendum together in the repository. Do not mark the product complete from a passing demo, synthetic reference traces or benchmark targets alone.
