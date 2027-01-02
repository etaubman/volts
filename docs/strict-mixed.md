# Q02-12 mixed receipt qualification

From a clean checkout on a dedicated Linux host with the pinned Rust toolchain, local durable storage and no other broker or benchmark, run

```bash
bash scripts/strict-mixed.sh ../q02-mixed-results
```

Use a new output directory on the storage under test. Unset inherited broker overrides. The script records the revision, toolchain, CPU and command. It starts a fresh journal for each depth (1, 8, 32), sets the matching strict receipt pipeline depth on the child, and synchronizes two clients before each window of requests. Each publisher submits 1,024 distinct keys to orders. The clients reuse request IDs across connections. Only one negotiates and requests DURABLE. Each has its own producer sequence.

Read the three depth logs and exits.jsonl together. A passing run requires every strict row to have APPLIED and DURABLE, all offsets to be unique and contiguous, and replay after process kill to contain every durable result at its recorded offset with the original key and document. An advisory tail beyond the last durable ACK can be absent. The first strict append after replay must immediately follow the recovered prefix. Any unknown outcome requires reconciliation and prevents a pass. Keep failed directories with the logs.

The logs separate actual outcomes, unknown counts, peak outstanding client request bytes and observed ACK p99 and p99.9 in microseconds per session. The WAL snapshot gives final lag (appendedThrough minus syncedThrough), sync counts, and inline syncs. Divide syncedThrough by the sum of backgroundSyncs and inlineSyncs for writes per sync on the fresh journal. Restart timing includes the complete replay audit and the first new durable ACK. The observer serializes and logs each receipt, so these timings are diagnostic. Capacity comparisons require the separate paired benchmark. A reduced Q02_ROWS value is for smoke tests only and must be a positive multiple of 32. No dedicated-host result is recorded here.
