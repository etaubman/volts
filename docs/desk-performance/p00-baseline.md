# P00 baseline

Ground truth for Desk Performance on this checkout. No broker behavior changed. Proposed performance thresholds were not applied.

## Identity

| Item | Value |
| --- | --- |
| Reviewed pin | `8dd456258e3025d7f10b0fee8da3619221057061` |
| Measurement HEAD | `44cda392085c93c84b308e3783d6ae6e08721391` (roadmap branch; reviewed pin is an ancestor) |
| Remote default | `origin/main` |
| Merge base with `origin/main` | `8dd456258e3025d7f10b0fee8da3619221057061` |
| rustc | 1.88.0 (`6b00bc388`) |
| Host | Linux KVM, 4× Intel Xeon, 1 thread/core |
| Debug broker SHA-256 | `408a6899ffca003c43c52ba815e3cb2d3b82db0bbf4dea463ecdd439e7e63879` |
| Release broker SHA-256 | `b30fe3f8605bf110f9fa4b15dad092bdceae078278d36ac9bec337dcd8ec9f30` |
| Untouched T1 SHA-256 | `5534b55045ac60caca164c45059978556df18151904a5bb1d3238b830cbbced2` |

The release broker was built in `/tmp/p00-rel-a`. Debug binaries used the workspace `target/` directory. Source map entry points named in the package were present; `queue_publish` still flushes on topic change, and the DX stream loop still uses a 20 ms interval.

## Controls (P00-T2)

| Control | ID | Result |
| --- | --- | --- |
| `cargo fmt --all -- --check` | P00-T2-FMT | pass |
| `cargo clippy --workspace --all-targets --locked -- -D warnings` | P00-T2-CLIPPY | pass |
| `cargo test --workspace --locked` | P00-T2-WS | 1321 passed, 0 failed, 11 ignored |
| `cargo test --locked -p volts-broker --test dx_integration` | P00-T2-DX | 51 passed |
| TypeScript `npm test` | P00-T2-TS | 84 passed |
| `cargo test --locked -p volts-broker --lib` | P00-T2-LIB | first run: 478 passed, 1 failed, 4 ignored |

### Prior failure

`P00-FAIL-WAL-SYNC`: `wal_sync::tests::a_stuck_sync_crosses_the_backstop_and_counts_inline_syncs` failed once with `in_flight: false` and `inline_syncs: 3`. An immediate retry of that test passed. The earlier workspace run had already passed. Treat this as an unresolved flake until a later clean lib run.

## Identical builds (P00-AC1)

Two copies of the debug broker ran the same seeded trace on topic `events`: publish A/B/C, ranked query limit 2, exact changefeed, then replace C. After dropping connection-local IDs, ACK levels, offsets, ranked membership and exact CHANGE frames agreed. Evidence: `docs/desk-performance/evidence/identical-builds.json`.

## Desk trials (P00-T3)

All runs used the untouched `scripts/dx_desk_load.py` on disposable loopback.

### Official 500-user command

```bash
python3 -B scripts/dx_desk_load.py --binary "$CAND" --users 500 --drivers 10 \
  --seconds 30 --protected 20000 --market 50000 --seed 5031 --max-mib 3072
```

| Quantity | Value |
| --- | --- |
| Exit | 1 |
| Sockets ready | 500 |
| Status | incomplete |
| Fills sent / ACK | 34,063 / 31,875 |
| Quotes sent / ACK | 41,547 / 37,451 |
| Quote backpressure events | 13,523 |
| Requested fills ACK | 600,000 |
| Peak broker RSS | 803,344 KiB |
| Display samples | none (drain incomplete) |
| Result | failed |

Offered 20,000 protected/s and 50,000 quotes/s were not sustained. This trial is overload/under-drive evidence. It is not a freshness measurement.

### Under-driven 100-user full-rate trial (P00-AC2)

100 users, 5 s, 20,000 protected/s, 50,000 quotes/s, seed 5031.

Fills sent and ACK were both 100,000, matching `20000 × 5`. Fills ingress was 4,317/s, below the script's 95% rate check. The report failed `fills rate or receipt gate` even though every transmitted fill was acknowledged. Evidence: `docs/desk-performance/evidence/underdriven.json`.

### Reduced 100-user screen for original freshness

100 users, 5 s, 200 protected/s, 500 quotes/s, seed 5031. This is not the official P500 command. It completed reconciliation so the original T1 metrics could be read.

| Quantity | Value |
| --- | --- |
| Status | reconciled |
| Protected expected / observed | 2,500 / 2,500 |
| Display (changed-only) samples | 4,348 |
| Display p50 / p99 | 159.935 ms / 903.379 ms |
| Critical samples | 400 |
| Critical p99 | 20.9 ms |
| Slow cohort | 1% of 100 users, 20 ms sleep per frame in T1 |
| Result | failed (`display freshness`, p99 > 500 ms) |

T1 paints only when a visible row changed. A frozen screen can add no new display samples. P02 still needs an all-sample freshness oracle.

A 50-user low-rate screen also reconciled and failed display freshness at p99 1,202.042 ms.

## Session counts (P00-AC3)

T1 opened 500 authenticated sockets in the official command. T6 clamps the trading-floor mesh to 25–40 users with ten per mesh. Browser measurements were not collected. Evidence: `docs/desk-performance/evidence/session-counts.json`.

## Characterization (P00-T4)

See [inventory](p00-inventory.md). At cut offset 3 on `events`, the ranked window of limit 2 held B then A. The exact feed accepted at that cut and delivered CHANGE UPDATE C after the next publish.

## Hardware limits

The owner i9-13900KF WSL2 profile was not available. Full paired 30 s × 5 `roadmap_bench.py` rounds on that host are **BLOCKED** here. Reproduce with the commands in `docs/dx-local-screen.md` on that hardware.

This 4-CPU guest did run the official 500-socket desk command. The run failed. That failure stays in the ledger.
