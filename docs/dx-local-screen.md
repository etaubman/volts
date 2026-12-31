# Local qualification handoff

The [acceptance table](dx-acceptance.md) records 107 of 112 cases with local evidence. These short WSL2 runs used an intermediate release binary and an in-process UI model on the same machine. Later changes include transaction-aware snapshot headers and the stable-rank live query fast path. Use a fresh release build for qualification.

## Five paired rounds

The base came from pre-change commit `4acbf139eaafd4004b95f0cf09222faa03a8751f`. Both sides used a locked release build, native CPU code generation, thin LTO and one codegen unit. A single frozen benchmark executable drove both sides in alternating order. Each timed step lasted three seconds. The machine was shared with other development and test work. Results support regression screening only.

| Case | Base median | Candidate median | Valid pairs |
|---|---:|---:|---:|
| Raw, messages/s | 1,041,898 | 1,058,064 | 5 |
| Volatile, one reader, messages/s | 1,067,221 | 1,042,015 | 5 |
| Volatile, ten readers, messages/s | 722,147 | 708,055 | 5 |
| Journaled, one reader, messages/s | 712,825 | 727,038 | 5 |
| Journaled, ten readers, messages/s | 541,642 | 496,323 | 5 |
| Paced, one reader, p99 µs | 174 | 184 | 5 |
| Paced, ten readers, p99 µs | 296 | 288 | 5 |
| Replay, rows/s through replay end | 3,396,938 | 4,107,404 | 5 |
| Strict local durability, one reader | Incomplete | Incomplete | 3 |
| Strict local durability, ten readers, messages/s | 266,142 | 253,069 | 5 |

**The paired gate failed.** Raw ingress ranged from 964,486 to 1,072,423/s on the candidate. Four of five samples cleared the million-message stretch mark. The paired median journaled throughput ratio with ten readers was 0.929. Candidate ten-reader p99 reached 464 µs in round five, above the 400 µs gate. The first ten-reader strict trial also fell short. One-reader strict trials failed on the candidate in round three and the base in round five. Both failed pairs remain in the denominator. No separate comparison with negotiated idle sessions was collected. The [paired audit](../scripts/dx_pair_report.py) keeps failed trials and reports incomplete coverage.

| Binary | SHA-256 |
|---|---|
| Parent broker | `ccc7dc90199410eb490919052a4ee37f93f7e49f56187e67de1b96dfdf5c8c3b` |
| Intermediate broker | `00784a3a05db65e8d7379d3870e0a50b415e08cca0ca1804f7c0770fe4a053be` |
| Frozen driver | `679d081e60754daa9c8cc72830785ec9d12a756fa45e7c31f925926c7f0bbf91` |

Use the [WSL2 reference settings](operations/wsl2-performance.md#reproduction) with the paired runner. Use five rounds, fresh directories and identical client and server flags on both sides. Preserve command lines, per-reader samples, delivery totals and receipt audits. Supply the raw and subscriber directories to the audit.

```bash
python3 -B scripts/dx_pair_report.py "$RAW_RUNS" "$SUBSCRIBER_RUNS" --out target/dx-report.json
```

The report exits nonzero on an incomplete or failed gate. Validate the version and binary hashes before comparing a candidate to this screen. The workspace can change after a local build.

## Desk screen

The initial three-second reduced-rate run opened **500 authenticated sockets**, reconnected 50, completed 223 viewport changes and 10 plan changes, and reconciled all 500 views. All 15,000 expected protected deliveries arrived. The headless display model measured p99 freshness of 2,461 ms against the 500 ms limit. The initial driver delayed consumption for reconnecting users. It now reads up to the planned disconnection, runs the readers in separate processes, and counts publisher backpressure.

At the requested 20,000 protected and 50,000 market updates/s, a second screen reached 500 sockets and stopped when the generator hit its 4,096-request backlog. The run ended before reconciliation. The results cover a single WSL2 host with synthetic WebSocket clients. Neither run qualifies the target. Browser paint latency, peak-rate accuracy, sustained memory behavior, slow consumers, recovery and the 24-hour soak remain open.

The [workload driver](../scripts/dx_desk_load.py) starts an owned broker on private loopback ports. It creates temporary credentials, seeds 5,000 symbols, probes cross-desk rejection, verifies protected sequences, and compares every drained window with an independent final-state calculation. It reports JSON even on gate failure. For a future run use a Linux Python 3.11+ environment with the repository's Python SDK dependencies installed.

```bash
python3 -B scripts/dx_desk_load.py --binary "$CANDIDATE_BROKER" --users 500 --drivers 10 --seconds 30 --protected 20000 --market 50000
```

The driver reports a short screen only. Record rendered frames independently on the browser tier, repeat at each user count, and retain per-run resource and recovery data. Keep the packaging case open until clean installs, capability claims, metadata, signatures and the software bill of materials have all been verified on the supported platform matrix.
