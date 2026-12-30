# WSL2 benchmark results and subscriber scaling

[Roadmap](../../ROADMAP.md) · [Reproduction protocol](subscriber-scaling.md) · [All sustained trials](sustained-scaling.csv)

The i9-13900KF desktop cleared **7 of 7 Next and 4 of 5 Stretch** performance targets. We count the single 200,000 writes/s latency row once, requiring both one and ten subscribers. The roadmap leaves the subscriber count unspecified. Ten readers reached 256 µs in the full run, 106 µs above the 150 µs Stretch objective. The scaling proposal below is separate and leaves the published targets unchanged.

## Eight-case benchmark

Rates are published writes/s except for replay, which counts delivered messages/s. The volatile cases measure APPLIED receipts and the journaled cases measure WRITTEN receipts with background sync. These results do not establish strict DURABLE or quorum performance. The baseline column is the preceding key-storage build on this PC. The two runs were separate, so changes can include host variation.

| Case | Prior run | Measured | Measured step | Next | Stretch |
|---|---:|---:|---:|---:|---:|
| Delivery p99 · 1 reader · µs | 128 | 124 | 30.000 s | Pass 400 | Pass 150 |
| Delivery p99 · 10 readers · µs | 260 | 256 | 30.000 s | Pass 400 | Miss 150 |
| Raw | 993,546 | 1,019,361 | 19.620 s | Pass 750,000 | Pass 1,000,000 |
| Volatile · 1 | 965,448 | 1,004,045 | 19.919 s | Pass 400,000 | Pass 600,000 |
| Volatile · 10 | 656,848 | 668,022 | 29.939 s | Pass 250,000 | — |
| Journaled · 1 | 583,715 | 541,729 | 36.919 s | Pass 300,000 | Pass 500,000 |
| Journaled · 10 | 365,004 | 409,338 | 48.859 s | Pass 225,000 | — |
| Memory replay · messages/s | 5,528,275 | 6,008,043 | 5 × 5,000 | Pass 2,500,000 | Pass 5,000,000 |

Replay uses all five passes through the end marker. Including order, envelope and content validation the rate was 1,609,616/s. This short fixture has varied across full runs. Use repeated trials for capacity planning.

The harness reconciled 112 million acknowledgements and 506 million measured live deliveries across seven streaming cases. No gaps, duplicates, drops or unresolved publishes were observed. At 200,000 writes/s the publisher recorded zero credit wait for both reader counts. The raw result has less than 2% headroom. One-reader journaled throughput fell 7.2% between full runs. Repeat those two cases in alternating order before attributing the difference to any change. A bounded read-ahead experiment lowered median ten-reader p99 in short trials but cost 3.1% in saturated volatile throughput and was excluded.

## Sustained subscriber experiment

**Ten times as many subscribers raised median delivery p99 from 124 to 256 µs, a 2.06× change.** At ten subscribers the broker delivered two million updates per scheduled second. All 108 million measured writes received an APPLIED receipt and all 540 million expected deliveries were observed. 18/18 trials met the exact 400 µs budget. One subscriber met 150 µs in 3/3 runs and ten subscribers in 0/3.

Each point used a fresh WSL2 broker with `desktop-8g`, four publishers, a 16,384 paced window, five workers per process, a shared reader pool, the dedicated topic owner with 32 µs spin and a 22 µs local publisher timer. No processor clock settings changed. A 30-second warmup at 10,000/s preceded 30 seconds at 200,000/s. The orders were 1, 2, 4, 5, 8, 10 then the reverse then 8, 2, 5, 1, 10, 4. The 300,000 warmup writes per case are included in broker counter checks and excluded from the measured totals.

## Proposed budget for one to ten subscribers

Keep a fixed single-reader reference of 150 µs. Interpolate to 400 µs at ten using `floor(150 × n^α)` µs where `α = log10(400 / 150) ≈ 0.425969`. The budgets for n from 1 through 10 are **150, 201, 239, 270, 297, 321, 343, 363, 382, 400 µs**. The inputs are the existing two latency thresholds. This additional proposal was made as the sustained experiment was running. Treat it as exploratory. Set it before the next independent run. Slowing down the single-reader path cannot raise any limit.

| Subscribers | Ascending | Descending | Mixed | Median p99 | Proposed limit | Within proposed limit | Median worst p99.9 | Median broker CPU |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 125 | 122 | 124 | 124 | 150 | 3/3 | 236 | 370% |
| 2 | 170 | 164 | 166 | 166 | 201 | 3/3 | 344 | 389% |
| 4 | 204 | 196 | 202 | 202 | 270 | 3/3 | 336 | 407% |
| 5 | 208 | 210 | 212 | 210 | 297 | 3/3 | 364 | 412% |
| 8 | 244 | 240 | 246 | 244 | 363 | 3/3 | 392 | 425% |
| 10 | 256 | 256 | 256 | 256 | 400 | 3/3 | 392 | 436% |

Latency columns are in µs. CPU uses 100% per logical processor. The proposed budget recorded **18 passes, 0 misses and 0 uncertain**. Each trial uses the larger of pooled and worst-reader p99, measured from scheduled arrival. Exact late counts decide the 150 and 400 µs limits. At intermediate limits a histogram bucket must fit entirely under the limit to count as a pass. Overlapping buckets are inconclusive. Intermediate counts 3, 6, 7 and 9 are unmeasured. Do not infer performance beyond ten from this budget.

## Does the incremental cost fall?

| Run order | 10 / 1 | Fitted exponent | 1 → 2 | 2 → 4 | 4 → 8 | 5 → 10 | Added µs each, 1–5 | Added µs each, 5–10 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Ascending | 2.048× | 0.301 | 1.360× | 1.200× | 1.196× | 1.231× | 20.75 | 9.60 |
| Descending | 2.098× | 0.313 | 1.344× | 1.195× | 1.224× | 1.219× | 22.00 | 9.20 |
| Mixed | 2.065× | 0.311 | 1.339× | 1.217× | 1.218× | 1.208× | 22.00 | 8.80 |
| Median | 2.065× | 0.308 | 1.339× | 1.217× | 1.208× | 1.219× | 21.50 | 9.20 |

The exponent is the ordinary least squares slope of log p99 against log subscriber count across all six measurements. The median row first takes the median p99 at each count. The largest individual doubling was 1.360×. Allowing for histogram rounding makes the upper bound 1.376×. These tests check for slower than proportional growth on this interval. Even a fixed cost plus a linear per-reader charge can pass them.

Average latency added per subscriber fell from 21.50 µs over 1–5 to 9.20 µs over 5–10. The second slope was smaller in 3/3 orders. Using the lower edge at five and the upper edges at one and ten, the conservative lower bound for the difference between these slopes is 11.25 µs per subscriber. This bound covers histogram resolution only. Three repetitions do not give a reliable estimate of host-to-host variation or establish asymptotic complexity.

## All sustained observations

| Trial | Writes/s | Send lag p99 | Pooled p99 | Worst p99 | Worst p99.9 | Worst over 150 | Worst over 400 | Proposed budget |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| p1-0 | 199,999.2 | 31 | 125 | 125 | 246 | 24,367 | 2,442 | pass |
| p2-1 | 199,999.4 | 31 | 170 | 170 | 420 | 140,015 | 6,566 | pass |
| p4-2 | 199,999.2 | 30 | 200 | 204 | 344 | 415,591 | 4,189 | pass |
| p5-3 | 199,999.1 | 32 | 204 | 208 | 372 | 482,010 | 5,421 | pass |
| p8-4 | 199,999.3 | 29 | 236 | 244 | 392 | 953,717 | 5,732 | pass |
| p10-5 | 199,999.3 | 31 | 248 | 256 | 384 | 1,220,743 | 5,460 | pass |
| p10-6 | 199,999.2 | 30 | 250 | 256 | 392 | 1,220,943 | 5,817 | pass |
| p8-7 | 199,999.2 | 30 | 234 | 240 | 328 | 942,151 | 3,233 | pass |
| p5-8 | 199,999.5 | 31 | 206 | 210 | 364 | 496,670 | 5,073 | pass |
| p4-9 | 199,999.2 | 31 | 194 | 196 | 320 | 359,220 | 3,835 | pass |
| p2-10 | 199,999.5 | 31 | 164 | 164 | 320 | 120,976 | 4,144 | pass |
| p1-11 | 199,999.5 | 30 | 122 | 122 | 236 | 21,633 | 2,112 | pass |
| p8-12 | 199,998.8 | 31 | 240 | 246 | 424 | 988,157 | 6,915 | pass |
| p2-13 | 199,999.4 | 31 | 166 | 166 | 344 | 128,609 | 4,447 | pass |
| p5-14 | 199,999.4 | 31 | 208 | 212 | 340 | 535,788 | 4,315 | pass |
| p1-15 | 199,999.6 | 31 | 124 | 124 | 226 | 23,680 | 1,622 | pass |
| p10-16 | 199,999.2 | 30 | 250 | 256 | 396 | 1,234,378 | 5,894 | pass |
| p4-17 | 199,999.5 | 30 | 198 | 202 | 336 | 389,055 | 4,233 | pass |

All percentiles are in µs. The last two numeric columns are exact counts on the reader with the most exceedances for each threshold. At six million writes per trial, a reader can have up to 60,000 exceedances for p99 to meet the threshold. The pooled limit is 60,000 times the number of subscribers. There were no missing deliveries, receipt errors, duplicates, gaps, drops, drain debt or recorded publisher-window blocking. Delivery p99.9 is reported separately and can exceed the p99 limit.

## Reproduction

The test ran on the Linux filesystem under WSL2, with an Intel Core i9-13900KF host, 32 GiB of host RAM, NVMe storage and Rust 1.88.0. Use these flags only on a matching local host. For a new comparison, supply the baseline broker built with the same flags and unused output paths.

```bash
export RUSTFLAGS="-Ctarget-cpu=native"
export CARGO_PROFILE_RELEASE_LTO=thin CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1
cargo +1.88.0 build --release --locked -p volts-broker --bin volts-broker --bin volts_stress_bench
python3 -B scripts/roadmap_bench.py \
  --base "$BASELINE_BROKER" --candidate target/release/volts-broker \
  --client target/release/volts_stress_bench --out eight-case-pair \
  --seconds 30 --rounds 1 --batch-rx --broker-workers 5 --client-workers 5 \
  --poll-publish-us 22 --read-loops 0 --owner-spin-us 32 --specialized-wal \
  --wal-segment-mib 64 --fixed-per-publisher 5000000 \
  --cases v10 j10 p1 p10 replay r0 v1 j1
python3 -B -m unittest discover -s scripts -p 'test_roadmap*.py' -v
```

The command runs a new pair. Historical full and sustained measurements ran the candidate alone. Follow the [paired scaling instructions](subscriber-scaling.md) to compare fresh builds. For the recorded order, use the three case sequences above in separate output directories. The [CSV](sustained-scaling.csv) includes every delivered count, p99, maximum reader p99.9, send lag, broker CPU percentage and exact late counts. The `bucket_upper_exclusive_us` column is the upper edge of the reported p99 histogram bucket. The proposed intermediate limits apply to that edge. At one and ten subscribers use the exact counts.

### Executable identities

The timed release predates the subsequent Java client and consensus changes. The expanded stress client added explicit scenario IDs for the scaling experiment. The benchmark results describe these binaries on one machine. Shipping a new build requires independent confirmation. Multi-host failover, rolling upgrades, all-platform packaging and full async client parity remain outside this evidence.

| Executable | SHA-256 |
|---|---|
| Broker for both experiments | `9f0caaaf49a29200ee5f4d8982cc7a293ee7b4450ed33e0b3d715d00864103cf` |
| Eight-case client | `f2b8ce81a422a8f777d9e5306e187a5a0af54d711cc9d2bafe52bbbf99c62cf0` |
| Scaling client | `afeb8086e4d7d1560b3dd5f2a67e6609e2901adfcf69b642663172b72147c2a5` |
