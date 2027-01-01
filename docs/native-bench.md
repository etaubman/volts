# Checking native codec costs

These tools exercise the fixed [quote layout](native-layouts.md). They keep the legacy stress runner intact. They produce local measurements, with no automatic decision about capacity or release readiness.

## Validate the instruments

Run from the repository root. The Rust suite includes a one-million-read allocation check for each bound codec, a positive ownership allocation control and 512 deterministic quotes checked against independent numeric decoding, Prost and the manifest validator.

```sh
cargo build --locked -p volts-codec --bin volts-layout
cargo test --locked -p volts-codec -- --nocapture
python3 -B scripts/test_native_xml.py
python3 -B scripts/test_native_bench.py
python3 -B scripts/test_native_observer.py
python3 -B scripts/test_native_costs.py
```

The Python tests put a duplicate in place of a missing delivery, alter a non-key field, relabel a WRITTEN result as DURABLE, force a late generator, hide a JSON conversion, remove a reader, change a replay cut and omit receipts. A correct validator rejects each corrupt run.

## Compare live readers with an independent model

Use Python 3.11 or later with `websockets==16.0` and the layout tool built above. The script starts two private loopback brokers and writes the synthetic manifest, indexes and temporary credentials in a new temporary directory.

```sh
cargo build --locked -p volts-broker --features native-codecs --bin volts-broker
python3 -B scripts/native_readers.py --bin-dir target/debug
python3 -B scripts/native_display.py --bin-dir target/debug
```

[The reader check](../scripts/native_readers.py) adds a signed 64-bit field to the test quote and packs SBE messages independently. It compares snapshots, live membership and replay against Python integer and decimal comparisons. Each broker exercises 108 predicates across six types and rejects eight invalid predicates. EXPLAIN confirms equality index selection on the indexed broker. A separate delivery checks 20 restricted readers requesting the same fields alongside ten distinct permitted projections, including the conversion count, cache hits and held bytes. These are correctness checks for P04-A02, P08-A02 and P09-A03.

[The display check](../scripts/native_display.py) interleaves replaceable quote bursts with three terminal statuses, a critical marker, a filter exit and a delete. It also reuses a subscription ID across ranked plans, disconnects and revocation. It checks exact epoch and sequence boundaries and verifies that the broker releases queued records and rank storage. This covers the P10-A02 and P10-A03 broker paths. Browser render timing requires the separate U1 workload.

## Isolate codec work

```sh
cargo run --release --locked -p volts-codec --example codec_bench > target/codec-costs.csv
python3 -B scripts/check_native_costs.py target/codec-costs.csv
```

The benchmark verifies logical equality with both frozen bodies before timing. The first JSON pair measures control noise. Five alternating JSON/native pairs follow per candidate. By default each validation arm checks 100,000 complete records with key extraction. Additional rows isolate ordinal versus named reads, owned copies, JSON conversion in each direction, invalid input sizes, compilation and fresh binding versus cached authorization at 1, 100 and 10000 descriptors. Both registry paths recheck the same live credential. The broker's operator limit remains 128 manifests.

Use `--million` on both commands to match the supplied `micro-schema` sample size. Each validation arm, including each control, runs 1,000,000 operations after warmup. Other phases retain their original counts. The audit rejects mixed counts anywhere in the run, including between SBE and Protobuf. Keep one file per process. The five pairs in a single file share that process, so collect five independent warmed process runs for the package protocol.

```sh
cargo build --release --locked -p volts-codec --example codec_bench
target/release/examples/codec_bench --million > target/codec-million.csv
python3 -B scripts/check_native_costs.py --million target/codec-million.csv
```

CSV entries are totals. Divide by `operations` to report per-operation costs. `thread_cpu_ns` uses the Linux thread CPU clock. Missing clock evidence stays empty. The cost check reports every A/A difference and paired CPU result against the 15% reference. Missing, adverse and allocating validation rounds produce nonzero status. The counting allocator records allocations on the benchmark thread. It adds overhead. Confirm results with instrumentation disabled before any production performance claim. Keep all rows, including adverse A/A differences.

## Run volatile and replay pairs

Use Linux for the process and CPU counters. The runner requires an unused output path and starts a fresh loopback broker for every arm. It reads the checked-in memory manifest and sidecar. No existing data root or production endpoint is needed.

```sh
cargo build --locked --release -p volts-broker --features native-codecs --bin volts-broker --example native_bench
python3 -B scripts/native_bench.py target/native-trial --rows 200 --rate 100 --readers 2
```

For a functional smoke test, build without `--release` and pass `--binaries target/debug`. The default workload has one publisher with one request in flight. The publication schedule uses the original start timestamp, even when acknowledgments or scheduling run late. Each logical quote carries a unique time and size, an exact price, a symbol chosen from 64 keys and a declared status. The numeric quantity crosses 2^53. Live readers subscribe before the first write. Replay readers request bookmark zero after the final acknowledgment.

Each candidate, SBE and Protobuf, runs twice in each delivery mode without sampling, plus one sampled round. Each set starts with JSON against itself. The following pairs are JSON/native, native/JSON with client timing samples, then JSON/native for confirmation. The same binary, topic layout and APPLIED receipt floor are used throughout. All three session encodings use the same canonical SBE owner. This measures conversion on JSON and Protobuf paths, including Protobuf to SBE on ingress and SBE to Protobuf on delivery. Run separate enabled-idle and legacy comparisons before assessing JSON regressions.

* `manifest.json` records the full planned denominator before the first pair, revision, checkout status, binary and source hashes, host, affinity and literal invocation. Each numbered directory has the exact broker and client arguments, logs, raw observations, process and topic counters, and an audit verdict. A failed client may leave an empty or incomplete raw file. Keep the entire directory.
* `metrics.csv` reports exact counts, nearest-rank percentiles and strict threshold exceedance counts per reader and receipt stream. Receipt and live latency start at the original scheduled send. Replay latency measures progress from the start of replay subscription. The raw traces retain individual timestamps and every business field. Client generation and serialization CPU are components of overall client CPU. JSON preparation includes the publication envelope. Native preparation encodes the body and the SDK adds the envelope during sending. Broker CPU is measured separately in process ticks.
* `wireBytes` includes application controls and the WebSocket envelope, assuming a single frame per message. It excludes HTTP upgrade, transport pings, close frames and network headers. Connection setup is part of the trial. Compare equal event counts.
* `comparisons.json` retains each invalid trial index and reports A/A CPU differences plus sampled CPU minus each adjacent unsampled observation when the full set is valid. The sampled fields cover client scheduling and acknowledgment stages. Use the separate broker stage comparison below to measure server instrumentation.

The independent Python reducer checks the selected protocol, bound generation and fingerprint, exact ordered producer receipts, delivery offsets, versions and sequence numbers, complete data, final state, replay cuts, CPU evidence, bytes, conversions, dropped readers and counters. It rejects sends over 5% of the scheduled trial duration late, with a minimum tolerance of 10 ms. This is a generator diagnostic. It is not a latency budget. A failed round returns a nonzero exit after all scheduled trials have been attempted. No failed trial is replaced with a faster one.

## Measure idle native bindings alongside JSON

The [J2 runner](../scripts/native_idle.py) launches the same opt-in broker and stress driver on both sides of a pair. The ordinary JSON workload uses `bench.ramp` or `bench.replay`. A separate, read-only principal binds the volatile `quotes` layout without subscribing or sending a business payload. Both arms enable the registry, Protobuf and the same authentication rules. The driver generates temporary credentials for each child. The launch folder contains only their hashes.

Use a fresh directory per invocation. This example does one A/A control followed by five alternating pairs. Repeat for Protobuf using a separate output directory and `--codec protobuf`.

```sh
cargo build --locked --release -p volts-broker --features native-codecs --bin volts-broker --bin volts_stress_bench
cargo build --locked --release -p volts-codec --bin volts-layout
python3 -B scripts/native_idle.py target/j2-sbe --codec sbe --idle 10 --rounds 5 --seed 42 \
  --seconds 30 --cases r0 v1 v10 p1 p10 replay
python3 -B scripts/native_idle.py target/j2-sbe --audit
```

In A the broker must record zero binds. In B each authenticated connection must negotiate the requested subprotocol, receive the expected descriptor and handle before the JSON workload, then answer a session-specific ping after the final counters are captured. The runner checks both snapshots for invalidations, rejections and unexpected native traffic. It matches the broker process ID to the stress metrics and rechecks the legacy ledger with `roadmap_bench.score`. Memory replay uses a volatile root with the requested retained suffix. The separate R2 data-directory restriction leaves j1, j10, d1 and d10 unsupported for J2. A volatile result cannot fill those rows.

An exit of zero means the observation and accounting checks succeeded. Inspect `allNext` separately for absolute targets. For a functional check use `--rounds 1 --seconds 1 --cases r0`. Short runs and samples taken during compilation cannot qualify a matrix row. The launch order, raw logs, failures, metrics, binding details and summary remain in the output directory. For each J2 release arm include the saved `idle.json` as `idleProof`, the independently recorded stress metrics `brokerPid`, and `idleCodec`, `idleBindings` and `idleFingerprint`. The release checker repeats the negotiation and counter checks. A bind count on its own is insufficient. The checker does not grant release approval.

## Measure broker tracing overhead

[The P14-A03 observer check](../scripts/native_observer.py) starts six private Linux loopback brokers in sequence. For each of SBE and Protobuf it runs a baseline, enables matched stage tracing for one run, then runs an unsampled confirmation. The quote topic uses a volatile SBE owner with APPLIED receipts and two live subscribers. Protobuf trials include conversion. All runs keep the mandatory correctness ledger and latency timestamps. Optional client samples stay disabled to isolate the effect of broker instrumentation.

```sh
cargo build --locked -p volts-codec --bin volts-layout
cargo build --locked -p volts-broker --features native-codecs --bin volts-broker --example native_bench
python3 -B scripts/native_observer.py target/native-observer --binaries target/debug \
  --rows 6 --rate 1 --readers 2 --sample-every 2
python3 -B scripts/native_observer.py target/native-observer --audit
```

Choose a fresh output directory. The example schedules six writes per arm at one per second. The full schedule calls for 36 acknowledgments, 72 reader deliveries and six completed broker traces. The manifest records the schedule, hashes, host, source revision and working-tree status. Each numbered trial records launch arguments, the broker's sampling setting, logs, counters, observations and verdict. The checker verifies that the executables and schema inputs are unchanged before each arm.

The runner removes inherited `VOLTS_*` settings and sets `VOLTS_STAGE_TRACE_SAMPLE_EVERY` to 0, the selected interval, then 0. A fresh broker samples publication 1 and every Nth publication thereafter. With N = 2 the sampled IDs are 1, 3 and 5. The stats endpoint drains stage histograms on every read. Only the runner should query its private broker. It saves the initial empty snapshot and one final snapshot in `counters.json`.

The expected trace spans six stages. Publisher ingress starts after envelope checks and authorization, immediately before body validation or conversion. The other stages cover the commit queue, topic lock acquisition, commit through the WAL completion hook, fan-out enqueue and WebSocket flush. The volatile run performs no durable sync. One trace completes on the first successful matched live flush. The first enqueue and first flush can involve different subscribers. Client acknowledgment, reader decode and replay are measured separately. The audit rejects missing stages, wrong sample counts, inconsistent maxima, lost associations and any traces leaking into an unsampled arm.

* `summary.json` reports process CPU in nanoseconds for the broker and client CPU from the single-threaded driver. The broker clock spans the client invocation, including connection setup and teardown. For each codec, signed differences subtract the initial and confirmation runs separately from the sampled run. Keep negative differences visible. The report also compares the larger of the worst individual and pooled reader p99.
* `thresholds.csv` contains one row per trial and receipt, individual reader or pooled stream. It records nearest-rank p50, p90, p95, p99, p99.9 (`p999Ns`), maximum and exact counts strictly over 150 µs, 400 µs, 1 ms, 5 ms, 10 ms, 50 ms and 100 ms. Times begin at the original scheduled arrival. The raw rows allow an independent recount.
* `--audit` reconstructs results from the saved plan, timestamps, topic and stage counters. A missing confirmation, an under-driven publisher or any invalid observation withholds that codec's cost comparison. Changed summaries or exported counts return a nonzero status. Retain original failures with the packet.

The development run with broker SHA-256 `41f208d344aef4b85a1808142f5acb9f8df44d0213435b695109e118fbcbd990` and driver SHA-256 `3af21d4cfb1b43431f0ef55b87f93b34ea79b174baca651d8d1223a5f324cfc9` reconciled all 36 writes, 72 deliveries and 24 threshold rows. Both codecs recorded zero, three and zero traces across the three arms, with all six stages present. Reconstructing the report from the raw observations reproduced it exactly.

| Codec | Baseline CPU (ms) | Sampled CPU (ms) | Confirmation CPU (ms) | Sampled minus baseline (ms) | Sampled minus confirmation (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| SBE | 720.94 | 396.65 | 434.89 | −324.30 | −38.24 |
| Protobuf | 563.68 | 867.13 | 628.01 | +303.45 | +239.12 |

CPU here covers the entire broker process during each trial on a shared host. Control variability and concurrent builds prevent attribution of those differences to tracing. Six observations per reader cannot establish a stable tail estimate or support a performance claim. Use bounded trial durations and collect the final stats snapshot. The trace hub retains stage observations until a stats read drains them.

### Qualification boundary

Local checks cannot establish the E05 target of at least 15% lower codec CPU, or release readiness under #546. Keep the complete paired data on the target hardware, run the durable and mixed-client matrix, exercise recovery, verify zero broker JSON business conversions on eligible native traffic and complete the separate 24-hour soak and desk checks. The loopback workload alone does not cover TLS, shared browser rendering, consumer recovery under pressure, production rates, durability or a 500-user desk.

## Development evidence

This run used a shared Debian x86-64 guest with a four-CPU quota, active builds, no reserved cores and Rust 1.88.0. It used the in-progress tree based on `c26a91ff30463dff70ff0687d5222fe2315a9117`. The [legacy control report](native-baseline.md) covers the archived checkout. The artifact hashes below identify the actual executables used before subsequent edits.

| Binary | Profile | SHA-256 |
| --- | --- | --- |
| codec_bench | release | `f5c9b8e1fd465e639c54ffddbc88c4ca22851031e99a36ba0769b79d0e825cbd` |
| volts-broker | dev, debug info disabled | `ca9b6b5ebe88df8d4e0a773f023556a70cc6e20640225691a04fe507b25a2574` |
| native_bench | dev, debug info disabled | `0db9de7b7dba5d22de50a03d3b8cab3c0cf2f45c380d60db1408cba385684c3b` |

The original microbenchmark used scheduler accounting, which returned zero CPU ticks on some short runs. The corrected instrument used the Linux thread clock. Each of the ten native validation rounds recorded zero allocations and met the isolated 15% CPU check. JSON against itself differed by 19.0% and 7.3% in the two control pairs. This variation, concurrent compilation and the counting allocator preclude a release performance claim.

A later run of `codec_bench --million` used executable SHA-256 `2a8440d159e7fcae8aad2d44a283f1d84df457a989c0f2072393606f94a555a2` on the same shared development guest. The raw CSV digest is `e8b8c43a89ffee8336581a230ac756554d44c3da99fcde97efb7b31154d7615d`. All ten native validation rounds had zero measured allocations. The JSON control changed by +87.4% and −29.0% between identical arms. Keep this trial out of any performance comparison.

The loopback driver ran 80 requests at an offered rate of 100/s per trial with two readers and a sample interval of ten on the instrumented arms. The independent reducer verified all 2560 receipts and 5120 rows. All 12 native arms reported zero JSON business inputs and conversions. The JSON arms recorded 1600 conversions and 1600 projection cache hits.

| Delivery | Profile | Trials | Receipts | Rows | Trials failing the scheduling gate |
| --- | --- | ---: | ---: | ---: | ---: |
| Live | JSON | 10 | 800 | 1600 | 9 |
| Live | SBE | 3 | 240 | 480 | 2 |
| Live | Protobuf | 3 | 240 | 480 | 3 |
| Replay | JSON | 10 | 800 | 1600 | 8 |
| Replay | SBE | 3 | 240 | 480 | 3 |
| Replay | Protobuf | 3 | 240 | 480 | 2 |

**Timing verdict withheld.** 27 of 32 trials had at least one scheduled send more than 40 ms late. All four groups contained invalid trials. Client observer cost, throughput and tail comparisons remain unqualified. Retain all failures when rerunning on an idle machine.

The original run used copies of the three binaries under the evidence root. The reproduction commands below include the current compile-time feature switch. Use a new output path on a repeat run. The audit command reads the recorded schedule, preserves prior failures and prints raw-derived distributions even for a timing-only failure. The live driver and re-audit both exit nonzero when a trial fails.

```sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
cargo build --locked -p volts-broker --features native-codecs --bin volts-broker
cargo build --locked -p volts-broker --features native-codecs --example native_bench
cargo build --locked --release -p volts-codec --example codec_bench
out=/workspace/native-evidence
"$out/bin/codec_bench" > "$out/costs.csv"
python3 -B scripts/check_native_costs.py "$out/costs.csv" > "$out/cost-audit.json"
python3 -B scripts/native_bench.py "$out/trials" --binaries "$out/bin" --rows 80 --rate 100 --readers 2 --sample-every 10
python3 -B scripts/native_bench.py "$out/trials" --audit > "$out/recheck.json"
```

The development workspace stores the raw evidence outside Git at `/workspace/native-evidence`. The initial scheduler-accounting CSV is retained as `initial-schedstat.csv`. The original Python runner is retained as `driver-original.py` alongside the later re-audit. No failed observations were removed.

## Standalone and desk release checklist

The supplied **VOLTS Performance 05–15** package expands [issue 546](https://github.com/etaubman/volts/issues/546) to [76 experiments](../spec/sbe/v1/s15-experiments.csv). The scoped CSV keeps the S15 IDs, order, endpoints, protocols, oracles and initial `NOT RUN` values from `testing/Experiments.csv`. The workload and reader columns come from the matching P15 rows of `SBE/verification/Experiments.csv`. The eight P14 microbenchmarks stay outside that denominator.

The [checker](../scripts/check_native_release.py) pins the normalized CSV and the five original package hashes in `SHA256SUMS`. The optional source check compares both tables field by field and verifies the performance, desk and release documents. Regular audits use the checked-in CSV offline.

```sh
python3 -B scripts/check_native_release.py --verify-package /path/to/VOLTS_Performance_05-15
python3 -B scripts/test_native_release.py
mkdir -p target/review
python3 -B scripts/check_native_release.py --template > target/review/packet.json
python3 -B scripts/check_native_release.py target/review/packet.json
```

An empty packet exits nonzero with 76 pending rows. The local development runs above supply **zero qualifying S15 reports**. Keep those diagnostics separate from release evidence. Protobuf has its own codec checks and cannot substitute for an SBE arm.

| Cases | Rows | Distinctions to preserve |
| --- | ---: | --- |
| J0, J1, J2 | 30 | Pinned base against compile-time exclusion, exclusion against runtime off, then enabled against real idle bindings |
| N0, N1 | 20 | JSON against SBE on one native generation for mechanism diagnosis, then legacy JSON against equivalent native storage for product claims |
| Scaling | 7 | N1 at 200k/s with 2, 4, 5, 8, 16, 20 and 32 readers. Show supplemental loads beyond ten separately |
| M1, N2 | 7 | SBE publisher with 0, 1, 5, 9 and 10 JSON readers out of ten, then each direction of the bridge against its same-input homogeneous path |
| Stress | 7 | WAL crossing, four selectivities, blocked reader, churn, TLS, hot and cold key sets, checkpoint restart |
| U1 | 4 | 25, 100, 250 and 500 authenticated sockets, JSON browser UI with JSON or SBE producers |
| Soak | 1 | Declared mixed population, 24 hours with hourly peaks and four scheduled incident exercises |

### Assemble and review a packet

Each `path` and `sha256` pair references a nonempty file inside the packet directory. Record the candidate Git revision, pinned base, excluded and enabled broker binaries, driver, configuration, layout and lockfile. Record the base revision, build flags, generator identity, hardware, topology, clocks, host limits, warmup, sampling and per-trial disposable roots in the raw evidence. A runtime switch alone cannot supply the compile-time J0 or J1 comparison.

Each report includes its `id`, `revision`, matching artifact digest map, `raw` file reference, literal `command`, `environment`, `status`, `invalid` reasons, `planned` count and `observed` count. Record blocked or unsupported rows explicitly with reasons. Only `pass` with no invalid observations and complete positive counts can enter review. Keep every original round. See the [synthetic tests](../scripts/test_native_release.py) for field types and rejection cases.

- For paired reports, count the initial A/A noise measurement separately from five or more alternating candidate pairs per variant. Record the starting order and seed. Use at least 30 seconds each for timed arms after warmup. Match duration for saturation trials, where write counts can legitimately differ. For M1, N2 and stress comparisons, match the requested receipt floor, duration and scheduled count. In stress runs, keep reader order fixed and match each reader’s eligible count across the two arms. TLS, key-distribution and 100% filter runs require the full stream for every reader. Record zero matches explicitly in the 0% filter control. Compare memory replay by five 5,000-row passes and their end markers. Replay creates no new publish receipts.
- J controls retain the absolute Next floors and the 0.95 per-pair and 0.98 median throughput ratios. Strict trials require the negotiated DURABLE floor, synced frontier and recovery proof. For paced p1 and p10, drive four publishers at 200k/s after the 10k/s warmup and calibrate at 250k/s or above. Keep per-reader late counts and the worse of pooled and worst-reader p99. Check 400 µs, p99 ratios and p99.9 separately. Report 150 µs stretch independently.
- The E05 codec CPU screen requires five paired million-operation samples, zero borrowed read allocations, no native JSON materialization and at least 15% lower median codec CPU. The proposed N1 fixed-quote product gate also requires at least 20% fewer full WebSocket bytes per validated delivery and either 15% lower combined CPU or 15% higher confirmed sustainable rate. Record the wider shape separately. Preserve the measured crossover for mixed readers. Conversions belong in mixed-path evidence.
- U1 has separate steady and churn controls after 60 seconds of warmup. Each measured interval lasts at least five minutes at 20k protected events/s and 50k market updates/s. Reconcile eligible protected deliveries and exact windows. Check steady model and measured render p99 against 500 ms individually. Keep browser paint evidence for 500 users separate from headless model measurements. Review the 50, 100 and 200 row windows, watchlist overlap, recovery, scrolling, stalls and stale indicators in the raw logs.
- The soak uses 60% of the lower proven stable mixed rate and a five-minute 90% peak each hour. Collect minute counters and hourly histograms. Reconcile reconnects, slow reader, restart and mismatched schema at hours 2, 6, 12 and 18. Investigate normalized live-byte growth over 5%. Any unexplained monotonic growth blocks release.

### Desk evidence format

A total count can conceal both an omitted reader and a duplicated event. For each U1 arm, supply a unique `trialId`, the `timelineSha256` of the common source schedule, and one `userEvidence` record per authenticated `userId`. Use opaque identifiers. Store the source oracle and observed ledgers separately in the raw evidence.

* Each record has `eligible`, `delivered`, `unauthorized`, `expectedProtectedSha256`, `deliveredProtectedSha256`, `expectedWindowSha256` and `observedWindowSha256`. Compare the same independently normalized ordered business event IDs and values on both sides, including versions and protected changes. Compute the window digest over the ordered final rows and their cut. Require byte-identical canonical encodings of the expected and observed data before taking each ledger digest. The checker compares counts and hashes for each user, the total denominator, and the expected user set, timeline, windows and protected history between paired arms.
* Supply `ageUs` as increasing `[age in microseconds, frequency]` bins per user. The counts must sum to `intervals`. Report `missing` explicitly. Include a sample every 250 ms in the steady run, including quiet periods. Provide the steady subset for churn and preserve separate movement, outage and full-run histograms in raw evidence. The checker recomputes pooled nearest-rank p99 from the bins. Missing samples, an inconsistent reported percentile or a result above 500 ms prevent review.
* The independent `browser-render` report references the same 500-user steady B trial by `trialId`, `timelineSha256`, `seconds` and user IDs. Its `userEvidence` includes the same sampling fields for presented frames plus `confirmedPaint` for each user. Give total timing samples as `planned`, `observed` and `timings`. A matching model report cannot replace missing browser evidence. Use [the packet tests](../scripts/test_native_release.py) as format examples only.

The report lists availability, correctness, benefit, matrix, deployment and desk blockers. The conservative standalone checklist covers all 72 non-desk rows plus the non-desk support gates. A missing U1 or browser report keeps desk review blocked independently. The command exits zero only for a fully populated review packet. Checklists validate declared summaries and file identities. Reviewers still need to inspect raw ledgers, confirm matched workloads, adjudicate noise, rerun borderline pairs and verify sign-off against `SBE/verification/01_Performance.md`, `02_Desk_and_soak.md` and `SBE/delivery/Release.md`.

Keep the pilot opt-in. Rehearse withdrawal of new bindings, draining to a known cut, reconciliation of unknown producer outcomes, compatible reader-only recovery, restoration in another directory and refusal by an incompatible writer. Preserve the catalog, layout, checkpoint and WAL suffix. A complete packet never authorizes deployment.
