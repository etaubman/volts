# Desk display and recovery measurements

This is a headless loopback investigation for #548 and #549. It measures the Python model. Browser rendering and 500-user capacity remain unqualified. No broker switch or protocol change is required.

## Reproduce

Use Linux, Python 3.11 or later with websockets 16.0, Node 22 or later, Rust from the pinned toolchain and a fresh output directory. The desktop run needs logical CPUs 0–15 available. Run from the repository root.

```sh
python3 -B scripts/desk_probe.py /tmp/desk-probe && python3 -B scripts/desk_campaign.py --trace-commits --binary /tmp/desk-probe/target/release/volts-broker --out /tmp/desk-run && python3 -B scripts/desk_report.py /tmp/desk-run
```

The optional Linux probe builds a disposable copy of the committed tree. It records CLOCK_MONOTONIC immediately after the engine registers the commit cut. A positional write stores one little-endian u64 per non-seed quote, indexed by the publisher order, in a new file beside each JSON result. This adds work inside the topic lock. Both arms must use the same probe build and recording settings. Use the probe only for the isolated desk workload. Never distribute that binary. Omit `--trace-commits` and supply a regular broker to reproduce the original bounded measurements.

For a small check, add `--ci` to the campaign command and omit the report. It opens 50 real sessions without pinning. CI checks for usable measurements on the normal debug binary, independent of performance on the runner. Run the negative controls separately.

```sh
python3 -B scripts/test_desk_measure.py
node scripts/test-desk-measure.mjs
node scripts/test-paired-bench.mjs
node scripts/paired-bench.mjs --rescore /tmp/desk-run/[0-9]*.json
```

Each output directory contains the wrapper commands, actual binary digest, checkout and host details, driver arguments, exit statuses, raw JSON and Q01 scores. The per-run broker hash in the older driver format identifies the wrapper. Compare the binary hash in the manifest. Retain all files including unsuccessful runs.

## What the clocks mean

Without `--measure` the driver retains its legacy output and verdict. With it, every reader records actual paints, viewport offset, complete cut and row samples on the same monotonic clock as the publisher. The raw change tuple lists the quote sequence, publisher timestamp, first receipt of the row frame, atomic application time and two inclusion flags. The enclosing paint supplies the final timestamp. All times are nanoseconds.

* Legacy display uses the immediately preceding model map. Reopening the query clears this map. A snapshot can therefore count a version already shown before a reconnect. The measured version keeps a separate last-visible sequence per key across reconnects. It also catches versions that changed in overscan and subsequently entered the visible window. A newly visible old quote can still have a large age. No latency is subtracted from the changed-row verdict.
* Sequence `s` for reader `u` has APPLIED receipt and commit index `(s - 1) * 40 + u % 40`. Commit lies between publisher timestamp and APPLIED receipt. Delivery from commit to row receipt is bounded below by the positive part of receipt minus ACK time, and above by receipt minus publisher timestamp. The optional probe also reports the directly measured commit-to-receipt p99. Missing slots or inconsistent times invalidate the measurement. The changed-row gate still includes time from publication. Never sum percentiles.
* The original loop checks a 250 ms deadline every 100 ms. The wait ends at the previous paint plus 250 ms, clamped between application and actual paint. A final drain paint may occur early. Wait includes any time spent outside the visible window. Lateness covers the remaining delay. Interval and late-paint counts exclude drain. Missed counts whole additional periods lost in a gap.
* Independently, every 250 ms from launch through the measured end, the oracle looks up the last displayed cut. It finds the first later cyclic publisher write in that visible range and measures time since its commit, or zero when current. Without the probe it uses APPLIED receipt, which underestimates true age by up to the publish-to-ACK delay. Skipped paints and disconnected users still contribute ticks. The pooled gate includes all readers. The steady gate checks the maximum over the full interval for each reader outside both fault cohorts.
* Repair starts immediately before reconnect and ends when both streams are accepted and the new quote snapshot passes generation, membership and cyclic version checks. Protected events are checked for contiguous delivery through drain. Drain starts at the scheduled workload end. Each reader must match the independently computed final quote versions and fill count, with no outstanding edit. Reconciliation is polled at 50 ms intervals.

The scenario labels below describe the driver profiles used here. All use the seeded viewport and filter bursts and 10% reconnect cohort.

| Profile | Reader behavior | Drain treatment |
|---|---|---|
| D1 | Normal read speed, staggered reconnects | 30 s |
| D2 | One bounded stall for the impaired cohort | 30 s |
| D3 | Original driver with persistent per-frame delay for the impaired cohort | Report recovery separately |
| D4 | Normal read speed, simultaneous reconnects at midpoint | 30 s |

The Q01 reporter returns INVALID with a reason when evidence is missing. The original rounded summaries cannot be used to reconstruct individual events. Historical files can only be rescored on the fields they retained. The evidence table distinguishes legacy files from measured runs. Tail estimates with fewer than 10,000 samples are descriptive. A gate failure at any load remains visible, even when another gate passes.

## Desktop findings

### Commit probe under load

The [direct commit campaign](commit-runs.md) used the probe built from `abf3679` and harness `675849b`. The revisions differ only in measurement scripts and documentation. Raw files are in `~/volts-bench/results/desk-commit-675849b`. Four CI workers were active at launch. The 100-reader workload used 200 fills/s and 500 quotes/s. Both A/A pairs split PASS and FAIL on changed-row display. Both 5 s wake rounds failed where their controls passed. Both 30 s wake rounds passed where their controls failed. The direction changes and control noise make the wake comparison inconclusive. These are diagnostic runs only.

In round 08, display failed at 2180519064 ns with 2550/24030 above the limit. Publish to receipt p99 was 1888353659 ns and commit to receipt p99 was 25400781 ns. Investigate the pre-commit path as well as scheduling in #458, #459 and #460. Delivery delay also contributed in round 03, with descriptive commit to receipt p99 of 257352974 ns. Neither subtracting paint delay nor excluding repeated versions guarantees a pass. Keep the original end-to-end limit.

### Earlier campaign with delivery bounds

The [generated run table](measurement-runs.md) retains every A/A, A/B, B/A, instrumentation and scenario result. The 100-reader workload used 200 fills/s and 500 quotes/s. No change in display p99 attributable to wake breached the threshold, and neither duration showed a wake regression against its paired control. The original display tail grew while the paint interval distribution stayed close across durations. In every measured 30 s run, more than 1% of legacy samples were repeats. The old clock included time since those already-displayed quotes were published. Removing repeats and counting newly visible changes brought both arms below the frozen display limit. Slow-reader tails remain in the pooled and worst-reader data. This does not establish that delivery meets the limit at full load.

Raw files are retained on the desktop under the Linux results directory `~/volts-bench/results/desk-measure-684a815`. The release binary was built from main `d0629af`. The harness revision in the table changed only measurement scripts. The manifest recorded an untracked Python bytecode directory. After capture the reporter added independent cut checks and exact RSS formatting. The generated table uses the rescored results. The earlier run format stored rounded ingress rates. New measured runs include elapsed nanoseconds for exact rate scoring.

The 17 prior desktop files in `~/volts-bench/results/20270101T081922Z-desk-i9/runs` were rescored separately. The ten historical 30 s display results still fail the original gate. No per-row timestamps survived to correct them retrospectively. The original uninstrumented 5 s controls in this campaign also failed. Treat the original and corrected series separately.
