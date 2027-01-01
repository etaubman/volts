# Desk display and recovery measurements

This is a headless loopback investigation for #548 and #549. It measures the Python model. Browser rendering and 500-user capacity remain unqualified. No broker switch or protocol change is required.

## Reproduce

Use Linux, Python 3.11 or later with websockets 16.0, Node 22 or later, Rust from the pinned toolchain and a fresh output directory. The desktop run needs logical CPUs 0–15 available. Run from the repository root.

```sh
cargo build --release --locked -p volts-broker --bin volts-broker && python3 -B scripts/desk_campaign.py --binary target/release/volts-broker --out /tmp/desk-run && python3 -B scripts/desk_report.py /tmp/desk-run
```

For a small CI check, add `--ci` to the campaign command and omit the report. It opens 50 real sessions without pinning. CI checks for usable measurements, independent of performance on the runner. Run the negative controls separately.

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
* Sequence `s` for reader `u` has APPLIED receipt index `(s - 1) * 40 + u % 40`. Commit lies between publisher timestamp and APPLIED receipt. Delivery from commit to row receipt is bounded below by the positive part of receipt minus ACK time, and above by receipt minus publisher timestamp. Exact commit time is unavailable on these frames. The two bounds are reported separately from receipt-to-apply, scheduled wait and lateness. Never sum percentiles.
* The original loop checks a 250 ms deadline every 100 ms. The wait ends at the previous paint plus 250 ms, clamped between application and actual paint. A final drain paint may occur early. Wait includes any time spent outside the visible window. Lateness covers the remaining delay. Interval and late-paint counts exclude drain. Missed counts whole additional periods lost in a gap.
* Independently, every 250 ms from launch through the measured end, the oracle looks up the last displayed cut. It finds the first later cyclic publisher write in that visible range and measures time since its APPLIED receipt, or zero if none is known. This underestimates true age by up to the publish-to-ACK delay. Skipped paints and disconnected users still contribute ticks. The pooled gate includes all readers. The steady gate checks the maximum over the full interval for each reader outside both fault cohorts.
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

The [generated run table](measurement-runs.md) retains every A/A, A/B, B/A, instrumentation and scenario result. The 100-reader workload used 200 fills/s and 500 quotes/s. No change in display p99 attributable to wake breached the threshold, and neither duration showed a wake regression against its paired control. The original display tail grew while the paint interval distribution stayed close across durations. In every measured 30 s run, more than 1% of legacy samples were repeats. The old clock included time since those already-displayed quotes were published. Removing repeats and counting newly visible changes brought both arms below the frozen display limit. Slow-reader tails remain in the pooled and worst-reader data. This does not establish that delivery meets the limit at full load.

Raw files are retained on the desktop under the Linux results directory `~/volts-bench/results/desk-measure-684a815`. The release binary was built from main `d0629af`. The harness revision in the table changed only measurement scripts. The manifest recorded an untracked Python bytecode directory. After capture the reporter added independent cut checks and exact RSS formatting. The generated table uses the rescored results. The earlier run format stored rounded ingress rates. New measured runs include elapsed nanoseconds for exact rate scoring.

The 17 prior desktop files in `~/volts-bench/results/20270101T081922Z-desk-i9/runs` were rescored separately. The ten historical 30 s display results still fail the original gate. No per-row timestamps survived to correct them retrospectively. The original uninstrumented 5 s controls in this campaign also failed. Treat the original and corrected series separately.
