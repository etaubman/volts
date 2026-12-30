# Measuring subscriber scaling

A publisher sends one update to every connected subscriber. Measure the cost of increasing the subscriber count while keeping **total ingress at 200,000 writes/s**. A ten-subscriber run therefore requires two million deliveries/s. Use one frozen load generator, four publisher connections, identical worker placement and the same message mix for the entire curve. Run on a quiet host. Record hardware, guest CPU count and memory profile.

[WSL2 results, limitations and proposed budgets](wsl2-performance.md) · [Trial data](sustained-scaling.csv)

## Reproduce a comparison

Build the candidate broker and stress client in release mode. Retain the previous release broker at a separate path. Use Python 3.11 or later. Choose an unused output directory on the Linux filesystem.

```bash
cargo build --release --locked -p volts-broker --bin volts-broker --bin volts_stress_bench
python3 scripts/roadmap_bench.py \
  --base "$BASELINE_BROKER" --candidate target/release/volts-broker \
  --client target/release/volts_stress_bench --out scaling-pair \
  --seconds 30 --rounds 3 --batch-rx --broker-workers 5 --client-workers 5 \
  --poll-publish-us 22 --read-loops 0 --owner-spin-us 32 --specialized-wal \
  --wal-segment-mib 64 --cases p1 p2 p4 p5 p8 p10
python3 scripts/roadmap_scale.py scaling-pair --side base
python3 scripts/roadmap_scale.py scaling-pair --side candidate
```

The paired launcher alternates broker order. The commands for each run, hashes, raw reports and logs stay in the output directory. For extra capacity tests append `p16 p20 p32`. These points are reported separately from the 1–10 range. To invoke the Rust benchmark directly, both the scenario and the subscriber count must match, for example `--scenarios ramp.volatile.4sub --subs 4 --modes volatile --steps 10000,200000 --step-secs 30`. The supplemental cases require exact scenario IDs. They leave the default suite and group selections unchanged.

## Interpret the result

Use the larger of pooled and worst-reader delivery p99 in microseconds, measured from the original scheduled arrival. Compute the median across repetitions for each count. Keep the following questions separate.

1. **Does latency grow more slowly than subscriber count?** Report the fitted slope of log p99 against log subscriber count, all measured doubling ratios and the 10-to-1 ratio. Require a slope below one and a ratio below two at each measured doubling (1→2, 2→4, 4→8 and 5→10). Check individual rounds as well as medians.
2. **Does the marginal cost fall?** Compare `(L5 − L1) / 4` with `(L10 − L5) / 5`, where L is the median p99. A fixed startup cost plus a linear increase passes the ratio test. Require the second slope to be smaller as a further check. Small differences are sensitive to run order and machine load.
3. **Are absolute latencies acceptable?** Keep the exact 400 µs budget at every count and the 150 µs single-reader budget in every round. Check both the pooled distribution and each reader. Preserve the original 150 µs ten-reader result independently. Never count a missing, under-driven or lossy run as a success.

The analyzer exits successfully for review only when all three checks hold over at least three 30-second rounds. This is a proposed performance review criterion for the stated interval. It cannot prove asymptotic behavior, certify a release or change the published benchmark targets. Inspect the full set of repetitions, particularly p99.9, send lag and CPU use, before making capacity decisions. Do not compare ratios across differing configurations or reward a slower one-reader baseline.
