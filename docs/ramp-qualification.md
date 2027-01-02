# Ramp qualification

Run on a dedicated Linux x64 machine with one runner, Rust 1.88.0, Python 3
and taskset. Reserve the whole machine and keep the same CPU allocation for
both checkouts. Assign the runner the exclusive label `volts-benchmark` and
omit the shared CI label `volts`. The workflow runs on relevant main pushes.
For manual dispatch, select main and enter an ancestor SHA as the control.

From the candidate checkout with clean, separate checkouts and a new output path:

```sh
bash scripts/ramp-pair.sh ../control . ../ramp-results
```

The script builds both release binaries, records revisions, commands, affinity
and host load, and requires at least 95% idle CPU in a two-second sample before
each pair. A busy host gives no qualification. Inspect both A/A controls and
all four alternating A/B pairs in the ramp-pairs artifact. A is the control.
Each directory contains the CLI report, stderr, environment and load snapshots.
Any failed invocation fails the job, including control failures. An exit-code
file records a nonzero status. No round is dropped to improve the result.

The CLI retains the original four publishers, quick ramp, 0.5-second steps,
join churn and max transition. Its fixed-rate operating point requires p99
below 5 ms, at least 95% of offered ingress and healthy drain accounting.
Shared rust-test checks the join verdict, submitted writes, APPLIED receipts,
subscriber delivery and integrity at every executed step. Unsent scheduled
arrivals are driver shortfalls and remain failures in the paired job.
