# Q03-11 release qualification

P500-1 remains open. Use a quiet, dedicated Linux host with the pinned Rust
toolchain, Python 3.12, websockets 16.0, taskset, sufficient RAM for the broker
and ten drivers, and an open-file limit above the 500 reader connections.
Start with two clean checkouts, a control and the candidate. Use the same
CPU allocation throughout. From the candidate checkout run

```bash
bash scripts/desk-release.sh ../control ../desk-results
```

The output directory must be new. It contains both release builds, host and
revision records, executable digests, commands, stderr and per-point JSON.
The first two points are A/A. Five paired rounds then alternate order. Any
failed point fails the series. Inspect A/A variation before comparing builds.
The script makes no relative performance claim.

Each point waits for 500 authenticated initial images on distinct sockets.
The existing driver checks entitlements, per-book sequence, ACK offsets,
revision transitions and final ranked windows. The release audit adds

* Separate 600,000 fill and 1,500,000 quote receipt counts and unrounded
  95% ingress gates for the 20,000/s and 50,000/s schedules.
* A 30 s drain deadline measured from the scheduled end for both publishers
  and all ten reader shards. Include time spent finishing late sends.
* A digest per user over desk, sequence, symbol and order state against an
  independent round-robin ledger. Expected delivery is 15,000 fills per user.
* Every 250 ms, the last completed model paint compared with the latest
  publisher version due on each visible symbol. Keep the worst visible
  version lag at each tick and gate each user's p99 at 500 ms. Null means
  explicitly unavailable and ranks worse than every finite sample. Keep the
  original changed-row display check and 3,072 MiB RSS limit independently.

This measures a headless model. Browser evidence belongs to Q03-12. Run
`python3 -B scripts/test_desk_release.py` for deterministic scorer controls.
The optional driver flag `--smoke` selects a short 50-user diagnostic and
cannot emit a release pass. A reduced debug run on shared Linux reconciled
50 readers, 800 fills and 2,000 quotes but failed both freshness gates.
