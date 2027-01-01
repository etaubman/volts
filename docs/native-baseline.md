# E05 control record

[Issue 531](https://github.com/etaubman/volts/issues/531) separates the existing JSON controls from the candidate. This is a loopback smoke test on shared development hardware. The owner-hardware baseline, desk workloads, endurance and release gates remain open. No performance comparison can be inferred from these trials.

## Inputs

The control used a clean `git archive` of `c26a91ff30463dff70ff0687d5222fe2315a9117` from `origin/main`. The older Desk Performance review pin `8dd456258e3025d7f10b0fee8da3619221057061` is an ancestor. The implementation tree was under active development during these checks. Its build directory and the archived control's build directory were separate. Both lockfiles resolved the same 396 external package names, versions, sources and checksums at comparison time.

The guest ran Debian 13 x86-64 on overlay storage, with five visible AMD EPYC 9V74 logical CPUs, a four-CPU cgroup quota and 16 GiB memory limit. Compilation continued on this guest during the smoke test. No cores were reserved. The control used Rust 1.88.0, the unoptimized dev profile, debug info disabled, and no extra Rust compiler flags.

| Artifact | SHA-256 |
| --- | --- |
| rustc | `ac3e92e45fe15c789939deedf7614f4f9578cc9609cb9ead39c9b1808a316c5b` |
| Control Cargo.lock | `b79237f7fbfabde365a95bc8e34e468a113ada71e6d1ec0f36a5fc74ada7c7b2` |
| Control broker | `c83bfdf659466f894577172c598219cb4f7e57c0306c3726900cdc02b2d1cf2b` |
| Control durable CLI | `d69c4acc72bc88a6104f64d4bb02a81bf14227e932a64069c0ad525f11c94be5` |
| Stress client | `f2b83a50452cdc3dcca0858e4ff8eb9bf4029a83b6df15bfe7e3128821f83656` |
| Roadmap driver | `bbf7718fc53196b21f6bef638d1381cbe24d339eb29bb444f242967358c4100d` |
| Seeded trace driver | `21b1e842e24eb24de6481ad631b96ea575e6da37126f52a2eae35a88d7cebe1d` |

## Correctness observations

- The archived `volts-protocol` suite passed 20 tests, including two doctests, with one ignored. All nine top-level v1 spec files and the three binary golden fixtures matched the archive byte-for-byte. The WELCOME fixture digest is `a5a85903a3c0a2b8f63208bd29d7b8900200508cfc3cfa3002bb428e65eda54f`.
- An early shared-target `cargo test --locked -p volts-broker --lib` run during implementation had 512 passes, four ignores and one failure in `wal_sync::tests::a_stuck_sync_crosses_the_backstop_and_counts_inline_syncs`. An isolated rerun passed. The [earlier Desk record](desk-performance/p00-baseline.md) describes a similar timing failure. This early run lacks a frozen candidate and cannot establish a regression or a clean control.
- Two identical copies of the archived broker ran the same seeded JSON trace with fresh state. After stripping session-local identifiers the traces agreed, with no omitted sections. They included ACK offsets 1 through 4, a ranked cut at 3 with keys B then A, and an exact changefeed.
- A negative control reduced `acked` from 8,192 to 8,191 in both step representations of a **copy** of the first r0 report, preserving all 8,192 intended requests. The same `roadmap_bench.score` call accepted the original report and rejected the copy with `publisher count`.
- The archived broker and durable CLI each refused a disposable native root and its topic directory with exit 1. Both inventories and all bytes were unchanged, and the native reader recovered the previously confirmed row. See [native storage verification](native-storage.md#verification).

## A/A smoke test

Both arms used the same archived broker and the same stress client. Each case had one pair, alternating the first arm by case. The one-second steps and small fixed counts are sufficient for checking the driver and its refusal paths only.

| Cases | Observation |
| --- | --- |
| r0 | Both arms acknowledged 8,192 of 8,192 unpaced writes. Both missed the target. The same binary varied from 3,929 to 12,784 writes/s. |
| v1, v10 | Both pairs failed the fixed-rate gate. One v1 arm submitted and acknowledged only 9,733 of 10,000 intended writes. |
| j1, j10 | Both pairs failed the fixed-rate gate. Each measured unpaced step acknowledged 8,192 of 8,192 writes. |
| d1, d10 | Both pairs failed the fixed-rate gate. Each arm reported all 10,000 paced and 8,192 unpaced receipts as DURABLE. |
| p1, p10 | All four arms failed calibration. One p1 arm submitted 65,536 of the intended 200,000 high-rate writes. The other three arms never reported a complete high-rate step. |
| replay | Both arms delivered the exact range 45,001–50,000 five times. Both missed the throughput target. |

The runner returned 1 after all ten pairs. Four valid arms fell below target and sixteen were ineligible for comparison. The evidence directory retains all 20 arm reports.

## Reproduction

Use a fresh output directory. The archived dependencies must be available locally for the offline commands. The seeded driver needs Python and the repository's Python client dependencies.

```sh
control="$(mktemp -d)"
mkdir "$control/src"
git archive c26a91ff30463dff70ff0687d5222fe2315a9117 | tar -x -C "$control/src"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
(
  cd "$control/src"
  cargo build --locked --offline -j 2 --target-dir "$control/target" \
    -p volts-broker --bin volts-broker -p volts-storage --bin volts-durable-cli
  cargo build --locked --offline -j 2 --target-dir "$control/target" \
    -p volts-broker --bin volts_stress_bench
  cargo test --locked --offline -j 1 --target-dir "$control/target" -p volts-protocol
)
bin="$control/target/debug"
python3 scripts/desk_p00_baseline.py --out "$control/seeded" --binary "$bin/volts-broker"
python3 "$control/src/scripts/roadmap_bench.py" --base "$bin/volts-broker" \
  --candidate "$bin/volts-broker" --client "$bin/volts_stress_bench" \
  --out "$control/aa" --rounds 1 --seconds 1 --fixed-per-publisher 2048 \
  --cases r0 v1 v10 j1 j10 d1 d10 p1 p10 replay
```

The runner exits nonzero on a failed trial. Keep the output directory intact, including `aa/manifest.json`, `aa/results.jsonl`, every per-arm command, report, metrics file and log. The implementation run's build logs, host inventory, fixture hashes, pre-integration `baseline.log` and `baseline-retry.log`, negative-control copy and trial outputs are outside Git in `/workspace/control`. The baseline script records the active working tree in `seeded/environment.json`. Its binary hash identifies the archived executable actually used.
