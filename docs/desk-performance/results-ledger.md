# Desk Performance results ledger

## Threshold ratification

| Field | Value |
| --- | --- |
| Date | 2026-12-31 23:34 GMT |
| Decision | Approve the thresholds as proposed. |
| Frozen file | [frozen-thresholds.json](frozen-thresholds.json) |
| Freeze check | `cargo test --locked -p volts-broker desk_performance::tests::frozen_thresholds_match_ratified_values` |

All 16 thresholds in the P00–P02 report were ratified unchanged. Do not edit a frozen value after a result.

P00 baseline numbers were recorded before this ratification. They remain ground truth and were not judged against the frozen thresholds.

## Capability advertisement

2026-12-31: advertise a Desk Performance capability only after that mode is implemented and passing its acceptance tests. The initial revision did not advertise `dx_multi_topic_publish_v1`, `dx_view_batch_v1`, or any other new Desk Performance capability, even when the matching switch is on. Commit wake is an internal worker path, not a client capability.

## Track A results

`--multi-topic-publish` is off by default. To use it, [negotiate the capability](p01-opt-in.md#negotiation-matrix) and declare independent topics per publish. Writes to one topic and replies on the session stay ordered. Across topics, commits can become visible in a different order.

- Benefit: >=15% more writes/s OR >=20% less CPU per million writes.
- Guardrail: p99 ACK <=1.05x control, measured at MATCHED offered load (the #299 guardrail was INVALID because arms ran unpaced).

These loopback runs measured the CPU alternative at a fixed rate. The volatile run used Windows and the journal run used Linux under WSL2 on the same physical host. The same release executable served both arms of each pair. The control was serial and the candidate used eight lanes. Both used two publisher sockets, 40 rotating topics and 128 writes per burst per socket. Each measurement had two A/A noise pairs followed by five alternating 30-second pairs. Small-n p99 is descriptive. The links include per-round ratios and adverse rounds.

| Mode | Offered writes/s | Control CPU s/M | Opt-in CPU s/M | CPU saved | Control p99 ms | Opt-in p99 ms | p99 ratio | Verdict |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| [Volatile](evidence/track-a-p05.md) | 12,000 | 68.316 | 10.764 | 84.2% | 14.836 | 7.450 | 0.5022× | PASS |
| [Journal](evidence/track-a-p06-coalesced.md) | 1,280 | 114.063 | 62.500 | 45.2% | 409.089 | 302.859 | 0.7403× | PASS |

The results apply to these two burst schedules. A/A variability was large, especially for latency. The [earlier journal run](evidence/track-a-p06-linux-final.md) failed both gates before queued runs were combined. No sustained capacity, strict durability speedup or full desk rate is established. See [P05](p05-concurrent-lanes.md) and [P06](p06-journal-receipts.md) for limits, invalid campaigns and reproduction.

## P03

P03 is a behavior-preserving publish refactor. It does not activate independent-topic publish and does not claim the Track A benefit or rate-gate thresholds. Those measurements wait until the mode is implemented. Owner i9-13900KF WSL2 paired runs remain BLOCKED on this guest.

## P05

P05 dispatches independent volatile lanes concurrently with a locked width of 8. See the P05 report for the paired measurement scope.

## P04

P04 implements volatile independent-topic staging and advertises `dx_multi_topic_publish_v1` when the switch is on. Dispatch is still serial, so Track A benefit and rate-gate thresholds are not claimed here. Owner i9-13900KF WSL2 paired runs remain BLOCKED on this guest.

## Track B · P07–P09

Host: 4-CPU cloud guest. Candidate revision is the P09 branch with `--dx-commit-wake`. Control is the same binary with the switch off. Five interleaved rounds. Latency is client publish-to-CHANGE.

| Gate | Frozen target | Measured | Verdict |
| --- | --- | --- | --- |
| B-benefit | ≥75% lower p99 commit-to-worker-start on sparse DX streams; no polling-dependent residual backlog | Sparse p99 11.619 ms → 1.549 ms (86.7% lower). 129-row drain completed in every candidate round. | PASS |
| B-guardrail | no missed last write, busy spin or interior transaction cut; p99 regression ≤5% on protected mixed streams | 0 missed candidate samples. Mixed p99 ratio 0.033. Transaction interiors stay hidden in P07 tests. Busy spin was not measured. | PASS for missed last write and mixed p99; busy spin not measured |
| changed-row-display-p99 | ≤500 ms | 100-user low-rate wake screen 905.207 ms; control 901.431 ms | FAIL |

Owner i9 paired 30 s rounds: BLOCKED. Replay the 100-user low-rate desk command with a wake wrapper around the candidate binary.

Each arm recorded 40 sparse and 40 mixed samples per round, so these p99 values are descriptive tails, not a 10,000-sample qualification.

## Rescoring

Verdicts on this page can be re-derived from the raw JSON in [evidence/](evidence/) against [frozen-thresholds.json](frozen-thresholds.json) without rerunning anything:

```bash
node scripts/paired-bench.mjs --rescore docs/desk-performance/evidence/*.json
```

The rescorer keeps validity, correctness, load and latency separate. Missing evidence is INVALID, never a pass. Tail limits use exact counts: a sample is late when it is strictly above the limit, and the limit holds only when 100 × late ≤ samples for the pooled readers and the worst reader. Only the 150 µs and 400 µs limits are counted exactly, so other tail limits are rejected. A gate whose frozen text no longer matches its scorer is reported UNSUPPORTED.

2027-01-01 rescore of the committed evidence: every stated PASS and FAIL above still holds. The one correction is the B-guardrail row: busy spin has no measurement in the evidence, so that row now passes only its measured parts.
