# Q22-05 release screen

On a dedicated Linux host with Python 3.11+, the pinned Rust toolchain, local durable storage and enough free space for 300 retained benchmark runs, start in the clean candidate checkout. Put a distinct compatible reference checkout at ../control. Both must support the same scenarios, receipts and diagnostics. Reserve the same CPU set for all phases. Keep output outside both trees.

```bash
bash scripts/q22-release.sh ../control ../q22-results
```

This builds two release brokers with the same settings and one frozen driver with a test feature. The reference runs against itself first. Then compare it to the inactive candidate and to the candidate holding one idle JSON session with read, query and changefeed capabilities negotiated. The driver checks the same socket after the metrics cut. This measures negotiated idle cost. It does not simulate an active tracing collector.

Each phase has five alternating pairs per scenario. The raw, volatile and journaled unpaced steps use four publishers and 7,500,000 messages each after the audited probe. Timed steps use 30 seconds. Include paced cases, local durable floors and replay. Keep all phases even if the control is noisy. A failed control invalidates the overall screen.

Review results/audit.json alongside each trial log, command, metrics and report. The audit uses the existing absolute and relative gates. It withholds ratios for invalid or unequal pairs, reports observed raw rate minus 1,000,000/s on each side, and labels unverified readings from rejected trials. A missing rate remains unavailable. A negative delta is a stretch-target miss even when the lower absolute gate passes. Keep F00-3 open until the evidence is reviewed.
