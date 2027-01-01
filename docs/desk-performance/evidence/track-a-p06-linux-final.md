| File | Threshold | Part | Verdict | Measured | Reason |
|---|---|---|---|---|---|
| docs/desk-performance/evidence/track-a-p06-linux-final.json | A-benefit | >=15% more ACK writes/s | **INVALID** |  | fixed offered rate, no capacity sweep |
| docs/desk-performance/evidence/track-a-p06-linux-final.json | A-benefit | >=20% less CPU per million writes | **FAIL** | control 107.292, candidate 89.583 CPU s/M, ratio 0.8350 (-16.5%) | A/A ratios 1.365, 0.536. Paired ratios 0.812, 0.372, 0.933, 2.299, 0.835. Outside gate in rounds 1, 3, 4, 5 |
| docs/desk-performance/evidence/track-a-p06-linux-final.json | A-guardrail | p99 ACK <=1.05x control at matched load | **FAIL** | control 393.256, candidate 863.870 ms, ratio 2.1967 (119.7%) | A/A ratios 8.031, 0.754. Paired ratios 0.137, 0.033, 0.387, 37.660, 8.628. Outside gate in rounds 4, 5. Small-n p99 is descriptive |
