| File | Threshold | Part | Verdict | Measured | Reason |
|---|---|---|---|---|---|
| docs/desk-performance/evidence/track-a-p05.json | A-benefit | >=15% more ACK writes/s | **INVALID** |  | fixed offered rate, no capacity sweep |
| docs/desk-performance/evidence/track-a-p05.json | A-benefit | >=20% less CPU per million writes | **PASS** | control 68.316, candidate 10.764 CPU s/M, ratio 0.1576 (-84.2%) | A/A ratios 0.760, 1.159. Paired ratios 0.118, 0.298, 0.220, 0.155, 0.218 |
| docs/desk-performance/evidence/track-a-p05.json | A-guardrail | p99 ACK <=1.05x control at matched load | **PASS** | control 14.836, candidate 7.450 ms, ratio 0.5022 (-49.8%) | A/A ratios 0.003, 11.835. Paired ratios 0.509, 0.956, 0.635, 0.099, 0.009. Small-n p99 is descriptive |
