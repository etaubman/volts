| File | Threshold | Part | Verdict | Measured | Reason |
|---|---|---|---|---|---|
| docs/desk-performance/evidence/track-a-p06-coalesced.json | A-benefit | >=15% more ACK writes/s | **INVALID** |  | fixed offered rate, no capacity sweep |
| docs/desk-performance/evidence/track-a-p06-coalesced.json | A-benefit | >=20% less CPU per million writes | **PASS** | control 114.063, candidate 62.500 CPU s/M, ratio 0.5479 (-45.2%) | A/A ratios 1.843, 1.260. Paired ratios 0.555, 0.719, 0.435, 0.513, 0.548 |
| docs/desk-performance/evidence/track-a-p06-coalesced.json | A-guardrail | p99 ACK <=1.05x control at matched load | **PASS** | control 409.089, candidate 302.859 ms, ratio 0.7403 (-26.0%) | A/A ratios 1.243, 10.811. Paired ratios 0.893, 0.604, 0.692, 0.109, 0.082. Small-n p99 is descriptive |
