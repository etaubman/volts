# Desk measurement runs

Revision `675849b75e1d7659bef940a973edaa2a574c221e` on EthanDesktopPC, Linux-5.15.153.1-microsoft-standard-WSL2-x86_64-with-glibc2.39.
Broker SHA-256 `23eaaf1ad97234a313c3cc7c2c146b733366d126af413aba5f2f63540587357d`.
All durations below are nanoseconds. P99 with fewer than 10,000 samples is descriptive.
For each duration the first two runs are A/A, followed by A/B and B/A.
The remaining runs compare instrumentation off/on and exercise drain scenarios.

| Run | Legacy n | Legacy p99 | Repeated | Changed n | Changed p99 | Commit to receipt p99 | Delivery lower p99 | Publish to receipt p99 | Apply p99 | Wait p99 | Late p99 | Paints in window | Interval p99 | Late paints | Missed |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 00-5s-control-D3 | 4347 | 913224126 | 87 | 4260 | 317030541 | 123589292 | 117855049 | 170215000 | 20147725 | 245039973 | 54633542 | 1700 | 304606887 | 1600 | 0 |
| 01-5s-control-D3 | 4348 | 907296946 | 88 | 4260 | 681976516 | 106502369 | 81336038 | 566953849 | 20183824 | 246783582 | 211412679 | 1700 | 304509156 | 1600 | 0 |
| 02-5s-control-D3 | 4347 | 908609341 | 87 | 4260 | 335806064 | 103529015 | 88662442 | 157517617 | 20169456 | 246237393 | 54302621 | 1700 | 304282231 | 1600 | 0 |
| 03-5s-wake-D3 | 4348 | 987897104 | 88 | 4260 | 739393429 | 257352974 | 190219608 | 519206639 | 20223268 | 245204872 | 64626053 | 1699 | 304036801 | 1599 | 1 |
| 04-5s-wake-D3 | 4348 | 943816170 | 88 | 4260 | 783483846 | 106227126 | 98327569 | 453070801 | 20060994 | 245795549 | 264139538 | 1700 | 304155627 | 1600 | 0 |
| 05-5s-control-D3 | 4347 | 903380595 | 87 | 4260 | 315657947 | 65432100 | 65304600 | 65611516 | 20186313 | 246616009 | 54585953 | 1700 | 304580716 | 1600 | 0 |
| 06-30s-control-D3 | 24572 | 7135033748 | 572 | 24030 | 316336057 | 31230230 | 31075890 | 31777333 | 20147525 | 247554674 | 54344001 | 10000 | 304540759 | 9900 | 0 |
| 07-30s-control-D3 | 24574 | 7135391039 | 574 | 24030 | 623537889 | 28674220 | 28219519 | 404204285 | 20154866 | 247178278 | 54577629 | 10000 | 304663890 | 9900 | 0 |
| 08-30s-control-D3 | 24575 | 7705660819 | 575 | 24030 | 2180519064 | 25400781 | 25226453 | 1888353659 | 20195125 | 247151485 | 68064067 | 9987 | 304886745 | 9887 | 15 |
| 09-30s-wake-D3 | 24573 | 7114915634 | 573 | 24030 | 301764260 | 20572211 | 20352231 | 20776786 | 20166573 | 247477497 | 54027368 | 10000 | 304055271 | 9900 | 0 |
| 10-30s-wake-D3 | 24569 | 7113282853 | 569 | 24030 | 327759651 | 21536147 | 21275280 | 217820808 | 20140224 | 247032958 | 57088206 | 9958 | 306860628 | 9858 | 42 |
| 11-30s-control-D3 | 24569 | 7137465863 | 569 | 24030 | 541997319 | 54687082 | 54415834 | 295522870 | 20172893 | 247821155 | 63188350 | 9900 | 313219142 | 9800 | 0 |
| 12-5s-control-off | 4320 | — | — | — | — | — | — | — | — | — | — | — | — | — | — |
| 13-5s-control-D3 | 4336 | 899714650 | 82 | 4254 | 322820519 | 145380970 | 145184609 | 159059609 | 20159189 | 246896596 | 60748202 | 1699 | 310743108 | 1599 | 1 |
| 14-5s-control-D3 | 4349 | 925561592 | 89 | 4260 | 316213032 | 87037187 | 86779717 | 87321001 | 20209231 | 247109761 | 55701627 | 1700 | 309751335 | 1600 | 0 |
| 15-5s-control-off | 4347 | — | — | — | — | — | — | — | — | — | — | — | — | — | — |
| 16-5s-control-D1 | 4346 | 907943358 | 86 | 4260 | 311664394 | 20917613 | 20774506 | 21211895 | 94221 | 244892820 | 53784410 | 1700 | 304088870 | 1600 | 0 |
| 17-5s-control-D2 | 4345 | 911480022 | 88 | 4257 | 312900408 | 20147428 | 20019641 | 20273178 | 94190 | 247250930 | 54183657 | 1700 | 304159656 | 1600 | 0 |
| 18-5s-control-D4 | 4362 | 779019505 | 102 | 4260 | 309904610 | 20483195 | 20252392 | 20770189 | 99506 | 244869512 | 54468723 | 1700 | 304398435 | 1600 | 0 |

## Q01 verdicts

| Run | Gate | Verdict | Measurement | Qualification |
|---|---|---|---|---|
| 00-5s-control-D3 | changed-row-display-p99 | PASS | p99 317030541 ns (descriptive), 10/4260 above limit, commit to receipt p99 123589292 ns (descriptive) |  |
| 00-5s-control-D3 | all-user-stricter-pooled-p99 | PASS | p99 277123387 ns (descriptive), 3/2000 above limit, worst reader 6 p99 587461562 ns |  |
| 00-5s-control-D3 | healthy-reader-steady-age | PASS | max 284746589 ns, 0/89 over limit, 11 planned fault readers |  |
| 00-5s-control-D3 | repair-p99 | PASS | p99 168197451 ns (descriptive), 0/10 above limit |  |
| 00-5s-control-D3 | drain | INVALID | 100/100 reconciled, last 106019354 ns | D3 recovery complete, outside drain gate |
| 00-5s-control-D3 | rate-gate | PASS | fills 200/s of 200, fills ACK 1000/1000, quotes 500/s of 500, quotes ACK 2500/2500 |  |
| 00-5s-control-D3 | broker-memory-cap | PASS | 325.19921875 MiB |  |
| 01-5s-control-D3 | changed-row-display-p99 | FAIL | p99 681976516 ns (descriptive), 276/4260 above limit, commit to receipt p99 106502369 ns (descriptive) |  |
| 01-5s-control-D3 | all-user-stricter-pooled-p99 | PASS | p99 274782500 ns (descriptive), 3/2000 above limit, worst reader 6 p99 586691263 ns |  |
| 01-5s-control-D3 | healthy-reader-steady-age | PASS | max 325387717 ns, 0/89 over limit, 11 planned fault readers |  |
| 01-5s-control-D3 | repair-p99 | PASS | p99 62420499 ns (descriptive), 0/10 above limit |  |
| 01-5s-control-D3 | drain | INVALID | 100/100 reconciled, last 509149944 ns | D3 recovery complete, outside drain gate |
| 01-5s-control-D3 | rate-gate | PASS | fills 200/s of 200, fills ACK 1000/1000, quotes 500/s of 500, quotes ACK 2500/2500 |  |
| 01-5s-control-D3 | broker-memory-cap | PASS | 329.890625 MiB |  |
| 02-5s-control-D3 | changed-row-display-p99 | PASS | p99 335806064 ns (descriptive), 9/4260 above limit, commit to receipt p99 103529015 ns (descriptive) |  |
| 02-5s-control-D3 | all-user-stricter-pooled-p99 | PASS | p99 277286717 ns (descriptive), 2/2000 above limit, worst reader 6 p99 587646378 ns |  |
| 02-5s-control-D3 | healthy-reader-steady-age | PASS | max 289719487 ns, 0/89 over limit, 11 planned fault readers |  |
| 02-5s-control-D3 | repair-p99 | PASS | p99 4502467 ns (descriptive), 0/10 above limit |  |
| 02-5s-control-D3 | drain | INVALID | 100/100 reconciled, last 102735082 ns | D3 recovery complete, outside drain gate |
| 02-5s-control-D3 | rate-gate | PASS | fills 200/s of 200, fills ACK 1000/1000, quotes 500/s of 500, quotes ACK 2500/2500 |  |
| 02-5s-control-D3 | broker-memory-cap | PASS | 333.86328125 MiB |  |
| 03-5s-wake-D3 | changed-row-display-p99 | FAIL | p99 739393429 ns (descriptive), 366/4260 above limit, commit to receipt p99 257352974 ns (descriptive) |  |
| 03-5s-wake-D3 | all-user-stricter-pooled-p99 | PASS | p99 263682535 ns (descriptive), 9/2000 above limit, worst reader 1 p99 686795692 ns |  |
| 03-5s-wake-D3 | healthy-reader-steady-age | FAIL | max 686795692 ns, 3/89 over limit, 11 planned fault readers |  |
| 03-5s-wake-D3 | repair-p99 | PASS | p99 6354809 ns (descriptive), 0/10 above limit |  |
| 03-5s-wake-D3 | drain | INVALID | 100/100 reconciled, last 254778094 ns | D3 recovery complete, outside drain gate |
| 03-5s-wake-D3 | rate-gate | PASS | fills 200/s of 200, fills ACK 1000/1000, quotes 500/s of 500, quotes ACK 2500/2500 |  |
| 03-5s-wake-D3 | broker-memory-cap | PASS | 347.984375 MiB |  |
| 04-5s-wake-D3 | changed-row-display-p99 | FAIL | p99 783483846 ns (descriptive), 270/4260 above limit, commit to receipt p99 106227126 ns (descriptive) |  |
| 04-5s-wake-D3 | all-user-stricter-pooled-p99 | PASS | p99 273409929 ns (descriptive), 4/2000 above limit, worst reader 2 p99 595279681 ns |  |
| 04-5s-wake-D3 | healthy-reader-steady-age | FAIL | max 595279681 ns, 3/89 over limit, 11 planned fault readers |  |
| 04-5s-wake-D3 | repair-p99 | PASS | p99 4725922 ns (descriptive), 0/10 above limit |  |
| 04-5s-wake-D3 | drain | INVALID | 100/100 reconciled, last 356533318 ns | D3 recovery complete, outside drain gate |
| 04-5s-wake-D3 | rate-gate | PASS | fills 200/s of 200, fills ACK 1000/1000, quotes 500/s of 500, quotes ACK 2500/2500 |  |
| 04-5s-wake-D3 | broker-memory-cap | PASS | 321.7890625 MiB |  |
| 05-5s-control-D3 | changed-row-display-p99 | PASS | p99 315657947 ns (descriptive), 8/4260 above limit, commit to receipt p99 65432100 ns (descriptive) |  |
| 05-5s-control-D3 | all-user-stricter-pooled-p99 | PASS | p99 279221366 ns (descriptive), 1/2000 above limit, worst reader 6 p99 587662266 ns |  |
| 05-5s-control-D3 | healthy-reader-steady-age | PASS | max 297005849 ns, 0/89 over limit, 11 planned fault readers |  |
| 05-5s-control-D3 | repair-p99 | PASS | p99 5424749 ns (descriptive), 0/10 above limit |  |
| 05-5s-control-D3 | drain | INVALID | 100/100 reconciled, last 51042973 ns | D3 recovery complete, outside drain gate |
| 05-5s-control-D3 | rate-gate | PASS | fills 200/s of 200, fills ACK 1000/1000, quotes 500/s of 500, quotes ACK 2500/2500 |  |
| 05-5s-control-D3 | broker-memory-cap | PASS | 343.66796875 MiB |  |
| 06-30s-control-D3 | changed-row-display-p99 | PASS | p99 316336057 ns, 56/24030 above limit, commit to receipt p99 31230230 ns |  |
| 06-30s-control-D3 | all-user-stricter-pooled-p99 | PASS | p99 287163570 ns, 5/12000 above limit, worst reader 6 p99 586946769 ns |  |
| 06-30s-control-D3 | healthy-reader-steady-age | PASS | max 317600167 ns, 0/89 over limit, 11 planned fault readers |  |
| 06-30s-control-D3 | repair-p99 | PASS | p99 24829414 ns (descriptive), 0/10 above limit |  |
| 06-30s-control-D3 | drain | INVALID | 100/100 reconciled, last 51605472 ns | D3 recovery complete, outside drain gate |
| 06-30s-control-D3 | rate-gate | PASS | fills 200/s of 200, fills ACK 6000/6000, quotes 500/s of 500, quotes ACK 15000/15000 |  |
| 06-30s-control-D3 | broker-memory-cap | PASS | 377.75390625 MiB |  |
| 07-30s-control-D3 | changed-row-display-p99 | FAIL | p99 623537889 ns, 444/24030 above limit, commit to receipt p99 28674220 ns |  |
| 07-30s-control-D3 | all-user-stricter-pooled-p99 | PASS | p99 289018317 ns, 12/12000 above limit, worst reader 6 p99 627710438 ns |  |
| 07-30s-control-D3 | healthy-reader-steady-age | FAIL | max 711024014 ns, 3/89 over limit, 11 planned fault readers |  |
| 07-30s-control-D3 | repair-p99 | PASS | p99 7614434 ns (descriptive), 0/10 above limit |  |
| 07-30s-control-D3 | drain | INVALID | 100/100 reconciled, last 52870506 ns | D3 recovery complete, outside drain gate |
| 07-30s-control-D3 | rate-gate | PASS | fills 200/s of 200, fills ACK 6000/6000, quotes 500/s of 500, quotes ACK 15000/15000 |  |
| 07-30s-control-D3 | broker-memory-cap | PASS | 372.37890625 MiB |  |
| 08-30s-control-D3 | changed-row-display-p99 | FAIL | p99 2180519064 ns, 2550/24030 above limit, commit to receipt p99 25400781 ns |  |
| 08-30s-control-D3 | all-user-stricter-pooled-p99 | PASS | p99 287731714 ns, 30/12000 above limit, worst reader 6 p99 2807783965 ns |  |
| 08-30s-control-D3 | healthy-reader-steady-age | PASS | max 314707234 ns, 0/89 over limit, 11 planned fault readers |  |
| 08-30s-control-D3 | repair-p99 | PASS | p99 1266555107 ns (descriptive), 0/10 above limit |  |
| 08-30s-control-D3 | drain | INVALID | 100/100 reconciled, last 1724530941 ns | D3 recovery complete, outside drain gate |
| 08-30s-control-D3 | rate-gate | PASS | fills 200/s of 200, fills ACK 6000/6000, quotes 500/s of 500, quotes ACK 15000/15000 |  |
| 08-30s-control-D3 | broker-memory-cap | PASS | 356.78125 MiB |  |
| 09-30s-wake-D3 | changed-row-display-p99 | PASS | p99 301764260 ns, 55/24030 above limit, commit to receipt p99 20572211 ns |  |
| 09-30s-wake-D3 | all-user-stricter-pooled-p99 | PASS | p99 275708970 ns, 4/12000 above limit, worst reader 6 p99 597685189 ns |  |
| 09-30s-wake-D3 | healthy-reader-steady-age | PASS | max 296913665 ns, 0/89 over limit, 11 planned fault readers |  |
| 09-30s-wake-D3 | repair-p99 | PASS | p99 29536662 ns (descriptive), 0/10 above limit |  |
| 09-30s-wake-D3 | drain | INVALID | 100/100 reconciled, last 52115065 ns | D3 recovery complete, outside drain gate |
| 09-30s-wake-D3 | rate-gate | PASS | fills 200/s of 200, fills ACK 6000/6000, quotes 500/s of 500, quotes ACK 15000/15000 |  |
| 09-30s-wake-D3 | broker-memory-cap | PASS | 378.65625 MiB |  |
| 10-30s-wake-D3 | changed-row-display-p99 | PASS | p99 327759651 ns, 123/24030 above limit, commit to receipt p99 21536147 ns |  |
| 10-30s-wake-D3 | all-user-stricter-pooled-p99 | PASS | p99 282790467 ns, 26/12000 above limit, worst reader 6 p99 1214443185 ns |  |
| 10-30s-wake-D3 | healthy-reader-steady-age | PASS | max 347658649 ns, 0/89 over limit, 11 planned fault readers |  |
| 10-30s-wake-D3 | repair-p99 | PASS | p99 281779355 ns (descriptive), 0/10 above limit |  |
| 10-30s-wake-D3 | drain | INVALID | 100/100 reconciled, last 55947799 ns | D3 recovery complete, outside drain gate |
| 10-30s-wake-D3 | rate-gate | PASS | fills 200/s of 200, fills ACK 6000/6000, quotes 500/s of 500, quotes ACK 15000/15000 |  |
| 10-30s-wake-D3 | broker-memory-cap | PASS | 380.515625 MiB |  |
| 11-30s-control-D3 | changed-row-display-p99 | FAIL | p99 541997319 ns, 300/24030 above limit, commit to receipt p99 54687082 ns |  |
| 11-30s-control-D3 | all-user-stricter-pooled-p99 | PASS | p99 292831995 ns, 15/12000 above limit, worst reader 6 p99 656642040 ns |  |
| 11-30s-control-D3 | healthy-reader-steady-age | FAIL | max 851753741 ns, 5/89 over limit, 11 planned fault readers |  |
| 11-30s-control-D3 | repair-p99 | PASS | p99 147848361 ns (descriptive), 0/10 above limit |  |
| 11-30s-control-D3 | drain | INVALID | 100/100 reconciled, last 61410560 ns | D3 recovery complete, outside drain gate |
| 11-30s-control-D3 | rate-gate | PASS | fills 200/s of 200, fills ACK 6000/6000, quotes 500/s of 500, quotes ACK 15000/15000 |  |
| 11-30s-control-D3 | broker-memory-cap | PASS | 384.37109375 MiB |  |
| 12-5s-control-off | all-user-stricter-pooled-p99 | INVALID |  | NOT MEASURED — missing reader traces |
| 12-5s-control-off | healthy-reader-steady-age | INVALID |  | NOT MEASURED — missing reader traces |
| 12-5s-control-off | repair-p99 | INVALID |  | NOT MEASURED — missing reader traces |
| 12-5s-control-off | drain | INVALID |  | NOT MEASURED — missing reader traces |
| 12-5s-control-off | changed-row-display-p99 | FAIL | p99 1082.636 ms over 4320 samples (descriptive tail) |  |
| 12-5s-control-off | rate-gate | PASS | fills 200/s of 200, fills ACK 1000/1000, quotes 500/s of 500, quotes ACK 2500/2500 |  |
| 12-5s-control-off | broker-memory-cap | PASS | 344.12109375 MiB |  |
| 13-5s-control-D3 | changed-row-display-p99 | PASS | p99 322820519 ns (descriptive), 18/4254 above limit, commit to receipt p99 145380970 ns (descriptive) |  |
| 13-5s-control-D3 | all-user-stricter-pooled-p99 | PASS | p99 300823007 ns (descriptive), 3/2000 above limit, worst reader 6 p99 585930985 ns |  |
| 13-5s-control-D3 | healthy-reader-steady-age | PASS | max 315230028 ns, 0/89 over limit, 11 planned fault readers |  |
| 13-5s-control-D3 | repair-p99 | PASS | p99 133844014 ns (descriptive), 0/10 above limit |  |
| 13-5s-control-D3 | drain | INVALID | 100/100 reconciled, last 101321992 ns | D3 recovery complete, outside drain gate |
| 13-5s-control-D3 | rate-gate | PASS | fills 200/s of 200, fills ACK 1000/1000, quotes 500/s of 500, quotes ACK 2500/2500 |  |
| 13-5s-control-D3 | broker-memory-cap | PASS | 345.96875 MiB |  |
| 14-5s-control-D3 | changed-row-display-p99 | PASS | p99 316213032 ns (descriptive), 13/4260 above limit, commit to receipt p99 87037187 ns (descriptive) |  |
| 14-5s-control-D3 | all-user-stricter-pooled-p99 | PASS | p99 276795274 ns (descriptive), 3/2000 above limit, worst reader 6 p99 587549587 ns |  |
| 14-5s-control-D3 | healthy-reader-steady-age | PASS | max 307243409 ns, 0/89 over limit, 11 planned fault readers |  |
| 14-5s-control-D3 | repair-p99 | PASS | p99 44441521 ns (descriptive), 0/10 above limit |  |
| 14-5s-control-D3 | drain | INVALID | 100/100 reconciled, last 57247766 ns | D3 recovery complete, outside drain gate |
| 14-5s-control-D3 | rate-gate | PASS | fills 200/s of 200, fills ACK 1000/1000, quotes 500/s of 500, quotes ACK 2500/2500 |  |
| 14-5s-control-D3 | broker-memory-cap | PASS | 348.7890625 MiB |  |
| 15-5s-control-off | all-user-stricter-pooled-p99 | INVALID |  | NOT MEASURED — missing reader traces |
| 15-5s-control-off | healthy-reader-steady-age | INVALID |  | NOT MEASURED — missing reader traces |
| 15-5s-control-off | repair-p99 | INVALID |  | NOT MEASURED — missing reader traces |
| 15-5s-control-off | drain | INVALID |  | NOT MEASURED — missing reader traces |
| 15-5s-control-off | changed-row-display-p99 | FAIL | p99 899.841 ms over 4347 samples (descriptive tail) |  |
| 15-5s-control-off | rate-gate | PASS | fills 200/s of 200, fills ACK 1000/1000, quotes 500/s of 500, quotes ACK 2500/2500 |  |
| 15-5s-control-off | broker-memory-cap | PASS | 340.41796875 MiB |  |
| 16-5s-control-D1 | changed-row-display-p99 | PASS | p99 311664394 ns (descriptive), 0/4260 above limit, commit to receipt p99 20917613 ns (descriptive) |  |
| 16-5s-control-D1 | all-user-stricter-pooled-p99 | PASS | p99 275700057 ns (descriptive), 0/2000 above limit, worst reader 31 p99 297552290 ns |  |
| 16-5s-control-D1 | healthy-reader-steady-age | PASS | max 291566948 ns, 0/90 over limit, 10 planned fault readers |  |
| 16-5s-control-D1 | repair-p99 | PASS | p99 25195573 ns (descriptive), 0/10 above limit |  |
| 16-5s-control-D1 | drain | PASS | 100/100 reconciled, last 52828119 ns |  |
| 16-5s-control-D1 | rate-gate | PASS | fills 200/s of 200, fills ACK 1000/1000, quotes 500/s of 500, quotes ACK 2500/2500 |  |
| 16-5s-control-D1 | broker-memory-cap | PASS | 349.7578125 MiB |  |
| 17-5s-control-D2 | changed-row-display-p99 | PASS | p99 312900408 ns (descriptive), 0/4257 above limit, commit to receipt p99 20147428 ns (descriptive) |  |
| 17-5s-control-D2 | all-user-stricter-pooled-p99 | PASS | p99 272891781 ns (descriptive), 0/2000 above limit, worst reader 75 p99 288732039 ns |  |
| 17-5s-control-D2 | healthy-reader-steady-age | PASS | max 288732039 ns, 0/89 over limit, 11 planned fault readers |  |
| 17-5s-control-D2 | repair-p99 | PASS | p99 4141532 ns (descriptive), 0/10 above limit |  |
| 17-5s-control-D2 | drain | PASS | 100/100 reconciled, last 52074249 ns |  |
| 17-5s-control-D2 | rate-gate | PASS | fills 200/s of 200, fills ACK 1000/1000, quotes 500/s of 500, quotes ACK 2500/2500 |  |
| 17-5s-control-D2 | broker-memory-cap | PASS | 346.0625 MiB |  |
| 18-5s-control-D4 | changed-row-display-p99 | PASS | p99 309904610 ns (descriptive), 0/4260 above limit, commit to receipt p99 20483195 ns (descriptive) |  |
| 18-5s-control-D4 | all-user-stricter-pooled-p99 | PASS | p99 270736780 ns (descriptive), 0/2000 above limit, worst reader 35 p99 289251046 ns |  |
| 18-5s-control-D4 | healthy-reader-steady-age | PASS | max 289251046 ns, 0/90 over limit, 10 planned fault readers |  |
| 18-5s-control-D4 | repair-p99 | PASS | p99 12279954 ns (descriptive), 0/10 above limit |  |
| 18-5s-control-D4 | drain | PASS | 100/100 reconciled, last 53475506 ns |  |
| 18-5s-control-D4 | rate-gate | PASS | fills 200/s of 200, fills ACK 1000/1000, quotes 500/s of 500, quotes ACK 2500/2500 |  |
| 18-5s-control-D4 | broker-memory-cap | PASS | 346.390625 MiB |  |

## Raw file hashes

```text
798ed0c8f404ff78a29ba09929961598943e02531a338dabc88a614bc6bf3490  00-5s-control-D3.json
3387126d44b36556a4bbea05a40fa09baa2c4f3a123662b6a8bc4869846c1395  01-5s-control-D3.json
77bc543622c3a571db9fd3e6c56536852ab6befb57c71d02c7f64b737fe56857  02-5s-control-D3.json
36c3feb129b0565c906eca8b6635e9f5a735913c188393bb54d3e941a90c8260  03-5s-wake-D3.json
d28ae320e529fd56fd818ece64d0d52a03b76341e76460e882e2284eb68e3254  04-5s-wake-D3.json
5565dde4af59bdb32151b40bab987c38176cdb2647a92e6a69c3e802b3d96e67  05-5s-control-D3.json
3119b07902edb5de6e72edbf1e6aae823180d884f2c6af74a19db669d758ab7d  06-30s-control-D3.json
1f050b9543819dffe906e82f8d06f220c8bb2125f96c59f2f9f07944af17a23f  07-30s-control-D3.json
53861ed4ecdf86e6780ea77c8ac9b76a2e50343326ca95115f57670ff4bf9be0  08-30s-control-D3.json
77d289978e4de7845c90b38c6ee7565191dd69ca169933da89a2453322c83605  09-30s-wake-D3.json
f1afdf75fce54dc7153cb4bab75593e58ffca5f8de17d60f7b7c191837c2379d  10-30s-wake-D3.json
01d00aec6b7203063cd329f5044ffda6a3841ad2a28b1dbc95937e736193629e  11-30s-control-D3.json
f6bc8c170a19bd53a0fc93c8cb55b4ac989999af4c6ccd1394c710d5a6b4cade  12-5s-control-off.json
c8feb02f6835456bef5240394cf519109c0ae0cb8680932e68e651635765c277  13-5s-control-D3.json
eb2322579495db30cc7546d5c22d7293ee8e7be5d73e21b03838969330a3161a  14-5s-control-D3.json
5c0663dd7d7c5d60040b84d710266b2db0126801be796e497c3baa1b326003b3  15-5s-control-off.json
70fc928dee670d3b15b1b2179ee15e5fdbfccac5e1c36bcc820b4d6a0ff91646  16-5s-control-D1.json
9cbc2f8c842bb62915c7b0a2afecfe64ab7058410ef48e365aaff1a7b5507bf2  17-5s-control-D2.json
16b2f22d29000798ad973ea30d55a34964171fbc5f296c407a34aeceed85edc4  18-5s-control-D4.json
```
