# Desk measurement runs

Revision `684a815e768c2c3689fe9043445be4c72d81a5ae` on EthanDesktopPC, Linux-5.15.153.1-microsoft-standard-WSL2-x86_64-with-glibc2.39.
Broker SHA-256 `ef6089c9a26fde274ff3ad8e3197c09b035207151b03549f123264a7dbe93201`.
All durations below are nanoseconds. P99 with fewer than 10,000 samples is descriptive.
For each duration the first two runs are A/A, followed by A/B and B/A.
The remaining runs compare instrumentation off/on and exercise drain scenarios.

| Run | Legacy n | Legacy p99 | Repeated | Changed n | Changed p99 | Delivery lower p99 | Publish to receipt p99 | Apply p99 | Wait p99 | Late p99 | Paints in window | Interval p99 | Late paints | Missed |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 00-5s-control-D3 | 4346 | 901369588 | 86 | 4260 | 315457123 | 65724956 | 65894486 | 20174766 | 245852217 | 53577735 | 1700 | 303575622 | 1600 | 0 |
| 01-5s-control-D3 | 4347 | 901298186 | 87 | 4260 | 315396430 | 56214605 | 56365418 | 20110640 | 246372622 | 53100241 | 1700 | 303434634 | 1600 | 0 |
| 02-5s-control-D3 | 4346 | 895056276 | 86 | 4260 | 315439218 | 64280804 | 64513091 | 20140323 | 246507608 | 54074901 | 1700 | 304071696 | 1600 | 0 |
| 03-5s-wake-D3 | 4348 | 902938676 | 88 | 4260 | 300795086 | 57634751 | 57858785 | 20103535 | 245574402 | 53669667 | 1700 | 303667348 | 1600 | 0 |
| 04-5s-wake-D3 | 4348 | 903335871 | 88 | 4260 | 301183613 | 57024733 | 57268931 | 20150374 | 246260431 | 53757632 | 1700 | 303754755 | 1600 | 0 |
| 05-5s-control-D3 | 4346 | 902474203 | 86 | 4260 | 315932860 | 64067163 | 64226093 | 20232467 | 247248182 | 53376828 | 1700 | 304376210 | 1600 | 0 |
| 06-30s-control-D3 | 24572 | 7116903631 | 572 | 24030 | 314854877 | 39340809 | 39529918 | 20102523 | 247690276 | 53507509 | 10000 | 303699214 | 9900 | 0 |
| 07-30s-control-D3 | 24571 | 7138225949 | 571 | 24030 | 316543933 | 27344034 | 27511829 | 20094447 | 247462683 | 53869279 | 10000 | 303847117 | 9900 | 0 |
| 08-30s-control-D3 | 24570 | 7118184021 | 570 | 24030 | 314458500 | 21442787 | 21614310 | 20107302 | 247652394 | 53509477 | 9999 | 303703326 | 9899 | 1 |
| 09-30s-wake-D3 | 24573 | 7112115106 | 573 | 24030 | 301099967 | 20200808 | 20458964 | 20131549 | 247302651 | 53889481 | 10000 | 303853067 | 9900 | 0 |
| 10-30s-wake-D3 | 24573 | 7114237913 | 573 | 24030 | 300862348 | 20261157 | 20510091 | 20138754 | 247275273 | 53875131 | 10000 | 303950856 | 9900 | 0 |
| 11-30s-control-D3 | 24573 | 7118070450 | 573 | 24030 | 315417829 | 33852766 | 34016218 | 20105673 | 247551390 | 53358755 | 10000 | 303507012 | 9900 | 0 |
| 12-5s-control-off | 4347 | — | — | — | — | — | — | — | — | — | — | — | — | — |
| 13-5s-control-D3 | 4347 | 901295524 | 87 | 4260 | 315899450 | 56541942 | 56817016 | 20148577 | 246242080 | 53310630 | 1700 | 303310049 | 1600 | 0 |
| 14-5s-control-D3 | 4347 | 901839013 | 87 | 4260 | 316542395 | 57641432 | 57851944 | 20125346 | 245864426 | 53226148 | 1700 | 303225014 | 1600 | 0 |
| 15-5s-control-off | 4347 | — | — | — | — | — | — | — | — | — | — | — | — | — |
| 16-5s-control-D1 | 4347 | 898675287 | 87 | 4260 | 310392480 | 20372474 | 20584075 | 53236 | 246696292 | 53260235 | 1700 | 303585927 | 1600 | 0 |
| 17-5s-control-D2 | 4345 | 900704091 | 88 | 4257 | 311710092 | 20489764 | 20666544 | 54195 | 246463601 | 53237180 | 1700 | 303336023 | 1600 | 0 |
| 18-5s-control-D4 | 4360 | 775236518 | 100 | 4260 | 311991437 | 20278604 | 20465028 | 52791 | 246647058 | 53561628 | 1700 | 303557293 | 1600 | 0 |

## Q01 verdicts

| Run | Gate | Verdict | Measurement | Qualification |
|---|---|---|---|---|
| 00-5s-control-D3 | changed-row-display-p99 | PASS | p99 315457123 ns (descriptive), 8/4260 above limit |  |
| 00-5s-control-D3 | all-user-stricter-pooled-p99 | PASS | p99 279142294 ns (descriptive), 1/2000 above limit, worst reader 6 p99 586965758 ns |  |
| 00-5s-control-D3 | healthy-reader-steady-age | PASS | max 293103388 ns, 0/89 over limit, 11 planned fault readers |  |
| 00-5s-control-D3 | repair-p99 | PASS | p99 2850669 ns (descriptive), 0/10 above limit |  |
| 00-5s-control-D3 | drain | INVALID | 100/100 reconciled, last 50069703 ns | D3 recovery complete, outside drain gate |
| 00-5s-control-D3 | rate-gate | PASS | fills 200/s of 200, fills ACK 1000/1000, quotes 500/s of 500, quotes ACK 2500/2500 |  |
| 00-5s-control-D3 | broker-memory-cap | PASS | 344.94140625 MiB |  |
| 01-5s-control-D3 | changed-row-display-p99 | PASS | p99 315396430 ns (descriptive), 7/4260 above limit |  |
| 01-5s-control-D3 | all-user-stricter-pooled-p99 | PASS | p99 281025165 ns (descriptive), 1/2000 above limit, worst reader 6 p99 506935019 ns |  |
| 01-5s-control-D3 | healthy-reader-steady-age | PASS | max 297325369 ns, 0/89 over limit, 11 planned fault readers |  |
| 01-5s-control-D3 | repair-p99 | PASS | p99 2837681 ns (descriptive), 0/10 above limit |  |
| 01-5s-control-D3 | drain | INVALID | 100/100 reconciled, last 51861250 ns | D3 recovery complete, outside drain gate |
| 01-5s-control-D3 | rate-gate | PASS | fills 200/s of 200, fills ACK 1000/1000, quotes 500/s of 500, quotes ACK 2500/2500 |  |
| 01-5s-control-D3 | broker-memory-cap | PASS | 342.3515625 MiB |  |
| 02-5s-control-D3 | changed-row-display-p99 | PASS | p99 315439218 ns (descriptive), 8/4260 above limit |  |
| 02-5s-control-D3 | all-user-stricter-pooled-p99 | PASS | p99 285653595 ns (descriptive), 1/2000 above limit, worst reader 6 p99 587142585 ns |  |
| 02-5s-control-D3 | healthy-reader-steady-age | PASS | max 293744208 ns, 0/89 over limit, 11 planned fault readers |  |
| 02-5s-control-D3 | repair-p99 | PASS | p99 2798817 ns (descriptive), 0/10 above limit |  |
| 02-5s-control-D3 | drain | INVALID | 100/100 reconciled, last 50777998 ns | D3 recovery complete, outside drain gate |
| 02-5s-control-D3 | rate-gate | PASS | fills 200/s of 200, fills ACK 1000/1000, quotes 500/s of 500, quotes ACK 2500/2500 |  |
| 02-5s-control-D3 | broker-memory-cap | PASS | 343.5859375 MiB |  |
| 03-5s-wake-D3 | changed-row-display-p99 | PASS | p99 300795086 ns (descriptive), 8/4260 above limit |  |
| 03-5s-wake-D3 | all-user-stricter-pooled-p99 | PASS | p99 271343794 ns (descriptive), 1/2000 above limit, worst reader 6 p99 586638647 ns |  |
| 03-5s-wake-D3 | healthy-reader-steady-age | PASS | max 276846756 ns, 0/89 over limit, 11 planned fault readers |  |
| 03-5s-wake-D3 | repair-p99 | PASS | p99 2926152 ns (descriptive), 0/10 above limit |  |
| 03-5s-wake-D3 | drain | INVALID | 100/100 reconciled, last 51508652 ns | D3 recovery complete, outside drain gate |
| 03-5s-wake-D3 | rate-gate | PASS | fills 200/s of 200, fills ACK 1000/1000, quotes 500/s of 500, quotes ACK 2500/2500 |  |
| 03-5s-wake-D3 | broker-memory-cap | PASS | 350.2890625 MiB |  |
| 04-5s-wake-D3 | changed-row-display-p99 | PASS | p99 301183613 ns (descriptive), 8/4260 above limit |  |
| 04-5s-wake-D3 | all-user-stricter-pooled-p99 | PASS | p99 272867219 ns (descriptive), 1/2000 above limit, worst reader 6 p99 587564697 ns |  |
| 04-5s-wake-D3 | healthy-reader-steady-age | PASS | max 279098313 ns, 0/89 over limit, 11 planned fault readers |  |
| 04-5s-wake-D3 | repair-p99 | PASS | p99 2758573 ns (descriptive), 0/10 above limit |  |
| 04-5s-wake-D3 | drain | INVALID | 100/100 reconciled, last 51292438 ns | D3 recovery complete, outside drain gate |
| 04-5s-wake-D3 | rate-gate | PASS | fills 200/s of 200, fills ACK 1000/1000, quotes 500/s of 500, quotes ACK 2500/2500 |  |
| 04-5s-wake-D3 | broker-memory-cap | PASS | 347.75 MiB |  |
| 05-5s-control-D3 | changed-row-display-p99 | PASS | p99 315932860 ns (descriptive), 7/4260 above limit |  |
| 05-5s-control-D3 | all-user-stricter-pooled-p99 | PASS | p99 281206076 ns (descriptive), 1/2000 above limit, worst reader 6 p99 507273728 ns |  |
| 05-5s-control-D3 | healthy-reader-steady-age | PASS | max 299150548 ns, 0/89 over limit, 11 planned fault readers |  |
| 05-5s-control-D3 | repair-p99 | PASS | p99 2775747 ns (descriptive), 0/10 above limit |  |
| 05-5s-control-D3 | drain | INVALID | 100/100 reconciled, last 51645253 ns | D3 recovery complete, outside drain gate |
| 05-5s-control-D3 | rate-gate | PASS | fills 200/s of 200, fills ACK 1000/1000, quotes 500/s of 500, quotes ACK 2500/2500 |  |
| 05-5s-control-D3 | broker-memory-cap | PASS | 348.81640625 MiB |  |
| 06-30s-control-D3 | changed-row-display-p99 | PASS | p99 314854877 ns, 46/24030 above limit |  |
| 06-30s-control-D3 | all-user-stricter-pooled-p99 | PASS | p99 287087385 ns, 3/12000 above limit, worst reader 6 p99 557662717 ns |  |
| 06-30s-control-D3 | healthy-reader-steady-age | PASS | max 317615944 ns, 0/89 over limit, 11 planned fault readers |  |
| 06-30s-control-D3 | repair-p99 | PASS | p99 2537020 ns (descriptive), 0/10 above limit |  |
| 06-30s-control-D3 | drain | INVALID | 100/100 reconciled, last 51875367 ns | D3 recovery complete, outside drain gate |
| 06-30s-control-D3 | rate-gate | PASS | fills 200/s of 200, fills ACK 6000/6000, quotes 500/s of 500, quotes ACK 15000/15000 |  |
| 06-30s-control-D3 | broker-memory-cap | PASS | 376.4453125 MiB |  |
| 07-30s-control-D3 | changed-row-display-p99 | PASS | p99 316543933 ns, 53/24030 above limit |  |
| 07-30s-control-D3 | all-user-stricter-pooled-p99 | PASS | p99 286996969 ns, 3/12000 above limit, worst reader 6 p99 597721091 ns |  |
| 07-30s-control-D3 | healthy-reader-steady-age | PASS | max 314769667 ns, 0/89 over limit, 11 planned fault readers |  |
| 07-30s-control-D3 | repair-p99 | PASS | p99 2906720 ns (descriptive), 0/10 above limit |  |
| 07-30s-control-D3 | drain | INVALID | 100/100 reconciled, last 50378260 ns | D3 recovery complete, outside drain gate |
| 07-30s-control-D3 | rate-gate | PASS | fills 200/s of 200, fills ACK 6000/6000, quotes 500/s of 500, quotes ACK 15000/15000 |  |
| 07-30s-control-D3 | broker-memory-cap | PASS | 383.53515625 MiB |  |
| 08-30s-control-D3 | changed-row-display-p99 | PASS | p99 314458500 ns, 45/24030 above limit |  |
| 08-30s-control-D3 | all-user-stricter-pooled-p99 | PASS | p99 285070662 ns, 3/12000 above limit, worst reader 6 p99 516843820 ns |  |
| 08-30s-control-D3 | healthy-reader-steady-age | PASS | max 316865936 ns, 0/89 over limit, 11 planned fault readers |  |
| 08-30s-control-D3 | repair-p99 | PASS | p99 2933934 ns (descriptive), 0/10 above limit |  |
| 08-30s-control-D3 | drain | INVALID | 100/100 reconciled, last 50207580 ns | D3 recovery complete, outside drain gate |
| 08-30s-control-D3 | rate-gate | PASS | fills 200/s of 200, fills ACK 6000/6000, quotes 500/s of 500, quotes ACK 15000/15000 |  |
| 08-30s-control-D3 | broker-memory-cap | PASS | 384.05859375 MiB |  |
| 09-30s-wake-D3 | changed-row-display-p99 | PASS | p99 301099967 ns, 56/24030 above limit |  |
| 09-30s-wake-D3 | all-user-stricter-pooled-p99 | PASS | p99 277655699 ns, 5/12000 above limit, worst reader 6 p99 597663581 ns |  |
| 09-30s-wake-D3 | healthy-reader-steady-age | PASS | max 298713159 ns, 0/89 over limit, 11 planned fault readers |  |
| 09-30s-wake-D3 | repair-p99 | PASS | p99 2905806 ns (descriptive), 0/10 above limit |  |
| 09-30s-wake-D3 | drain | INVALID | 100/100 reconciled, last 51093722 ns | D3 recovery complete, outside drain gate |
| 09-30s-wake-D3 | rate-gate | PASS | fills 200/s of 200, fills ACK 6000/6000, quotes 500/s of 500, quotes ACK 15000/15000 |  |
| 09-30s-wake-D3 | broker-memory-cap | PASS | 384.390625 MiB |  |
| 10-30s-wake-D3 | changed-row-display-p99 | PASS | p99 300862348 ns, 46/24030 above limit |  |
| 10-30s-wake-D3 | all-user-stricter-pooled-p99 | PASS | p99 273406192 ns, 3/12000 above limit, worst reader 6 p99 557206722 ns |  |
| 10-30s-wake-D3 | healthy-reader-steady-age | PASS | max 296976408 ns, 0/89 over limit, 11 planned fault readers |  |
| 10-30s-wake-D3 | repair-p99 | PASS | p99 3059068 ns (descriptive), 0/10 above limit |  |
| 10-30s-wake-D3 | drain | INVALID | 100/100 reconciled, last 51550436 ns | D3 recovery complete, outside drain gate |
| 10-30s-wake-D3 | rate-gate | PASS | fills 200/s of 200, fills ACK 6000/6000, quotes 500/s of 500, quotes ACK 15000/15000 |  |
| 10-30s-wake-D3 | broker-memory-cap | PASS | 387.78515625 MiB |  |
| 11-30s-control-D3 | changed-row-display-p99 | PASS | p99 315417829 ns, 46/24030 above limit |  |
| 11-30s-control-D3 | all-user-stricter-pooled-p99 | PASS | p99 287267935 ns, 3/12000 above limit, worst reader 6 p99 517346437 ns |  |
| 11-30s-control-D3 | healthy-reader-steady-age | PASS | max 315446956 ns, 0/89 over limit, 11 planned fault readers |  |
| 11-30s-control-D3 | repair-p99 | PASS | p99 2872766 ns (descriptive), 0/10 above limit |  |
| 11-30s-control-D3 | drain | INVALID | 100/100 reconciled, last 52587468 ns | D3 recovery complete, outside drain gate |
| 11-30s-control-D3 | rate-gate | PASS | fills 200/s of 200, fills ACK 6000/6000, quotes 500/s of 500, quotes ACK 15000/15000 |  |
| 11-30s-control-D3 | broker-memory-cap | PASS | 382.38671875 MiB |  |
| 12-5s-control-off | all-user-stricter-pooled-p99 | INVALID |  | NOT MEASURED — missing reader traces |
| 12-5s-control-off | healthy-reader-steady-age | INVALID |  | NOT MEASURED — missing reader traces |
| 12-5s-control-off | repair-p99 | INVALID |  | NOT MEASURED — missing reader traces |
| 12-5s-control-off | drain | INVALID |  | NOT MEASURED — missing reader traces |
| 12-5s-control-off | changed-row-display-p99 | FAIL | p99 898.643 ms over 4347 samples (descriptive tail) |  |
| 12-5s-control-off | rate-gate | PASS | fills 200/s of 200, fills ACK 1000/1000, quotes 500/s of 500, quotes ACK 2500/2500 |  |
| 12-5s-control-off | broker-memory-cap | PASS | 348.8203125 MiB |  |
| 13-5s-control-D3 | changed-row-display-p99 | PASS | p99 315899450 ns (descriptive), 7/4260 above limit |  |
| 13-5s-control-D3 | all-user-stricter-pooled-p99 | PASS | p99 285375511 ns (descriptive), 1/2000 above limit, worst reader 6 p99 507040920 ns |  |
| 13-5s-control-D3 | healthy-reader-steady-age | PASS | max 294744382 ns, 0/89 over limit, 11 planned fault readers |  |
| 13-5s-control-D3 | repair-p99 | PASS | p99 2692719 ns (descriptive), 0/10 above limit |  |
| 13-5s-control-D3 | drain | INVALID | 100/100 reconciled, last 50391992 ns | D3 recovery complete, outside drain gate |
| 13-5s-control-D3 | rate-gate | PASS | fills 200/s of 200, fills ACK 1000/1000, quotes 500/s of 500, quotes ACK 2500/2500 |  |
| 13-5s-control-D3 | broker-memory-cap | PASS | 353.53515625 MiB |  |
| 14-5s-control-D3 | changed-row-display-p99 | PASS | p99 316542395 ns (descriptive), 7/4260 above limit |  |
| 14-5s-control-D3 | all-user-stricter-pooled-p99 | PASS | p99 282944747 ns (descriptive), 1/2000 above limit, worst reader 6 p99 507069419 ns |  |
| 14-5s-control-D3 | healthy-reader-steady-age | PASS | max 296739144 ns, 0/89 over limit, 11 planned fault readers |  |
| 14-5s-control-D3 | repair-p99 | PASS | p99 3160489 ns (descriptive), 0/10 above limit |  |
| 14-5s-control-D3 | drain | INVALID | 100/100 reconciled, last 52144108 ns | D3 recovery complete, outside drain gate |
| 14-5s-control-D3 | rate-gate | PASS | fills 200/s of 200, fills ACK 1000/1000, quotes 500/s of 500, quotes ACK 2500/2500 |  |
| 14-5s-control-D3 | broker-memory-cap | PASS | 347.10546875 MiB |  |
| 15-5s-control-off | all-user-stricter-pooled-p99 | INVALID |  | NOT MEASURED — missing reader traces |
| 15-5s-control-off | healthy-reader-steady-age | INVALID |  | NOT MEASURED — missing reader traces |
| 15-5s-control-off | repair-p99 | INVALID |  | NOT MEASURED — missing reader traces |
| 15-5s-control-off | drain | INVALID |  | NOT MEASURED — missing reader traces |
| 15-5s-control-off | changed-row-display-p99 | FAIL | p99 900.311 ms over 4347 samples (descriptive tail) |  |
| 15-5s-control-off | rate-gate | PASS | fills 200/s of 200, fills ACK 1000/1000, quotes 500/s of 500, quotes ACK 2500/2500 |  |
| 15-5s-control-off | broker-memory-cap | PASS | 345.18359375 MiB |  |
| 16-5s-control-D1 | changed-row-display-p99 | PASS | p99 310392480 ns (descriptive), 0/4260 above limit |  |
| 16-5s-control-D1 | all-user-stricter-pooled-p99 | PASS | p99 277705275 ns (descriptive), 0/2000 above limit, worst reader 31 p99 296818297 ns |  |
| 16-5s-control-D1 | healthy-reader-steady-age | PASS | max 296818297 ns, 0/90 over limit, 10 planned fault readers |  |
| 16-5s-control-D1 | repair-p99 | PASS | p99 2835633 ns (descriptive), 0/10 above limit |  |
| 16-5s-control-D1 | drain | PASS | 100/100 reconciled, last 52846730 ns |  |
| 16-5s-control-D1 | rate-gate | PASS | fills 200/s of 200, fills ACK 1000/1000, quotes 500/s of 500, quotes ACK 2500/2500 |  |
| 16-5s-control-D1 | broker-memory-cap | PASS | 343.9921875 MiB |  |
| 17-5s-control-D2 | changed-row-display-p99 | PASS | p99 311710092 ns (descriptive), 0/4257 above limit |  |
| 17-5s-control-D2 | all-user-stricter-pooled-p99 | PASS | p99 275181055 ns (descriptive), 0/2000 above limit, worst reader 72 p99 295434287 ns |  |
| 17-5s-control-D2 | healthy-reader-steady-age | PASS | max 295434287 ns, 0/89 over limit, 11 planned fault readers |  |
| 17-5s-control-D2 | repair-p99 | PASS | p99 3452264 ns (descriptive), 0/10 above limit |  |
| 17-5s-control-D2 | drain | PASS | 100/100 reconciled, last 50728072 ns |  |
| 17-5s-control-D2 | rate-gate | PASS | fills 200/s of 200, fills ACK 1000/1000, quotes 500/s of 500, quotes ACK 2500/2500 |  |
| 17-5s-control-D2 | broker-memory-cap | PASS | 343.37109375 MiB |  |
| 18-5s-control-D4 | changed-row-display-p99 | PASS | p99 311991437 ns (descriptive), 0/4260 above limit |  |
| 18-5s-control-D4 | all-user-stricter-pooled-p99 | PASS | p99 276889685 ns (descriptive), 0/2000 above limit, worst reader 32 p99 295719093 ns |  |
| 18-5s-control-D4 | healthy-reader-steady-age | PASS | max 295719093 ns, 0/90 over limit, 10 planned fault readers |  |
| 18-5s-control-D4 | repair-p99 | PASS | p99 5658091 ns (descriptive), 0/10 above limit |  |
| 18-5s-control-D4 | drain | PASS | 100/100 reconciled, last 51606612 ns |  |
| 18-5s-control-D4 | rate-gate | PASS | fills 200/s of 200, fills ACK 1000/1000, quotes 500/s of 500, quotes ACK 2500/2500 |  |
| 18-5s-control-D4 | broker-memory-cap | PASS | 350.5390625 MiB |  |

## Raw file hashes

```text
5eaaa4f9b1c66697df18c6cf04884a1b8d2d6d5454ed9c3ca66989c55884d111  00-5s-control-D3.json
2e87e6a17a19c1da759c8b1c7e9b182bdb29b0f9d7c39de4864bf4da833bbf01  01-5s-control-D3.json
7dfd79f708956c39c27b4deb04e7fea2b64cc054547ff8bbebddf5cda040217f  02-5s-control-D3.json
30a13089fe4e52336e86dc651a44c6ffbbbc015dc1a5a5e3e1da8856a2891b4b  03-5s-wake-D3.json
45211c394662bf368d86df8053e01cfaf2ca5d2f7abc8c2b8f0c7925cbf27239  04-5s-wake-D3.json
9ef975b031bdaba9d206a4330675061708ffac7acb66ed6af37f8f68894f8fce  05-5s-control-D3.json
de927a4c1aac4fe268ca07a4c21767894c41f653c26e69abeaeb9df84d827236  06-30s-control-D3.json
2abf5c8176666dca8302d7979f7b5e85595a723a4215eacb930c8a9ce9a1fb65  07-30s-control-D3.json
e5edef2c343318d6779cad9feb0487e509bbe855d2e4c0dc2a8f663529e8a238  08-30s-control-D3.json
7eb7dc54e89396668f6adcd5239873435ca9a47300eb90fefa0cf03b26aa47a1  09-30s-wake-D3.json
b34edfef74c37303f5de78c4780b7ba54c8843df6585c97204cbaf6feae5d48b  10-30s-wake-D3.json
420397fdd584b5d1ee8f3f57ef513a4a66648affc1ba57927c5dab98d8f2259e  11-30s-control-D3.json
110d243edb79bb755d0f12c36570b46743995baeeaa7b602d1804e5661aded6b  12-5s-control-off.json
4184449819d121ffd50c8eecff7cb5e6f320c5188523d0b2654952b4549e34ac  13-5s-control-D3.json
96f875c6b797ab648293549268152fa4d955a1de39348e03d0452c7cfdd81d19  14-5s-control-D3.json
e1a347fcc22d8f631a8599b3a76db636dc36f6d577f266a05eceb9272a2bf62c  15-5s-control-off.json
02df361a9f7f11582bbef1d70b1a9bdeecac90a78c0a87fa0e5f980c2fecd6fb  16-5s-control-D1.json
72a65fd7298a195c7e95af97ff8f0748c334d4d2fe4ee39cda9ea249e5348aab  17-5s-control-D2.json
f9407a68719c4cabb7d5a46487fe7e800f323a07b4c9b622ac5a6329463c6358  18-5s-control-D4.json
```
