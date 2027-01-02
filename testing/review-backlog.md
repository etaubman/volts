# Review test backlog map

Maps the 200 proposed checks (98 PR, 78 nightly, 24 release) and 37 benchmark designs from the January 2027 test coverage review, pinned at `bed55bb`, to tests and benchmark harnesses already in this repository. The map records coverage only. It adds no tests and changes no thresholds or defaults.

- [review-backlog.csv](review-backlog.csv): one row per proposed check.
- [review-benchmarks.csv](review-benchmarks.csv): one row per benchmark design.

Both files keep the review's original columns and add three:

| Column | Meaning |
| --- | --- |
| `mapped_tests` | Existing tests as `path::name`, separated by `; `. `scripts/test-paired-bench.mjs` has no named tests, so its checks are cited by line. Benchmark harness cases are cited as `path case id`. |
| `status` | `existing`: a test already asserts the behavior. `partial`: a related test exists but misses the trigger or the oracle. `new`: nothing covers it. `blocked`: it needs a soak, hardware or another prerequisite, named in `notes`. `unmapped`: not yet reviewed. |
| `notes` | What the mapped tests cover and what is missing. |

## Checks by campaign

| Campaign | Subject | Cases | Existing | Partial | New | Blocked |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Q01 | Reporter accuracy and measurement integrity | 12 | 0 | 9 | 3 | 0 |
| Q02 | Strict local durability and WAL recovery | 12 | 0 | 11 | 1 | 0 |
| Q03 | 500 real sessions and display freshness | 12 | 0 | 6 | 6 | 0 |
| Q04 | Connect scheduling, settlement and fencing | 12 | 0 | 10 | 2 | 0 |
| Q05 | View batch protocol and cross-client reducers | 12 | 1 | 4 | 7 | 0 |
| Q06 | Commit wake and reader isolation | 12 | 0 | 9 | 3 | 0 |
| Q07 | Replication, promotion and bookmark recovery | 12 | 1 | 9 | 2 | 0 |
| Q08 | Multi-topic order and admission | 12 | 1 | 7 | 4 | 0 |
| Q09 | Shared-plan identity and authorization changes | 12 | 0 | 10 | 1 | 1 |
| Q10 | Replay, retention and endurance | 12 | 0 | 6 | 4 | 2 |
| Q11 | Transaction visibility and journal migration | 5 | 0 | 3 | 2 | 0 |
| Q12 | Named queues and exactly-once business effects | 5 | 0 | 3 | 2 | 0 |
| Q13 | RPC lifecycle and cancellation | 5 | 0 | 3 | 2 | 0 |
| Q14 | Live queries, indexes and historical reads | 5 | 0 | 5 | 0 | 0 |
| Q15 | Joins, aggregates and event time | 5 | 0 | 3 | 2 | 0 |
| Q16 | Wire codecs and transport parity | 5 | 0 | 5 | 0 | 0 |
| Q17 | SDK parity and reconnect lifecycle | 5 | 0 | 4 | 1 | 0 |
| Q18 | Connect codecs, schemas and persistent intent | 5 | 1 | 2 | 2 | 0 |
| Q19 | Consensus and membership model | 5 | 1 | 4 | 0 | 0 |
| Q20 | Linux shared-memory transport | 5 | 0 | 2 | 3 | 0 |
| Q21 | Browser, React and console worker | 5 | 0 | 3 | 1 | 1 |
| Q22 | Instrumentation and disabled feature cost | 5 | 1 | 1 | 3 | 0 |
| Q23 | Packaging, installation and toolchain matrix | 5 | 0 | 3 | 2 | 0 |
| Q24 | Agent traffic and sandboxed transforms | 5 | 0 | 4 | 1 | 0 |
| Q25 | Embedded engine and resource lifecycle | 5 | 1 | 0 | 4 | 0 |
| Q26 | Filter cost and reference matching | 5 | 0 | 3 | 2 | 0 |
| Total | | 200 | 7 | 129 | 60 | 4 |

## Checks by cadence

| Cadence | Cases | Existing | Partial | New | Blocked |
| --- | ---: | ---: | ---: | ---: | ---: |
| PR | 98 | 6 | 72 | 20 | 0 |
| Nightly | 78 | 1 | 50 | 27 | 0 |
| Release | 24 | 0 | 7 | 13 | 4 |

## Benchmark designs

| Designs | Existing | Partial | New | Blocked |
| ---: | ---: | ---: | ---: | ---: |
| 37 | 0 | 19 | 16 | 2 |

No existing harness runs a design as specified. Partial designs have a harness or recorded samples for part of the sweep.

## Blocked cases

| ID | Missing prerequisite |
| --- | --- |
| Q09-12 | 30-minute churn soak |
| Q10-11 | Wall-clock soak runs of 30 minutes and 8 hours |
| Q10-12 | A completed wall-clock endurance run |
| Q21-05 | 30-minute dashboard soak |
| Q05-B2 | The latest-state batch sender, which is not an active capability at `bed55bb` |
| Q10-B3 | Wall-clock runs of 1,800 s and 28,800 s |

## Updating the files

1. When a test is added or extended for a check, put its `path::name` in `mapped_tests` and set `status` from the definitions above.
2. Record the revision, command, result and evidence location in the original `state`, `owner` and `evidence_uri` columns when the check runs.
3. Keep `blocked` only while the prerequisite in `notes` is missing.
4. Recount the tables on this page from the CSV files after any change.
