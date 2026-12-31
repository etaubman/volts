# Developer experience checklist

The kit lists 32 work packages. The [acceptance table](dx-acceptance.md) tracks 107 of 112 behavioral cases verified locally. A row closes after the implementation, documentation, acceptance cases and required load and recovery evidence all pass. The current local runs cover a subset of those checks. The [client guide](developer-experience.md) describes the usable interfaces and [wire reference](../spec/dx/README.md) lists negotiated commands.

| ID | Checklist | Evidence in this checkout | Open acceptance work |
|---|---|---|---|
| F00 | [ ] Registry and receipts | [Negotiation](../crates/volts-broker/src/server/dx/mod.rs), [receipt levels](RECEIPT_LEVELS.md) | [Local receipt watermarks](../crates/volts-broker/tests/dx_integration.rs) verified. Replicated floors, failover and paired baselines are open |
| S01 | [ ] Typed facades | [Live client matrix](../scripts/test-dx.py) | Shared outcomes, guarantee and capability coverage |
| S02 | [ ] Managed state | [TypeScript collections](../clients/typescript/src/dx.ts) | Durable checkpoints, repair and failover across SDKs |
| S03 | [ ] Rust | [Typed topic](../crates/volts-client/src/dx.rs), broker integration | Bounded query delivery and retry across leader epochs passed. Recovery and feature parity remain open |
| S04 | [ ] TypeScript | [Live test](../clients/typescript/dx-live.mjs) | Long-running browser heap and reconnect measurements |
| S05 | [ ] Python | [Topic and page API](../clients/python/volts_client/dx.py) | Concurrent snapshots, cancellation and reconnect passed. Managed state parity remains open |
| S06 | [ ] Java | [Typed topics](../clients/java/src/volts/client/Topic.java) | Flow demand and renegotiation passed. Generated codec matrix remains open |
| S07 | [ ] C# | [Live test](../clients/csharp/Volts.Tests/DxLiveTest.cs) | Linux .NET 8 SDK build, cancellation and endpoint fallback passed. Platform recovery matrix remains open |
| S08 | [ ] C and C++ | [C](../clients/c/dx_live.c) and [C++](../clients/cpp/dx_live.cpp) live examples | Linux ABI and sanitized move ownership passed. Platform and allocation pressure matrix remains open |
| S09 | [ ] Go | [Module](../clients/go) and live session | Go race detector and live reconnect passed. Distribution path and platform coverage remain open |
| S10 | [ ] React | [Provider, query, record and viewport hooks](../clients/react/src/index.ts), 100 StrictMode reconnect cycles and [100,000 committed diffs](../clients/typescript/src/query_store.test.ts) | Recovery, render budgets and complete hook coverage |
| S11 | [ ] Grids | [TanStack and AG Grid adapters](../clients/typescript/src/grid.ts), coalesced moves | [Keyboard focus, scroll and reconnect](../clients/react/test/browser.mjs) passed in Chrome. Grid product matrix and performance remain open |
| T01 | [ ] Schema generation | [Broker registration](../crates/volts-broker/src/manifest.rs), [operator workflow](developer-experience.md#declare-an-order-schema), [eight binding checks](../scripts/test_dx_schema.py) | Cross-platform regeneration in CI, migration and index rebuild drill |
| T02 | [ ] CLI and onboarding | [Local workflow](developer-experience.md#application-cli) and [four live tests](../scripts/test_dx_cli.py) | Scenario commands and clean machine timing |
| T03 | [ ] Local test toolkit | [Owned Python broker](../clients/python/volts_client/testkit.py), parallel starts, lost acknowledgements and WAL recovery | Cross-runtime fixtures and fault coverage |
| T04 | [ ] Packaging | [Isolated npm and Python installs](developer-experience.md#test-private-packages) passed on Windows and Linux. [Rust, Go, C, C++, CLI, Java and .NET](developer-experience.md#install-the-other-sdks-on-linux) passed on Linux | Publisher signatures, dependency inventories beyond npm and Python, approved distribution and remaining platform coverage |
| P500 | [ ] 500 users | Workload specified in the kit | [Desk workload](../scripts/dx_desk_load.py) reached 500 sockets. Full rates, application rendering and sustained recovery remain open |
| B01 | [ ] Reads | Ordered batch, missing rows and minimum position | Policy, scale and contention matrix |
| B02 | [ ] Queries | Typed SQL, bound plans, cursor ownership, 100 seeded top-K permutations | Scale and mixed-load contention |
| B03 | [ ] Aggregates | [Retry and group replay](../crates/volts-broker/tests/dx_integration.rs), HAVING and exact arithmetic | Overflow, restart, oracle and mixed load |
| B04 | [ ] Managed live queries | Snapshot barrier, ranked top two, filter transitions | Automatic reconnect across all bindings and sustained update rates |
| B05 | [ ] Viewports | Revisioned changes and moves | Sustained scroll, reconnect and large source budgets |
| B06 | [ ] Diffs | [Compact rank moves](../clients/typescript/src/query_store.test.ts), 100-step oracle and gap detection | Overload and slow subscriber load |
| B07 | [ ] Joins | [Reference update propagation](../crates/volts-broker/src/server/dx/derived.rs) | Wider fanout, recovery and policy matrix |
| B08 | [ ] Windows | Half-open buckets, replay and watermark | Durable recovery and late-event matrix |
| B09 | [ ] Transactions | [Standalone transaction journal](adr/0006-transaction-journal.md), [owner commit](../crates/volts-broker/src/engine/transaction.rs) and [staged feed](../clients/typescript/src/transaction.test.ts) | Checkpoint transfer, promotion, restart and legacy refusal passed. Sustained write and fault measurements remain open |
| B10 | [ ] History | Offset replay, deletes and stable pages | Checkpoint and journal recovery passed. A persistent timestamp index and compaction load remain open |
| B11 | [ ] Diagnostics | Owner-key, indexed and scan explain, deadlines and cancellation | Operator controls and cancellation load |
| B12 | [ ] Indexes | [Catalog and ordered lookup](../crates/volts-broker/src/server/dx/index.rs), 1,000 mutations checked against scans | Journal rebuild and pinned retirement verified. Allocation measurements and paired runs remain open |
| B13 | [ ] Change streams | [Reader-owned before images](../crates/volts-broker/src/server/dx/live.rs) | Raw performance and retention pressure |
| B14 | [ ] Request and reply | [Broker router](../crates/volts-broker/src/server/dx/rpc.rs), [128 interleaved calls and 32 simultaneous cancellation races](../crates/volts-broker/tests/dx_integration.rs) | Mixed load, recovery and SDK handler matrix |
| B15 | [ ] Leased queues | [Standalone owner](../crates/volts-broker/src/named_queues.rs), [six live contracts](../scripts/test_dx_queues.py), [queue measurements](developer-experience.md#queue-measurements) | Replicated handoff and mixed market-data traffic |

## Qualification handoff

**107 of 112 acceptance cases have local evidence.** The five open cases are [F00-3 and B13-6](dx-local-screen.md#five-paired-rounds) for performance, [P500-1 and P500-2](dx-local-screen.md#desk-screen) for desk traffic, and T04-1 for packaged client installs, signatures and the software bill of materials. See the [measurement record](dx-local-screen.md) for failed trials and commands. The binding tests run from this checkout. Publication and distribution qualification remain open.

## Reproducible checks

Run the [broker integration cases](../crates/volts-broker/tests/dx_integration.rs) with `cargo test --locked -p volts-broker --test dx_integration`. The local integration run passed 51 cases including query diagnostics, access restrictions and live recovery. The [SDK procedure](developer-experience.md#reproduce-the-checks) passed live reads for Rust, TypeScript, Python, Java, C#, C, C++ and Go. The TypeScript package passed 84 unit tests. Nine React cases cover a 100,000-event burst, pending writes, reconnects and single-step replay. The Python suite passed 37 session tests and [eleven process lifecycle cases](../scripts/test_dx_testkit.py). Different languages exercise different operations.

The Linux workspace passed 1,305 tests with 11 ignored before the final replica changes. Rustfmt and workspace Clippy with warnings denied passed on the review branch. The final targeted runs passed 51 broker integration tests, 12 Rust session tests and 79 storage unit tests, with one storage test ignored. The five-test replication suite passed, including checkpoint transfer, promotion, receipt replay and restart. A separate broker rerun passed all 470 enabled library cases with six threads. Query reset and recovery have since passed targeted Windows checks. On Windows the viewport suite passed all four tests after the burst publisher began reading acknowledgements concurrently. All five replica confirmation tests passed in a serial rerun. The Wasmtime fuel test still aborts on Windows and affects the sandbox verification target. That test passed under Linux. The mixed-load, recovery and 24-hour gates remain open.
