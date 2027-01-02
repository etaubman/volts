# Changelog

Release notes for each tag are in [`docs/releases/`](docs/releases/).

## v0.3.0 (2027-01-02)

See [docs/releases/v0.3.0.md](docs/releases/v0.3.0.md).

- Opt-in SBE and Protobuf codecs for the standalone broker (#552). JSON remains the default, and the codecs stay disabled unless built with `native-codecs` and enabled with the codec flags.
- Console: subscription replacements and refusals keep the working view (#556), live filter preview before apply (#557), pin and compare two observed versions (#558), recipe checks (#559), `volts watch --stream` JSONL output (#560), TypeScript and Python starter exports (#561), schema review (#562), symbol lists (#563), declared-schema inspection (#564), tape truncation warning (#566) and console qualification tests (#567).
- SDKs: shared live JSON conformance suite for eight SDKs (#583, #598), and streaming session entry points for Python, Java, .NET, Go, C, C++, and React (#584, #586, #588, #590, #592, #593, #595). Local package builds are compared by SHA-256; nothing is published.
- Durability and storage qualification: evicted and duplicate partition retries no longer acknowledge unsynced WAL or bypass a failed sync (#596, #579); WAL rollover directory sync and compaction-barrier fencing (#589, #597); recovered watermark file barriers (#601); Windows native torn-tail repair (#581); recovery qualification matrix (#585); isolated bookmark recovery drills (#612); frozen baseline and compile-time route counters (#577); offline restore drill (#591); per-writer journal fault injection for tests (#621).
- Desk display measurement (Q01): opt-in `--measure` drivers and a desktop campaign with live CI check (#553). No throughput claim.
- Q-campaign PR, nightly and release controls for strict receipts, transactions, trace and idle sessions, desk recovery and backlog wakes (#582, #587, #599, #602, #603, #606, #607, #608, #609, #611, #613, #614, #616, #617, #619), plus Q03 desk live-freshness PR controls (#604). No threshold was relaxed.
- Connect: offline route plan inspection with `volts-connect inspect` and an opt-in console panel (#565); authenticated operations with durable command replay (#569); byte scheduling and ownership fencing (#568); reference bridge verification in standalone `connect/` tooling (#571, hour-long soak still open); cut-pinned Arrow and Parquet transfers (#572); fenced gRPC worker sessions with Java recovery exercise (#573). No broker default changes.
- CI and test reliability: hosted runners for `frontend` and `rust-lint` (#622), nightly flake-rate measurement (#570), and fixes for intermittent failures in listener ports, loopback isolation, the compiler cache, the Python testkit, the ramp delivery check, native trace heartbeats, the WASM guest timeout and bootstrap sampling (#580, #610, #618, #605, #575, #615, #578, #576). SDK durable queue timing in CI (#600). No threshold was relaxed.
- Broker: serialized service snapshots during SIGTERM (#574).
- Docs: What's new pointed at v0.2.0 (#550); Use cases cards list example deployments (#551).
- The default JSON wire protocol is unchanged; native SBE and Protobuf codecs (#552) are opt-in and off by default. No default changes.

## v0.2.0 (2027-01-01)

See [docs/releases/v0.2.0.md](docs/releases/v0.2.0.md).

- Opt-in Desk Performance switches, all off by default. `--dx-commit-wake` moves ordinary `SUBSCRIBE_QUERY` and `SUBSCRIBE_CHANGES` workers from the 20 ms poll to a commit signal.
- `--multi-topic-publish` stages eligible volatile publishes by topic (P04, #297); dispatch is still serial and no throughput benefit is claimed.
- Track D P15 (#292) adds a shared ranked evaluator as a shadow oracle; private evaluators stay authoritative.
- `--dx-view-batches`, `--dx-share-plans` and `--dx-plan-shadow` are reserved or diagnostics-only in this revision.
- VOLTS Connect F00–F06 in a separate `connect/` workspace. No external adapter ships.
- Track B with `--dx-commit-wake`: on an i9-13900KF, sparse p99 97.7% lower (20.492 to 0.466 ms) and mixed p99 0.016× control; on a 4-CPU cloud guest, sparse p99 86.7% lower. Descriptive only, 40 samples per arm per round. Backlog drain and missed last write PASS. Changed-row display p99 fails in both arms; see known issues. Baseline rate gates fail; pooled p99, reader age, repair and drain are not yet measured.
- `scripts/paired-bench.mjs` reports separate validity, correctness, load and latency verdicts and can rescore saved results (Q01, #310).
- No default changes.

## v0.1.4

See [docs/releases/v0.1.4.md](docs/releases/v0.1.4.md).
