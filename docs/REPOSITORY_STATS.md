# Repository statistics

Pinned for the public guide and roadmap copy. Regenerate after large benchmark or qualification changes.

| Metric | Value | How to reproduce |
| --- | --- | --- |
| Git revision | `a0301e5` | `git rev-parse --short HEAD` on `main` |
| Rust toolchain | 1.88.0 | `rust-toolchain.toml` |
| Workspace `cargo test` cases | 1,227 passed | `cargo test --workspace --locked` from the repository root |
| Roadmap Python checks | 15 passed | `python3 -B -m unittest discover -s scripts -p 'test_roadmap*.py' -v` |
| Latest WSL2 scorecard | 7/7 Next, 4/5 Stretch | [docs/operations/wsl2-performance.md](operations/wsl2-performance.md) |

Website hero metrics (30 Dec 2026) use the paced **200k writes/s · ten readers** trial: **200,000** scheduled writes/s, **2,000,000** deliveries/s, **256 µs** median p99. The archived in-flight window sweep (23 Dec 2026, build `f320d36d`) remains under [#performance](https://volts.ethantaubman.com/#performance).