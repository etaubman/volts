//! Wave 9 agent-bus dispatch benchmarks.

use volts_agent::wave9::{assert_agent_wave9_budget, bench_agent_dispatch_scratch};

const ITERS: u64 = 12_000;

#[test]
fn wave9_agent_bus_dispatch_budget() {
    let row = bench_agent_dispatch_scratch(ITERS);
    eprintln!(
        "wave9 agent dispatch: {} ops/sec p50={}µs p99={}µs",
        row.ops_per_sec.round() as u64,
        row.per_op_us.p50_us,
        row.per_op_us.p99_us
    );
    assert_agent_wave9_budget(&row);
}
