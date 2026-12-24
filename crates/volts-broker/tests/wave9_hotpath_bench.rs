//! Wave 9 broker fast-path micro-benchmarks.

use volts_broker::fastpath::{
    assert_broker_wave9_budget, bench_fanout_coalesce, bench_subscription_router_candidates,
    bench_topic_shard_lookup,
};

const ITERS: u64 = 15_000;

#[test]
fn wave9_broker_hotpath_budgets() {
    for row in [
        bench_subscription_router_candidates(ITERS),
        bench_fanout_coalesce(ITERS),
        bench_topic_shard_lookup(ITERS),
    ] {
        eprintln!(
            "wave9 broker {}: {} ops/sec p50={}µs p99={}µs",
            row.name,
            row.ops_per_sec.round() as u64,
            row.per_op_us.p50_us,
            row.per_op_us.p99_us
        );
        assert_broker_wave9_budget(&row);
    }
}
