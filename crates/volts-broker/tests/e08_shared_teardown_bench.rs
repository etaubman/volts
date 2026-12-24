//! Isolated E08 shared-predicate teardown benchmarks (issue #6).
//!
//! Release run with scorecard output:
//! `cargo test -p volts-broker --test e08_shared_teardown_bench --release -- --nocapture`

use volts_broker::fastpath::{
    bench_shared_subscription_remove, bench_subscription_router_candidates,
};
use volts_instrument::wave9::HotPathBenchRow;

const PAIRS: usize = 10;

fn mean_ms(row: &HotPathBenchRow) -> f64 {
    row.total_us as f64 / 1_000.0
}

#[test]
fn e08_shared_subscription_remove_scorecard() {
    if std::env::var("VOLTS_SKIP_SLOW").is_ok() {
        return;
    }
    for count in [1_000, 5_000, 20_000] {
        let mut totals_ms = Vec::with_capacity(PAIRS);
        for pair in 0..PAIRS {
            let row = bench_shared_subscription_remove(count, u32::from(pair == 0));
            totals_ms.push(mean_ms(&row));
            eprintln!(
                "{name} pair={pair} total_ms={:.3} p99_us={}",
                row.total_us as f64 / 1_000.0,
                row.per_op_us.p99_us,
                name = row.name
            );
        }
        let mean = totals_ms.iter().sum::<f64>() / totals_ms.len() as f64;
        eprintln!("{} mean_total_ms={mean:.3} (n={PAIRS})", row_name(count));
    }
}

fn row_name(count: usize) -> &'static str {
    match count {
        1_000 => "remove_1000",
        5_000 => "remove_5000",
        20_000 => "remove_20000",
        _ => "remove_shared",
    }
}

#[test]
fn e08_ordinary_router_candidates_unchanged() {
    let row = bench_subscription_router_candidates(5_000);
    eprintln!(
        "{} ops_per_sec={:.0} p99_us={}",
        row.name, row.ops_per_sec, row.per_op_us.p99_us
    );
    assert!(row.ops_per_sec > 1_000.0, "router candidate path regressed");
}
