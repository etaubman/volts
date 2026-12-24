//! Wave 9 hot-path telemetry, latency budgets, and burst backpressure helpers.

mod bench;
mod burst_backpressure;
mod hotpath_histogram;
mod latency_budget;

pub use bench::{
    bench_burst_queue, bench_fast_route, run_wave9_instrument_scorecard, BUDGET_BURST_QUEUE_P99_US,
    BUDGET_FAST_ROUTE_P99_US, MIN_FAST_ROUTE_OPS,
};
pub use burst_backpressure::{verify_bounded_burst, BoundedBurstQueue, BurstOffer};
pub use hotpath_histogram::{
    HotPathStage, HotPathTelemetry, HotPathTelemetryBuilder, StageRecorder,
};
pub use latency_budget::{
    assert_ops_floor, assert_p99_within, bench_row, budget_p99_us, percentiles_us, HotPathBenchRow,
    LatencyPercentiles, Wave9Scorecard, WAVE9_DETERMINISTIC_SEED,
};
