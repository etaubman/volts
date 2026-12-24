//! In-process Wave 9 benches for instrument primitives.

use std::hint::black_box;
use std::time::Instant;

use super::burst_backpressure::BoundedBurstQueue;
use super::latency_budget::{bench_row, HotPathBenchRow, WAVE9_DETERMINISTIC_SEED};
use crate::fastpath::{FastRoute, FixedSchemaMessage};

pub const BUDGET_FAST_ROUTE_P99_US: u64 = 25;
pub const BUDGET_BURST_QUEUE_P99_US: u64 = 15;
pub const MIN_FAST_ROUTE_OPS: f64 = 50_000.0;

pub fn bench_fast_route(iterations: u64) -> HotPathBenchRow {
    let mut route = FastRoute::new(4_096);
    let mut samples = Vec::with_capacity(iterations as usize);
    let start = Instant::now();
    for i in 0..iterations {
        let msg = FixedSchemaMessage::encode(WAVE9_DETERMINISTIC_SEED.wrapping_add(i % 4_096));
        let t0 = Instant::now();
        black_box(route.route_one(&msg).ok());
        samples.push(t0.elapsed().as_nanos() as u64);
    }
    bench_row("fast_route_pool", iterations, start, samples)
}

pub fn bench_burst_queue(iterations: u64) -> HotPathBenchRow {
    let mut q = BoundedBurstQueue::with_capacity(256);
    let mut samples = Vec::with_capacity(iterations as usize);
    let start = Instant::now();
    for i in 0..iterations {
        let t0 = Instant::now();
        let _ = q.offer_drop_oldest(i);
        black_box(q.len());
        samples.push(t0.elapsed().as_nanos() as u64);
    }
    bench_row("burst_queue_offer", iterations, start, samples)
}

pub fn run_wave9_instrument_scorecard() -> Vec<HotPathBenchRow> {
    vec![bench_fast_route(20_000), bench_burst_queue(20_000)]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wave9::{assert_ops_floor, assert_p99_within, BurstOffer};

    #[test]
    fn burst_never_exceeds_capacity() {
        let mut q = BoundedBurstQueue::with_capacity(8);
        for i in 0..10_000u64 {
            match q.offer_drop_oldest(i) {
                BurstOffer::Accepted | BurstOffer::DroppedOldest => {}
                BurstOffer::RejectedFull => panic!("drop_oldest should not reject"),
            }
            assert!(q.len() <= q.capacity());
        }
    }

    #[test]
    fn instrument_wave9_budgets() {
        for row in run_wave9_instrument_scorecard() {
            match row.name {
                "fast_route_pool" => {
                    assert_p99_within(&row, BUDGET_FAST_ROUTE_P99_US);
                    assert_ops_floor(&row, MIN_FAST_ROUTE_OPS);
                }
                "burst_queue_offer" => assert_p99_within(&row, BUDGET_BURST_QUEUE_P99_US),
                _ => {}
            }
        }
    }
}
