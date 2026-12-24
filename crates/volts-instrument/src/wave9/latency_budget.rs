//! Wave 9 latency budgets and deterministic micro-benchmark helpers.

use serde::{Deserialize, Serialize};
use std::time::Instant;

/// Fixed seed so CI and local runs use the same workload shape.
pub const WAVE9_DETERMINISTIC_SEED: u64 = 9_032_145_678;

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct LatencyPercentiles {
    pub p50_us: u64,
    pub p95_us: u64,
    pub p99_us: u64,
    pub p999_us: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct HotPathBenchRow {
    pub name: &'static str,
    pub iterations: u64,
    pub total_us: u64,
    pub ops_per_sec: f64,
    pub per_op_us: LatencyPercentiles,
}

#[derive(Debug, Clone, Serialize)]
pub struct Wave9Scorecard {
    pub rows: Vec<HotPathBenchRow>,
    pub all_within_budget: bool,
}

pub fn percentiles_us(samples_ns: &mut [u64]) -> LatencyPercentiles {
    if samples_ns.is_empty() {
        return LatencyPercentiles {
            p50_us: 0,
            p95_us: 0,
            p99_us: 0,
            p999_us: 0,
        };
    }
    samples_ns.sort_unstable();
    let p = |pct: f64| -> u64 {
        let idx = ((samples_ns.len() as f64 - 1.0) * pct).round() as usize;
        samples_ns[idx] / 1_000
    };
    LatencyPercentiles {
        p50_us: p(0.50),
        p95_us: p(0.95),
        p99_us: p(0.99),
        p999_us: p(0.999),
    }
}

pub fn bench_row(
    name: &'static str,
    iterations: u64,
    start: Instant,
    mut samples_ns: Vec<u64>,
) -> HotPathBenchRow {
    let total_us = start.elapsed().as_micros() as u64;
    let ops_per_sec = if total_us > 0 {
        iterations as f64 / (total_us as f64 / 1_000_000.0)
    } else {
        0.0
    };
    HotPathBenchRow {
        name,
        iterations,
        total_us,
        ops_per_sec,
        per_op_us: percentiles_us(&mut samples_ns),
    }
}

/// Generous ceilings for `debug` builds where CPU contention inflates tails.
pub fn budget_p99_us(strict_us: u64) -> u64 {
    if cfg!(debug_assertions) {
        strict_us.saturating_mul(40).max(strict_us + 50_000)
    } else {
        strict_us
    }
}

pub fn assert_p99_within(row: &HotPathBenchRow, strict_budget_p99_us: u64) {
    let budget = budget_p99_us(strict_budget_p99_us);
    assert!(
        row.per_op_us.p99_us <= budget,
        "{} p99 {} µs exceeds budget {} µs (strict {})",
        row.name,
        row.per_op_us.p99_us,
        budget,
        strict_budget_p99_us
    );
}

pub fn assert_ops_floor(row: &HotPathBenchRow, min_ops_per_sec: f64) {
    let floor = if cfg!(debug_assertions) {
        min_ops_per_sec * 0.05
    } else {
        min_ops_per_sec
    };
    assert!(
        row.ops_per_sec >= floor,
        "{} throughput {} ops/s below floor {} (strict {})",
        row.name,
        row.ops_per_sec,
        floor,
        min_ops_per_sec
    );
}
