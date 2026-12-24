//! Agent-bus dispatch Wave 9 benchmarks.

use std::hint::black_box;
use std::time::Instant;

use volts_instrument::wave9::{assert_ops_floor, assert_p99_within, bench_row, HotPathBenchRow};

use super::dispatch_scratch::AgentDispatchScratch;
use crate::bus_schema::{AgentEnvelope, AgentHeaders, AgentMessageKind, HeartbeatBody};

pub const BUDGET_AGENT_DISPATCH_P99_US: u64 = 120;
pub const MIN_AGENT_DISPATCH_OPS: f64 = 25_000.0;

pub fn bench_agent_dispatch_scratch(iterations: u64) -> HotPathBenchRow {
    let mut scratch = AgentDispatchScratch::with_capacity(512);
    let headers = AgentHeaders {
        agent_id: "fleet-1".into(),
        correlation_id: "corr".into(),
        emitted_at_ms: 1,
        ..Default::default()
    };
    let body = HeartbeatBody {
        status: "ok".into(),
        detail: None,
    };
    let envelope = AgentEnvelope::new(
        AgentMessageKind::Heartbeat,
        headers,
        "agent:heartbeat:fleet-1:w9".into(),
        body,
    );
    let mut samples = Vec::with_capacity(iterations as usize);
    let start = Instant::now();
    for _ in 0..iterations {
        let t0 = Instant::now();
        black_box(scratch.encode_envelope(&envelope).unwrap());
        samples.push(t0.elapsed().as_nanos() as u64);
    }
    bench_row("agent_bus_dispatch", iterations, start, samples)
}

pub fn assert_agent_wave9_budget(row: &HotPathBenchRow) {
    assert_p99_within(row, BUDGET_AGENT_DISPATCH_P99_US);
    assert_ops_floor(row, MIN_AGENT_DISPATCH_OPS);
}
