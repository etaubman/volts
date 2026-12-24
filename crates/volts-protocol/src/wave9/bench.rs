//! Allocation-conscious wire codec micro-benchmarks (Wave 9).

use std::hint::black_box;
use std::time::Instant;

use super::reusable_codec::ReusableFrameBuffer;
use crate::binary::CommandCode;
use volts_instrument::wave9::{assert_ops_floor, assert_p99_within, bench_row, HotPathBenchRow};

pub const BUDGET_BIN_REUSABLE_ENCODE_P99_US: u64 = 35;
pub const MIN_BIN_REUSABLE_ENCODE_OPS: f64 = 80_000.0;

pub fn bench_reusable_binary_encode(iterations: u64) -> HotPathBenchRow {
    let payload = br#"{"op":"PUBLISH","topic":"orders","rid":"w9"}"#;
    let mut buf = ReusableFrameBuffer::with_capacity(payload.len());
    let mut samples = Vec::with_capacity(iterations as usize);
    let start = Instant::now();
    for i in 0..iterations {
        let t0 = Instant::now();
        black_box(
            buf.encode_frame(CommandCode::Publish, 0, 1, 0, i, i, i, &[], payload)
                .unwrap(),
        );
        samples.push(t0.elapsed().as_nanos() as u64);
    }
    bench_row("bin_reusable_encode", iterations, start, samples)
}

pub fn assert_protocol_wave9_budget(row: &HotPathBenchRow) {
    assert_p99_within(row, BUDGET_BIN_REUSABLE_ENCODE_P99_US);
    assert_ops_floor(row, MIN_BIN_REUSABLE_ENCODE_OPS);
}
