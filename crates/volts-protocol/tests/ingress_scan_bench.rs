//! Paired ingress scanner micro-benchmarks; run with `cargo test -p volts-protocol ingress_scan_bench -- --ignored --nocapture`.

use std::hint::black_box;
use std::time::{Duration, Instant};

use volts_protocol::scan::{ingress_scan, ingress_scan_scalar, IngressScan, CHUNK_SCAN_MIN_LEN};

const WARMUP_ITERS: u32 = 500;
const BENCH_ITERS: u32 = 5_000;

#[derive(Debug, Clone, Copy)]
struct ScanBenchRow {
    label: &'static str,
    frame_bytes: usize,
    scalar_ns: f64,
    sized_ns: f64,
}

#[test]
#[ignore = "manual paired benchmark; see issue #15"]
fn ingress_scan_bench_report() {
    let rows = [
        bench_shape("small_ping", small_ping_frame()),
        bench_shape("string_4k", publish_string_frame(4 * 1024)),
        bench_shape("string_64k", publish_string_frame(64 * 1024)),
        bench_shape("nested_256", nested_object_frame(256)),
    ];
    eprintln!("chunk threshold = {CHUNK_SCAN_MIN_LEN} B");
    eprintln!("| shape | bytes | scalar | size-aware | delta |");
    eprintln!("|---|---:|---:|---:|---:|");
    for r in &rows {
        let delta = (r.sized_ns / r.scalar_ns - 1.0) * 100.0;
        eprintln!(
            "| {} | {} | {:.0} | {:.0} | {:+.1}% |",
            r.label, r.frame_bytes, r.scalar_ns, r.sized_ns, delta
        );
    }
}

fn bench_shape(label: &'static str, text: String) -> ScanBenchRow {
    let frame_bytes = text.len();
    for _ in 0..WARMUP_ITERS {
        black_box(ingress_scan_scalar(&text));
        black_box(ingress_scan(&text));
    }
    ScanBenchRow {
        label,
        frame_bytes,
        scalar_ns: median_ns(BENCH_ITERS, ingress_scan_scalar, &text),
        sized_ns: median_ns(BENCH_ITERS, ingress_scan, &text),
    }
}

fn median_ns(iterations: u32, f: fn(&str) -> IngressScan, text: &str) -> f64 {
    let mut samples: Vec<Duration> = (0..iterations)
        .map(|_| {
            let t0 = Instant::now();
            black_box(f(text));
            t0.elapsed()
        })
        .collect();
    samples.sort();
    samples[(iterations as usize) / 2].as_nanos() as f64
}

fn small_ping_frame() -> String {
    r#"{"op":"PING","rid":"bench"}"#.into()
}

fn publish_string_frame(n: usize) -> String {
    let payload = "a".repeat(n);
    format!(
        r#"{{"op":"PUBLISH","rid":"r","topic":"t","key":"k","data":{}}}"#,
        serde_json::to_string(&payload).unwrap()
    )
}

fn nested_object_frame(layers: usize) -> String {
    let mut s = String::from(r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","data":{"l":[""#);
    for _ in 0..layers {
        s.push_str(r#"{"c":["#);
    }
    s.push_str("null");
    for _ in 0..layers {
        s.push_str("]}");
    }
    s.push_str("]}}");
    s
}
