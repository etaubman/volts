//! Wave 9 protocol hot-path regression tests.

use volts_protocol::wave9::{
    assert_protocol_wave9_budget, bench_reusable_binary_encode, FastBookmark, ReusableFrameBuffer,
};
use volts_protocol::{decode_binary_frame, encode_binary_frame, CommandCode, DecodeOutcome};

const ITERS: u64 = 12_000;

#[test]
fn wave9_reusable_binary_encode_budget() {
    let row = bench_reusable_binary_encode(ITERS);
    eprintln!(
        "wave9 bin reusable: {} ops/sec p50={}µs p99={}µs",
        row.ops_per_sec.round() as u64,
        row.per_op_us.p50_us,
        row.per_op_us.p99_us
    );
    assert_protocol_wave9_budget(&row);
}

#[test]
fn wave9_borrowed_parse_matches_encode() {
    let payload = br#"{"op":"PUBLISH"}"#;
    let owned =
        encode_binary_frame(CommandCode::Publish, 0, 1, 0, 9, 8, 7, &[], payload).expect("encode");
    let mut buf = ReusableFrameBuffer::with_capacity(payload.len());
    buf.encode_frame(CommandCode::Publish, 0, 1, 0, 9, 8, 7, &[], payload)
        .unwrap();
    assert_eq!(buf.as_slice(), owned.as_slice());
    let borrowed = volts_protocol::wave9::parse_borrowed(buf.as_slice()).unwrap();
    assert_eq!(borrowed.payload, payload);
    match decode_binary_frame(buf.as_slice()) {
        DecodeOutcome::Complete(frame) => assert_eq!(frame.payload, payload),
        other => panic!("unexpected decode {other:?}"),
    }
}

#[test]
fn wave9_fast_bookmark_offsets() {
    assert_eq!(
        FastBookmark::parse_ascii("EPOCH").unwrap().replay_start(99),
        0
    );
    assert_eq!(
        FastBookmark::parse_ascii("NOW").unwrap().replay_start(99),
        99
    );
    assert_eq!(
        FastBookmark::parse_ascii("42").unwrap().replay_start(99),
        42
    );
}
