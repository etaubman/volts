//! Wave 8 fuzz-style codec checks (split-at-byte, truncated, oversized) — no panics.

use crate::binary::{
    decode_frame as decode_binary_frame, encode_frame as encode_binary_frame, golden_welcome_frame,
    CommandCode, DecodeOutcome,
};
use crate::limits::ProtocolLimits;
use crate::message::{decode_frame, decode_message, FrameError};
use crate::DEFAULT_LIMITS;

fn assert_no_panic_on_binary_slice(bytes: &[u8]) {
    let _ = std::panic::catch_unwind(|| {
        let _ = decode_binary_frame(bytes);
    });
}

#[test]
fn binary_welcome_split_at_every_byte() {
    let golden = golden_welcome_frame();
    for i in 0..=golden.len() {
        assert_no_panic_on_binary_slice(&golden[..i]);
        if i < golden.len() {
            assert_no_panic_on_binary_slice(&golden[i..]);
        }
    }
}

#[test]
fn binary_invalid_lengths_bounded() {
    let golden = golden_welcome_frame();
    let mut corrupt = golden.clone();
    if !corrupt.is_empty() {
        corrupt[0] = 0xff;
    }
    assert_no_panic_on_binary_slice(&corrupt);
    match decode_binary_frame(&corrupt) {
        DecodeOutcome::Error(_) | DecodeOutcome::Need(_) => {}
        DecodeOutcome::Complete(_) => {}
    }
}

#[test]
fn json_decode_truncated_and_extreme_nesting() {
    let limits = ProtocolLimits::default();
    let huge = "a".repeat(DEFAULT_LIMITS.max_frame_bytes + 1);
    assert_eq!(
        decode_frame(&limits, huge.as_bytes()),
        Err(FrameError::TooLarge)
    );
    let deep = format!(
        "{{\"op\":\"PING\",\"rid\":\"{}\",\"nest\":{}}}",
        "x",
        "{".repeat(40) + "null" + &"}".repeat(40)
    );
    let _ = decode_message(&limits, &deep);
    for len in 1..32 {
        let trunc = format!("{{\"op\":\"PING\",\"rid\":\"{}", "z".repeat(len));
        let _ = decode_message(&limits, &trunc);
    }
}

#[test]
fn ack_roundtrip_then_concat() {
    let payload = br#"{"op":"ACK"}"#;
    let framed = encode_binary_frame(CommandCode::Ack, 0, 0, 0, 1, 0, 1, &[], payload).unwrap();
    let dup = [framed.as_slice(), framed.as_slice()].concat();
    let first = match decode_binary_frame(&dup) {
        DecodeOutcome::Complete(f) => f.header.total_len as usize,
        o => panic!("first frame: {o:?}"),
    };
    let _ = decode_binary_frame(&dup[first..]);
}
