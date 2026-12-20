//! Rust wire client — binary frame decode and golden parity (F5.2).

pub use volts_protocol::{
    decode_binary_frame, encode_binary_frame, golden_welcome_frame, BinaryError, CommandCode,
    DecodeOutcome, FrameHeader, HEADER_LEN,
};

pub fn decode_golden_payload() -> Result<serde_json::Value, BinaryError> {
    let frame = golden_welcome_frame();
    match decode_binary_frame(&frame) {
        DecodeOutcome::Complete(decoded) => {
            let v: serde_json::Value =
                serde_json::from_slice(&decoded.payload).map_err(|_| BinaryError::Overflow)?;
            Ok(v)
        }
        DecodeOutcome::Need(_) => Err(BinaryError::TooShort),
        DecodeOutcome::Error(e) => Err(e),
    }
}
