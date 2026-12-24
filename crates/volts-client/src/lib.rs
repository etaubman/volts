//! Rust wire client — binary frame decode and golden parity (F5.2), plus a failover-aware
//! WebSocket session ([`failover::FailoverClient`]).

pub mod failover;

pub use failover::PublishAck;

pub use volts_protocol::{
    decode_binary_frame, encode_binary_frame, golden_welcome_frame, BinaryError, CommandCode,
    DecodeOutcome, FrameHeader, HEADER_LEN,
};

/// Decode the golden binary welcome payload bundled with the crate (parity gate `V15`).
///
/// # Examples
///
/// ```
/// use volts_client::decode_golden_payload;
/// let json = decode_golden_payload().expect("golden frame");
/// assert!(json.is_object());
/// ```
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
