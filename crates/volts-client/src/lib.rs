//! Volts client for Rust.
//!
//! Use [`failover::FailoverClient`] for a JSON WebSocket session with bookmark
//! replay and publisher receipts. The binary codec exports work independently
//! on byte buffers and require neither a connection nor a Tokio runtime.

pub mod dx;
pub mod failover;
pub mod native;

pub use failover::PublishAck;

pub use volts_protocol::{
    decode_binary_frame, encode_binary_frame, golden_welcome_frame, BinaryError, CommandCode,
    DecodeOutcome, FrameHeader, HEADER_LEN,
};

/// Decode the bundled binary `WELCOME` fixture into a JSON document.
///
/// This exercises the same frame decoder used for external buffers. For a
/// stream, call [`decode_binary_frame`] directly so [`DecodeOutcome::Need`]
/// can tell the caller when to supply more bytes.
///
/// # Examples
///
/// ```
/// use volts_client::decode_golden_payload;
/// let json = decode_golden_payload().expect("golden frame");
/// assert!(json.is_object());
/// ```
pub fn decode_golden_payload() -> Result<serde_json::Value, BinaryError> {
    decode_payload(&golden_welcome_frame())
}

fn decode_payload(frame: &[u8]) -> Result<serde_json::Value, BinaryError> {
    match decode_binary_frame(frame) {
        DecodeOutcome::Complete(decoded) => {
            serde_json::from_slice(&decoded.payload).map_err(|_| BinaryError::Overflow)
        }
        DecodeOutcome::Need(_) => Err(BinaryError::TooShort),
        DecodeOutcome::Error(e) => Err(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn damaged_payloads_preserve_binary_errors_and_reject_invalid_json() {
        let mut frame = golden_welcome_frame();
        let end = frame.len() - 1;
        assert_eq!(decode_payload(&frame[..end]), Err(BinaryError::TooShort));
        frame[end] = 0xff;
        assert!(decode_payload(&frame).is_err());
        frame[5] = 0xff;
        assert_eq!(decode_payload(&frame), Err(BinaryError::UnknownCommand));
    }
}
