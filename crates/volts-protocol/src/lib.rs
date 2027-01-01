//! Volts v1 JSON messages and binary framing. The wire contracts live in `spec/v1/`.
//!
//! A live JSON WebSocket session uses [`SUBPROTOCOL`] at [`WS_PATH`]. For one
//! complete text message, [`decode_frame`] checks the frame size, UTF-8,
//! bracket depth and a string `op`. [`parse_command_owned`] then decodes the
//! fields of a supported command. Session policy, payload size and batch
//! admission belong to the caller. [`decode_message`] combines the common
//! publish path with a fallback to the same JSON representation.
//!
//! ```
//! use volts_protocol::{decode_frame, parse_command_owned, Command, ProtocolLimits};
//!
//! let bytes = br#"{"op":"PING","rid":"health"}"#;
//! let frame = decode_frame(&ProtocolLimits::default(), bytes)?;
//! let command = parse_command_owned(frame)?;
//! assert!(matches!(command, Command::Ping { rid } if rid == "health"));
//! # Ok::<(), volts_protocol::FrameError>(())
//! ```
//!
//! For binary data, [`decode_binary_frame`] distinguishes an incomplete
//! prefix from a malformed frame. Its length field includes the header,
//! extension block and payload. Apply a transport budget before buffering
//! a peer's declared length.

mod binary;
mod limits;
mod message;
pub mod native;
mod profiles;
pub mod sbe_fixed;
pub mod scan;
pub mod wave9;

#[cfg(test)]
mod wave8_fuzz;

pub use binary::{
    decode_bounded as decode_binary_frame_bounded, decode_frame as decode_binary_frame,
    encode_frame as encode_binary_frame, golden_welcome_frame, BinaryError, CommandCode,
    DecodeOutcome, ExtensionField, FrameHeader, BINARY_SUBPROTOCOL, HEADER_LEN,
};
pub use limits::{Limits, ProtocolLimits, DEFAULT_LIMITS};
pub use message::{
    decode_frame, decode_message, encode_frame, parse_base_version, parse_command,
    parse_command_owned, parse_expected_version, Command, Decoded, FrameError, PublishFrame,
    ScannedText, WireMessage,
};

pub use profiles::{
    negotiate, CapabilityMatrix, CompatibilityProfile, NegotiationError, NegotiationRequest,
    NegotiationResult, OrderingProfile,
};

/// Frozen JSON WebSocket subprotocol offered during the HTTP upgrade.
pub const SUBPROTOCOL: &str = "flux.json.v1";
/// Client WebSocket endpoint on the broker's data listener.
pub const WS_PATH: &str = "/v1/ws";
