//! Frozen v1 JSON-over-WebSocket limits and parsing (see `spec/v1/`).
//!
//! ## Wave 8 safety invariants
//!
//! - Decoders must never panic on arbitrary bytes; oversize frames fail closed.
//! - Nesting depth and payload caps are enforced before JSON allocation (`ProtocolLimits`).
//! - Fuzz-style tests live in the `wave8_fuzz` module (compiled under `cfg(test)`).

mod binary;
mod limits;
mod message;
mod profiles;
pub mod wave9;

#[cfg(test)]
mod wave8_fuzz;

pub use binary::{
    decode_frame as decode_binary_frame, encode_frame as encode_binary_frame, golden_welcome_frame,
    BinaryError, CommandCode, DecodeOutcome, ExtensionField, FrameHeader, BINARY_SUBPROTOCOL,
    HEADER_LEN,
};
pub use limits::{Limits, ProtocolLimits, DEFAULT_LIMITS};
pub use message::{
    decode_frame, decode_message, encode_frame, parse_command, parse_command_owned, Command,
    Decoded, FrameError, PublishFrame, WireMessage,
};

pub use profiles::{
    negotiate, CapabilityMatrix, CompatibilityProfile, NegotiationError, NegotiationRequest,
    NegotiationResult, OrderingProfile,
};

pub const SUBPROTOCOL: &str = "flux.json.v1";
pub const WS_PATH: &str = "/v1/ws";
