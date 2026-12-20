//! Frozen v1 JSON-over-WebSocket limits and parsing (see `spec/v1/`).

mod binary;
mod limits;
mod message;
mod profiles;

pub use binary::{
    decode_frame as decode_binary_frame, encode_frame as encode_binary_frame, golden_welcome_frame,
    BinaryError, CommandCode, DecodeOutcome, ExtensionField, FrameHeader, BINARY_SUBPROTOCOL,
    HEADER_LEN,
};
pub use limits::{Limits, ProtocolLimits, DEFAULT_LIMITS};
pub use message::{decode_frame, encode_frame, parse_command, Command, FrameError, WireMessage};

pub use profiles::{
    negotiate, CapabilityMatrix, CompatibilityProfile, NegotiationError, NegotiationRequest,
    NegotiationResult, OrderingProfile,
};

pub const SUBPROTOCOL: &str = "flux.json.v1";
pub const WS_PATH: &str = "/v1/ws";
