//! Frozen v1 JSON-over-WebSocket limits and parsing (see `spec/v1/`).

mod limits;
mod message;

pub use limits::{Limits, ProtocolLimits, DEFAULT_LIMITS};
pub use message::{decode_frame, encode_frame, parse_command, Command, FrameError, WireMessage};

pub const SUBPROTOCOL: &str = "flux.json.v1";
pub const WS_PATH: &str = "/v1/ws";
