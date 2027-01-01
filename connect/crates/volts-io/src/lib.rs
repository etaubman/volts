//! Dedicated VOLTS session code lands in F03 and F04.
//! F01 only proves the Connect workspace can reuse public protocol constants.

pub use connect_contract::Receipt;
pub use volts_protocol::{Limits, DEFAULT_LIMITS, SUBPROTOCOL, WS_PATH};

pub fn protocol_identity() -> (&'static str, &'static str, Limits) {
    (SUBPROTOCOL, WS_PATH, DEFAULT_LIMITS)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reuses_frozen_json_protocol_constants() {
        let (subprotocol, path, limits) = protocol_identity();
        assert_eq!(subprotocol, "flux.json.v1");
        assert_eq!(path, "/v1/ws");
        assert_eq!(limits.max_frame_bytes, 1_048_576);
        assert_eq!(limits.max_payload_bytes, 262_144);
    }
}
