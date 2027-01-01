//! Dedicated VOLTS session code for Connect. Legacy SDK defaults stay unchanged.

mod reader;
mod session;
mod writer;

pub use connect_contract::Receipt;
pub use reader::{
    classify_removal, plan_resume, subscribe_snapshot, Progress, Reader, ReaderError, Removal,
    ResumePlan, Row,
};
pub use session::{ReaderSession, StrictSession};
pub use volts_protocol::{Limits, DEFAULT_LIMITS, SUBPROTOCOL, WS_PATH};
pub use writer::{
    classify_write, durable_success, handshake_strict, retry_frame, WriteClass, WriteIdentity,
    WriterError,
};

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
