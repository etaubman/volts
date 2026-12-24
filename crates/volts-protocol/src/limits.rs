use serde::{Deserialize, Serialize};

/// Negotiated limits returned in WELCOME (requirements §6).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Limits {
    pub max_frame_bytes: usize,
    pub max_payload_bytes: usize,
    pub max_batch_entries: usize,
    pub max_nesting: usize,
    pub max_subscriptions: usize,
}

impl Limits {
    pub const fn default_r1() -> Self {
        Self {
            max_frame_bytes: 1_048_576,
            max_payload_bytes: 262_144,
            max_batch_entries: 256,
            max_nesting: 32,
            max_subscriptions: 128,
        }
    }
}

pub const DEFAULT_LIMITS: Limits = Limits::default_r1();

/// Per-session limits for decoding and admission. JSON framing checks
/// frame bytes and bracket depth here. The session must separately apply
/// payload, subscription and batch limits at the relevant command.
#[derive(Debug, Clone, Copy)]
pub struct ProtocolLimits {
    pub limits: Limits,
}

impl Default for ProtocolLimits {
    fn default() -> Self {
        Self {
            limits: DEFAULT_LIMITS,
        }
    }
}

impl ProtocolLimits {
    /// Accept a frame exactly at the byte limit. Count the full encoded
    /// message, including its JSON envelope.
    pub fn check_frame_size(&self, len: usize) -> Result<(), FrameSizeError> {
        if len > self.limits.max_frame_bytes {
            return Err(FrameSizeError::TooLarge);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum FrameSizeError {
    #[error("frame exceeds max size")]
    TooLarge,
}
