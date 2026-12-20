use serde::{Deserialize, Serialize};
use serde_json::Value;
use volts_types::{ErrorCode, VoltsError};

use crate::limits::ProtocolLimits;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Command {
    Hello {
        rid: String,
        versions: Vec<u32>,
        #[serde(default)]
        client: Option<String>,
        #[serde(default)]
        capabilities: Vec<String>,
    },
    Ping {
        rid: String,
    },
    Close {
        rid: String,
        #[serde(default)]
        reason: Option<String>,
    },
    Publish {
        rid: String,
        topic: String,
        key: String,
        #[serde(default)]
        data: Option<Value>,
        #[serde(default)]
        delete: Option<bool>,
        #[serde(default, rename = "expectedVersion")]
        expected_version: Option<String>,
    },
    Patch {
        rid: String,
        topic: String,
        key: String,
        #[serde(rename = "baseVersion")]
        base_version: String,
        #[serde(default)]
        ops: Vec<Value>,
        #[serde(default, rename = "expectedVersion")]
        expected_version: Option<String>,
    },
    Subscribe {
        rid: String,
        sid: String,
        topic: String,
        #[serde(default)]
        mode: Option<String>,
        #[serde(default)]
        r#where: Option<String>,
        #[serde(default)]
        select: Option<Vec<String>>,
    },
    Unsubscribe {
        rid: String,
        sid: String,
        epoch: u32,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireMessage {
    #[serde(flatten)]
    pub body: Value,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum FrameError {
    #[error("invalid UTF-8")]
    Utf8,
    #[error("invalid JSON")]
    Json,
    #[error("frame too large")]
    TooLarge,
    #[error("missing op")]
    MissingOp,
    #[error("unsupported op")]
    UnsupportedOp,
}

pub fn decode_frame(limits: &ProtocolLimits, bytes: &[u8]) -> Result<Value, FrameError> {
    limits
        .check_frame_size(bytes.len())
        .map_err(|_| FrameError::TooLarge)?;
    let text = std::str::from_utf8(bytes).map_err(|_| FrameError::Utf8)?;
    let depth = nesting_depth(text);
    if depth > limits.limits.max_nesting {
        return Err(FrameError::TooLarge);
    }
    let value: Value = serde_json::from_str(text).map_err(|_| FrameError::Json)?;
    if value.get("op").and_then(|v| v.as_str()).is_none() {
        return Err(FrameError::MissingOp);
    }
    Ok(value)
}

pub fn encode_frame(value: &Value) -> Result<String, VoltsError> {
    serde_json::to_string(value).map_err(|e| VoltsError::Coded {
        code: ErrorCode::InvalidFrame,
        message: e.to_string(),
        retryable: false,
    })
}

pub fn parse_command(value: &Value) -> Result<Command, FrameError> {
    serde_json::from_value(value.clone()).map_err(|_| FrameError::UnsupportedOp)
}

fn nesting_depth(text: &str) -> usize {
    let mut depth = 0usize;
    let mut max = 0usize;
    for ch in text.chars() {
        match ch {
            '{' | '[' => {
                depth += 1;
                max = max.max(depth);
            }
            '}' | ']' => {
                depth = depth.saturating_sub(1);
            }
            _ => {}
        }
    }
    max
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_oversized_before_parse() {
        let limits = ProtocolLimits::default();
        let huge = vec![b'a'; 2_000_000];
        assert_eq!(decode_frame(&limits, &huge), Err(FrameError::TooLarge));
    }
}
