use serde::{Deserialize, Serialize};

/// Wire and domain error catalogue (F0 subset frozen in `spec/v1/errors.json`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ErrorCode {
    InvalidFrame,
    UnsupportedVersion,
    TooLarge,
    BadSchema,
    BadFilter,
    ImmutableKey,
    Overflow,
    Denied,
    AuthExpired,
    PolicyChanged,
    VersionConflict,
    SequenceConflict,
    SequenceGap,
    CursorExpired,
    GenerationChanged,
    PlanChanged,
    Lagged,
    Busy,
    NoSpace,
    NotLeader,
    OutcomeUnknown,
    CorruptLog,
    NoQuorum,
    Unsupported,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum VoltsError {
    #[error("{code:?}: {message}")]
    Coded {
        code: ErrorCode,
        message: String,
        retryable: bool,
    },
}

impl VoltsError {
    pub fn code(&self) -> ErrorCode {
        match self {
            VoltsError::Coded { code, .. } => *code,
        }
    }

    pub fn retryable(&self) -> bool {
        match self {
            VoltsError::Coded { retryable, .. } => *retryable,
        }
    }
}
