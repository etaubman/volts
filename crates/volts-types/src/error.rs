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

/// A machine-readable code, diagnostic message and retry hint. Branch on
/// [`Self::code`] and use [`Self::message`] for diagnostics. A retryable
/// failure can follow a committed write, so preserve the original producer
/// identity and sequence when retrying a publish.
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
    pub fn coded(code: ErrorCode, message: impl Into<String>, retryable: bool) -> Self {
        Self::Coded {
            code,
            message: message.into(),
            retryable,
        }
    }

    pub fn code(&self) -> ErrorCode {
        match self {
            VoltsError::Coded { code, .. } => *code,
        }
    }

    pub fn message(&self) -> &str {
        match self {
            VoltsError::Coded { message, .. } => message,
        }
    }

    pub fn retryable(&self) -> bool {
        match self {
            VoltsError::Coded { retryable, .. } => *retryable,
        }
    }
}
