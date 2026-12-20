use serde::{Deserialize, Serialize};
use volts_types::{ErrorCode, VoltsError};

/// Demo order row used by F0 hand-worked trace and synthetic generator.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderRow {
    pub key: String,
    pub region: String,
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filled: Option<i64>,
}

impl OrderRow {
    pub fn filled_qty(&self) -> i64 {
        self.filled.unwrap_or(0)
    }
}

/// Mutation applied at a committed offset (pure, checked).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StateMutation {
    Replace(OrderRow),
    /// Conditional replace; fails closed without advancing offset on version mismatch.
    ReplaceIf {
        row: OrderRow,
        expected_version: Option<u64>,
    },
    Delete {
        key: String,
    },
    DeleteIf {
        key: String,
        expected_version: Option<u64>,
    },
    /// Expire removes the row only when `scheduled_version` matches the live version.
    Expire {
        key: String,
        scheduled_version: u64,
    },
}

impl StateMutation {
    pub fn key(&self) -> Option<&str> {
        match self {
            StateMutation::Replace(r) => Some(&r.key),
            StateMutation::ReplaceIf { row, .. } => Some(&row.key),
            StateMutation::Delete { key } | StateMutation::DeleteIf { key, .. } => Some(key),
            StateMutation::Expire { key, .. } => Some(key),
        }
    }
}

/// Checked scaled integer add for patch-style updates.
pub fn checked_add_i64(base: i64, delta: i64) -> Result<i64, VoltsError> {
    base.checked_add(delta).ok_or_else(|| VoltsError::Coded {
        code: ErrorCode::BadSchema,
        message: "integer overflow".into(),
        retryable: false,
    })
}
