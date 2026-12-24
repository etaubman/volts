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

impl Default for OrderRow {
    fn default() -> Self {
        Self {
            key: String::new(),
            region: "EMEA".into(),
            status: "WORKING".into(),
            filled: None,
        }
    }
}

impl OrderRow {
    pub fn filled_qty(&self) -> i64 {
        self.filled.unwrap_or(0)
    }
}

/// Mutation applied at a committed offset (pure, checked).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum StateMutation {
    Replace(OrderRow),
    /// Conditional replace; fails closed without advancing offset on version mismatch.
    ReplaceIf {
        row: OrderRow,
        expected_version: Option<u64>,
    },
    /// Ordered patch; `base_version` must match live version when row exists.
    Patch {
        key: String,
        base_version: u64,
        ops: Vec<crate::patch::PatchOp>,
    },
    PatchIf {
        key: String,
        base_version: u64,
        expected_version: Option<u64>,
        ops: Vec<crate::patch::PatchOp>,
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
    /// SOW key-cap eviction; like `Expire`, removes the row only at `version`.
    Evict {
        key: String,
        version: u64,
    },
}

impl StateMutation {
    pub fn key(&self) -> Option<&str> {
        match self {
            StateMutation::Replace(r) => Some(&r.key),
            StateMutation::ReplaceIf { row, .. } => Some(&row.key),
            StateMutation::Patch { key, .. } | StateMutation::PatchIf { key, .. } => Some(key),
            StateMutation::Delete { key } | StateMutation::DeleteIf { key, .. } => Some(key),
            StateMutation::Expire { key, .. } | StateMutation::Evict { key, .. } => Some(key),
        }
    }

    /// Whether the mutation removes its key when applied.
    pub fn is_removal(&self) -> bool {
        matches!(
            self,
            StateMutation::Delete { .. }
                | StateMutation::DeleteIf { .. }
                | StateMutation::Expire { .. }
                | StateMutation::Evict { .. }
        )
    }
}

/// Checked scaled integer add for patch-style updates.
pub fn checked_add_i64(base: i64, delta: i64) -> Result<i64, VoltsError> {
    base.checked_add(delta).ok_or_else(|| VoltsError::Coded {
        code: ErrorCode::Overflow,
        message: "integer overflow".into(),
        retryable: false,
    })
}
