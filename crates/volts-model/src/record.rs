use serde::{Deserialize, Serialize};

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

/// Mutation applied at a committed offset.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StateMutation {
    Replace(OrderRow),
    Delete { key: String },
}
