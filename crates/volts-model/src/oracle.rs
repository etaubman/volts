use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use volts_types::ErrorCode;

use crate::filter::Filter;
use crate::record::{OrderRow, StateMutation};

pub fn transitions_for_mutation(
    state: &OracleState,
    filter: &Filter,
    offset: u64,
    mutation: &StateMutation,
) -> Vec<AppliedTransition> {
    let mut transitions = Vec::new();
    match mutation {
        StateMutation::Replace(row) => {
            let before = state.primary.get(&row.key);
            let was_visible = before.is_some_and(|r| filter.matches(r));
            let now_visible = filter.matches(row);
            match (was_visible, now_visible) {
                (false, true) => transitions.push(AppliedTransition::Upsert {
                    key: row.key.clone(),
                    version: offset,
                    filled: row.filled_qty(),
                    full: true,
                }),
                (true, true) => transitions.push(AppliedTransition::Upsert {
                    key: row.key.clone(),
                    version: offset,
                    filled: row.filled_qty(),
                    full: false,
                }),
                (true, false) => transitions.push(AppliedTransition::Remove {
                    key: row.key.clone(),
                    version: offset,
                    reason: RemovalReason::FilterExit,
                }),
                (false, false) => {}
            }
        }
        StateMutation::Delete { key } => {
            if let Some(before) = state.primary.get(key) {
                if filter.matches(before) {
                    transitions.push(AppliedTransition::Remove {
                        key: key.clone(),
                        version: offset,
                        reason: RemovalReason::Delete,
                    });
                }
            }
        }
    }
    transitions
}

pub fn apply_mutation_to_store(state: &mut OracleState, offset: u64, mutation: StateMutation) {
    match mutation {
        StateMutation::Replace(row) => {
            let key = row.key.clone();
            state.primary.insert(key.clone(), row);
            state.versions.insert(key, offset);
        }
        StateMutation::Delete { key } => {
            state.primary.remove(&key);
            state.versions.remove(&key);
        }
    }
    state.committed_offset = offset;
    state.applied_offsets.insert(offset, ());
}

/// Why a row left the filtered materialized view.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum RemovalReason {
    FilterExit,
    Delete,
}

/// One visible subscription output event.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum AppliedTransition {
    Upsert {
        key: String,
        version: u64,
        filled: i64,
        full: bool,
    },
    Remove {
        key: String,
        version: u64,
        reason: RemovalReason,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MaterializedRow {
    pub key: String,
    pub version: u64,
    pub filled: i64,
}

#[derive(Debug, Clone, Default)]
pub struct OracleState {
    committed_offset: u64,
    primary: BTreeMap<String, OrderRow>,
    versions: BTreeMap<String, u64>,
    applied_offsets: BTreeMap<u64, ()>,
}

impl OracleState {
    pub fn committed_offset(&self) -> u64 {
        self.committed_offset
    }

    pub fn row(&self, key: &str) -> Option<&OrderRow> {
        self.primary.get(key)
    }

    pub fn version_of(&self, key: &str) -> Option<u64> {
        self.versions.get(key).copied()
    }

    pub fn has_applied_offset(&self, offset: u64) -> bool {
        self.applied_offsets.contains_key(&offset)
    }

    pub fn visible_rows(&self, filter: &Filter) -> Vec<OrderRow> {
        let mut rows: Vec<_> = self
            .primary
            .values()
            .filter(|r| filter.matches(r))
            .cloned()
            .collect();
        rows.sort_by(|a, b| a.key.cmp(&b.key));
        rows
    }
}

/// Partition-local sequential oracle (single partition 0 for F0).
#[derive(Debug, Clone)]
pub struct PartitionOracle {
    state: OracleState,
    filter: Filter,
}

impl PartitionOracle {
    pub fn new(filter: Filter) -> Self {
        Self {
            state: OracleState::default(),
            filter,
        }
    }

    pub fn with_state(filter: Filter, state: OracleState) -> Self {
        Self { state, filter }
    }

    pub fn state(&self) -> &OracleState {
        &self.state
    }

    pub fn materialized_visible(&self) -> BTreeMap<String, MaterializedRow> {
        let mut out = BTreeMap::new();
        for (key, row) in &self.state.primary {
            if self.filter.matches(row) {
                out.insert(
                    key.clone(),
                    MaterializedRow {
                        key: key.clone(),
                        version: *self.state.versions.get(key).unwrap_or(&0),
                        filled: row.filled_qty(),
                    },
                );
            }
        }
        out
    }

    /// Apply mutation at `offset`. Idempotent when this offset was already applied.
    pub fn commit(
        &mut self,
        offset: u64,
        mutation: StateMutation,
    ) -> Result<Vec<AppliedTransition>, volts_types::VoltsError> {
        if offset == 0 {
            return Err(volts_types::VoltsError::Coded {
                code: ErrorCode::BadSchema,
                message: "offset must start at 1".into(),
                retryable: false,
            });
        }
        if self.state.applied_offsets.contains_key(&offset) {
            return Ok(vec![]);
        }
        if offset != self.state.committed_offset + 1 {
            return Err(volts_types::VoltsError::Coded {
                code: ErrorCode::CursorExpired,
                message: format!(
                    "expected offset {}, got {}",
                    self.state.committed_offset + 1,
                    offset
                ),
                retryable: false,
            });
        }

        let transitions = transitions_for_mutation(&self.state, &self.filter, offset, &mutation);
        apply_mutation_to_store(&mut self.state, offset, mutation);
        Ok(transitions)
    }

    /// Validate and reject without advancing committed offset.
    pub fn reject_without_advance(
        &mut self,
        mutation: &StateMutation,
    ) -> Result<(), volts_types::VoltsError> {
        match mutation {
            StateMutation::Replace(row) if row.key.is_empty() => {}
            StateMutation::Replace(_) => {
                return Err(volts_types::VoltsError::Coded {
                    code: ErrorCode::BadSchema,
                    message: "simulated invalid replacement".into(),
                    retryable: false,
                });
            }
            StateMutation::Delete { .. } => {
                return Err(volts_types::VoltsError::Coded {
                    code: ErrorCode::BadSchema,
                    message: "invalid delete attempt".into(),
                    retryable: false,
                });
            }
        }
        Err(volts_types::VoltsError::Coded {
            code: ErrorCode::BadSchema,
            message: "missing key".into(),
            retryable: false,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotResult {
    pub cut_offset: u64,
    pub rows: Vec<MaterializedRow>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplayResult {
    pub from_offset: u64,
    pub transitions: Vec<AppliedTransition>,
    pub final_visible: BTreeMap<String, MaterializedRow>,
}

impl PartitionOracle {
    pub fn snapshot_visible_at_current(&self, cut_offset: u64) -> SnapshotResult {
        let mut rows: Vec<_> = self.materialized_visible().into_values().collect();
        rows.sort_by(|a, b| a.key.cmp(&b.key));
        SnapshotResult { cut_offset, rows }
    }

    pub fn replay_from(
        &mut self,
        applied_offset: u64,
        mutations: &[(u64, StateMutation)],
    ) -> ReplayResult {
        let mut transitions = Vec::new();
        for (offset, mutation) in mutations {
            if *offset <= applied_offset {
                continue;
            }
            if let Ok(ts) = self.commit(*offset, mutation.clone()) {
                transitions.extend(ts);
            }
        }
        let final_visible = self.materialized_visible();
        ReplayResult {
            from_offset: applied_offset,
            transitions,
            final_visible,
        }
    }
}
