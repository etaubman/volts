use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use volts_types::ErrorCode;

use crate::filter::Filter;
use crate::record::{OrderRow, StateMutation};
use crate::store::{transitions_for_mutation as store_trans, OwnerStore};

/// Preview changes to a single filtered view using the pre-write state.
/// Invalid and ineffective mutations both yield an empty list here. Use
/// [`PartitionOracle::commit`] when validation errors must reach the caller.
pub fn transitions_for_mutation(
    state: &OracleState,
    filter: &Filter,
    offset: u64,
    mutation: &StateMutation,
) -> Vec<AppliedTransition> {
    let prepared = match state.inner().try_prepare(mutation) {
        Ok(Some(p)) => p,
        Ok(None) => return vec![],
        Err(_) => return vec![],
    };
    store_trans(state.inner(), filter, offset, &prepared)
}

/// Apply an already ordered mutation to the store alone. Callers supply
/// the offset and must collect any transitions before replacing the old row.
pub fn apply_mutation_to_store(state: &mut OracleState, offset: u64, mutation: StateMutation) {
    if let Some(prepared) = state.inner_mut().try_prepare(&mutation).ok().flatten() {
        state.inner_mut().apply_prepared(offset, prepared);
    }
}

/// Why a row left the filtered materialized view.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum RemovalReason {
    FilterExit,
    Delete,
    Expire,
    /// Dropped to keep the SOW within its key cap.
    Evict,
}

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
    store: OwnerStore,
}

impl OracleState {
    pub fn from_store(store: OwnerStore) -> Self {
        Self { store }
    }

    pub fn inner(&self) -> &OwnerStore {
        &self.store
    }

    pub fn inner_mut(&mut self) -> &mut OwnerStore {
        &mut self.store
    }

    pub fn committed_offset(&self) -> u64 {
        self.store.committed_offset()
    }

    pub fn row(&self, key: &str) -> Option<&OrderRow> {
        self.store.row(key)
    }

    pub fn version_of(&self, key: &str) -> Option<u64> {
        self.store.version_of(key)
    }

    pub fn has_applied_offset(&self, offset: u64) -> bool {
        self.store.has_applied_offset(offset)
    }

    pub fn primary_key_count(&self) -> usize {
        self.store.primary_key_count()
    }

    pub fn visible_rows(&self, filter: &Filter) -> Vec<OrderRow> {
        self.store.visible_rows(filter)
    }

    pub fn state_digest(&self) -> String {
        self.store.state_digest()
    }

    pub fn event_digest(&self) -> String {
        self.store.event_digest()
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
        for row in self.state.visible_rows(&self.filter) {
            out.insert(
                row.key.clone(),
                MaterializedRow {
                    key: row.key.clone(),
                    version: self.state.version_of(&row.key).unwrap_or(0),
                    filled: row.filled_qty(),
                },
            );
        }
        out
    }

    /// Accept the next contiguous offset and return changes visible to this filter.
    ///
    /// An already applied offset is idempotent. A gap is an error. An empty
    /// result can also mean the write changed a row outside this view, so use
    /// the state’s committed offset to track progress.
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
        if self.state.has_applied_offset(offset) {
            return Ok(vec![]);
        }
        if offset != self.state.committed_offset() + 1 {
            return Err(volts_types::VoltsError::Coded {
                code: ErrorCode::CursorExpired,
                message: format!(
                    "expected offset {}, got {}",
                    self.state.committed_offset() + 1,
                    offset
                ),
                retryable: false,
            });
        }
        let Some(prepared) = self.state.inner().try_prepare(&mutation)? else {
            return Ok(vec![]);
        };
        // Evaluate membership before overwriting the old row. A transition
        // from matching to nonmatching needs that row to emit a filter exit.
        let transitions = transitions_for_mutation(&self.state, &self.filter, offset, &mutation);
        self.state.inner_mut().apply_prepared(offset, prepared);
        Ok(transitions)
    }

    /// Simulate rejection for conformance traces without consuming an offset.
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
            _ => {}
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
    /// Materialize the current view in key order. The supplied cut labels
    /// these rows. Pass the current committed offset, since this method does
    /// not reconstruct historical state.
    pub fn snapshot_visible_at_current(&self, cut_offset: u64) -> SnapshotResult {
        let mut rows: Vec<_> = self.materialized_visible().into_values().collect();
        rows.sort_by(|a, b| a.key.cmp(&b.key));
        SnapshotResult { cut_offset, rows }
    }

    /// Replay a fixture after `applied_offset` into this oracle’s existing state.
    /// Seed the oracle through that offset first. This helper collects successful
    /// transitions only. Call [`Self::commit`] directly to inspect rejected entries.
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
