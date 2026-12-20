use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use volts_types::{ErrorCode, VoltsError};

use crate::filter::Filter;
use crate::oracle::{AppliedTransition, RemovalReason};
use crate::patch::apply_patch_ops;
use crate::record::{OrderRow, StateMutation};

/// Authoritative keyed partition state (single owner, partition 0).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct OwnerStore {
    pub committed_offset: u64,
    pub primary: BTreeMap<String, OrderRow>,
    pub versions: BTreeMap<String, u64>,
    pub applied_offsets: BTreeMap<u64, ()>,
    /// Pending expirations: key -> scheduled version (stale timers invalidated on replace).
    pub pending_expire: BTreeMap<String, u64>,
    pub event_log: Vec<EventRecord>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventRecord {
    pub offset: u64,
    pub kind: EventKind,
    pub key: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventKind {
    Replace,
    Delete,
    Expire,
}

impl OwnerStore {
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

    pub fn state_digest(&self) -> String {
        digest_state(&self.primary, &self.versions)
    }

    pub fn event_digest(&self) -> String {
        let mut hasher = Sha256::new();
        for ev in &self.event_log {
            serde_json::to_writer(&mut hasher, ev).ok();
        }
        hex::encode(hasher.finalize())
    }

    /// Prepare commit; returns `None` when the mutation is rejected or is a no-op (no offset).
    pub fn try_prepare(
        &self,
        mutation: &StateMutation,
    ) -> Result<Option<PreparedMutation>, VoltsError> {
        match mutation {
            StateMutation::Replace(row) => {
                if row.key.is_empty() {
                    return Err(VoltsError::Coded {
                        code: ErrorCode::BadSchema,
                        message: "missing key".into(),
                        retryable: false,
                    });
                }
                Ok(Some(PreparedMutation::Replace(row.clone())))
            }
            StateMutation::ReplaceIf {
                row,
                expected_version,
            } => {
                if row.key.is_empty() {
                    return Err(VoltsError::Coded {
                        code: ErrorCode::BadSchema,
                        message: "missing key".into(),
                        retryable: false,
                    });
                }
                let current = self.versions.get(&row.key).copied();
                if let Some(expected) = expected_version {
                    if *expected == 0 {
                        if current.is_some() {
                            return Ok(None);
                        }
                    } else if current != Some(*expected) {
                        return Ok(None);
                    }
                }
                Ok(Some(PreparedMutation::Replace(row.clone())))
            }
            StateMutation::Patch {
                key,
                base_version,
                ops,
            } => prepare_patch(self, key, *base_version, None, ops),
            StateMutation::PatchIf {
                key,
                base_version,
                expected_version,
                ops,
            } => prepare_patch(
                self,
                key,
                *base_version,
                expected_version.as_ref().copied(),
                ops,
            ),
            StateMutation::Delete { key } => {
                if !self.primary.contains_key(key) {
                    return Ok(None);
                }
                Ok(Some(PreparedMutation::Delete { key: key.clone() }))
            }
            StateMutation::DeleteIf {
                key,
                expected_version,
            } => {
                let current = self.versions.get(key).copied();
                if let Some(expected) = expected_version {
                    if *expected == 0 {
                        if current.is_some() {
                            return Ok(None);
                        }
                    } else if current != Some(*expected) {
                        return Ok(None);
                    }
                }
                if !self.primary.contains_key(key) {
                    return Ok(None);
                }
                Ok(Some(PreparedMutation::Delete { key: key.clone() }))
            }
            StateMutation::Expire {
                key,
                scheduled_version,
            } => {
                let current = self.versions.get(key).copied();
                if current != Some(*scheduled_version) {
                    return Ok(None);
                }
                if !self.primary.contains_key(key) {
                    return Ok(None);
                }
                Ok(Some(PreparedMutation::Expire { key: key.clone() }))
            }
        }
    }

    pub fn apply_prepared(&mut self, offset: u64, prepared: PreparedMutation) -> EventRecord {
        match prepared {
            PreparedMutation::Replace(row) => {
                let key = row.key.clone();
                self.pending_expire.remove(&key);
                self.primary.insert(key.clone(), row);
                self.versions.insert(key.clone(), offset);
                self.committed_offset = offset;
                self.applied_offsets.insert(offset, ());
                let ev = EventRecord {
                    offset,
                    kind: EventKind::Replace,
                    key: key.clone(),
                };
                self.event_log.push(ev.clone());
                ev
            }
            PreparedMutation::Delete { key } => {
                self.pending_expire.remove(&key);
                self.primary.remove(&key);
                self.versions.remove(&key);
                self.committed_offset = offset;
                self.applied_offsets.insert(offset, ());
                let ev = EventRecord {
                    offset,
                    kind: EventKind::Delete,
                    key: key.clone(),
                };
                self.event_log.push(ev.clone());
                ev
            }
            PreparedMutation::Expire { key } => {
                self.pending_expire.remove(&key);
                self.primary.remove(&key);
                self.versions.remove(&key);
                self.committed_offset = offset;
                self.applied_offsets.insert(offset, ());
                let ev = EventRecord {
                    offset,
                    kind: EventKind::Expire,
                    key: key.clone(),
                };
                self.event_log.push(ev.clone());
                ev
            }
        }
    }

    pub fn schedule_expire(&mut self, key: &str, at_version: u64) {
        if self.versions.get(key).copied() == Some(at_version) {
            self.pending_expire.insert(key.to_string(), at_version);
        }
    }

    /// Invalidate timers superseded by a newer version (stale timer never removes newer record).
    pub fn invalidate_stale_timers(&mut self) {
        let keys: Vec<_> = self.pending_expire.keys().cloned().collect();
        for key in keys {
            let scheduled = self.pending_expire[&key];
            if self.versions.get(&key).copied() != Some(scheduled) {
                self.pending_expire.remove(&key);
            }
        }
    }
}

#[derive(Debug, Clone)]
pub enum PreparedMutation {
    Replace(OrderRow),
    Delete { key: String },
    Expire { key: String },
}

fn prepare_patch(
    store: &OwnerStore,
    key: &str,
    base_version: u64,
    expected_version: Option<u64>,
    ops: &[crate::patch::PatchOp],
) -> Result<Option<PreparedMutation>, VoltsError> {
    let current = store.version_of(key);
    if let Some(expected) = expected_version {
        if expected == 0 {
            if current.is_some() {
                return Ok(None);
            }
        } else if current != Some(expected) {
            return Ok(None);
        }
    }
    let Some(live) = current else {
        if base_version != 0 {
            return Err(VoltsError::Coded {
                code: ErrorCode::VersionConflict,
                message: "patch of absent row".into(),
                retryable: false,
            });
        }
        let shell = OrderRow {
            key: key.to_string(),
            region: "EMEA".into(),
            status: "WORKING".into(),
            filled: None,
        };
        let next = apply_patch_ops(&shell, ops)?;
        return Ok(Some(PreparedMutation::Replace(next)));
    };
    if base_version != live {
        return Ok(None);
    }
    let base_row = store.row(key).cloned().unwrap_or_default();
    let next = apply_patch_ops(&base_row, ops)?;
    Ok(Some(PreparedMutation::Replace(next)))
}

pub fn digest_state(
    primary: &BTreeMap<String, OrderRow>,
    versions: &BTreeMap<String, u64>,
) -> String {
    let mut hasher = Sha256::new();
    for (k, row) in primary {
        hasher.update(k.as_bytes());
        hasher.update(row.key.as_bytes());
        hasher.update(row.region.as_bytes());
        hasher.update(row.status.as_bytes());
        hasher.update(row.filled.unwrap_or(0).to_le_bytes());
        hasher.update(versions.get(k).copied().unwrap_or(0).to_le_bytes());
    }
    hex::encode(hasher.finalize())
}

pub fn transitions_for_mutation(
    state: &OwnerStore,
    filter: &Filter,
    offset: u64,
    prepared: &PreparedMutation,
) -> Vec<AppliedTransition> {
    let mut transitions = Vec::new();
    match prepared {
        PreparedMutation::Replace(row) => {
            let before = state.primary.get(&row.key);
            let was_visible = before.is_some_and(|r| filter.matches(r));
            let now_visible = filter.matches(row);
            push_membership(
                &mut transitions,
                &row.key,
                offset,
                was_visible,
                now_visible,
                row.filled_qty(),
            );
        }
        PreparedMutation::Delete { key } | PreparedMutation::Expire { key } => {
            if let Some(before) = state.primary.get(key) {
                if filter.matches(before) {
                    let reason = match prepared {
                        PreparedMutation::Delete { .. } => RemovalReason::Delete,
                        PreparedMutation::Expire { .. } => RemovalReason::Expire,
                        _ => RemovalReason::Delete,
                    };
                    transitions.push(AppliedTransition::Remove {
                        key: key.clone(),
                        version: offset,
                        reason,
                    });
                }
            }
        }
    }
    transitions
}

fn push_membership(
    transitions: &mut Vec<AppliedTransition>,
    key: &str,
    offset: u64,
    was_visible: bool,
    now_visible: bool,
    filled: i64,
) {
    match (was_visible, now_visible) {
        (false, true) => transitions.push(AppliedTransition::Upsert {
            key: key.to_string(),
            version: offset,
            filled,
            full: true,
        }),
        (true, true) => transitions.push(AppliedTransition::Upsert {
            key: key.to_string(),
            version: offset,
            filled,
            full: false,
        }),
        (true, false) => transitions.push(AppliedTransition::Remove {
            key: key.to_string(),
            version: offset,
            reason: RemovalReason::FilterExit,
        }),
        (false, false) => {}
    }
}
