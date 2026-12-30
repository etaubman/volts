use std::collections::BTreeMap;
use std::ops::Bound;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use volts_types::{ErrorCode, VoltsError};

use crate::chunked::ChunkedDeque;
use crate::filter::Filter;
use crate::oracle::{AppliedTransition, RemovalReason};
use crate::patch::apply_patch_ops;
use crate::primary_table::PrimaryTable;
use crate::record::{OrderRow, StateMutation};
use crate::typed_slots::{DocumentTable, TypedSlotConfig};

/// Authoritative keyed partition state (single owner, partition 0).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct OwnerStore {
    pub committed_offset: u64,
    pub primary: PrimaryTable,
    /// Optional flat documents keyed like `primary` (typed slots when enabled).
    #[serde(default)]
    pub documents: DocumentTable,
    pub versions: BTreeMap<String, u64>,
    pub applied_offsets: BTreeMap<u64, ()>,
    /// Pending expirations: key -> scheduled version (stale timers invalidated on replace).
    pub pending_expire: BTreeMap<String, u64>,
    pub event_log: ChunkedDeque<EventRecord>,
    /// (version -> key) eviction index; entries are validated against `versions` on use.
    #[serde(skip)]
    by_version: BTreeMap<u64, String>,
    #[serde(skip)]
    by_version_kept: VersionIndex,
    /// When set, `applied_offsets` and `event_log` stay empty: offsets are contiguous, so
    /// every offset up to `committed_offset` counts as applied. For owners that keep their
    /// own bounded replay log (the broker engine and its checkpoint shadow), where the
    /// per-offset history would otherwise duplicate millions of entries in memory and in
    /// every checkpoint.
    #[serde(skip)]
    history_off: bool,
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
    Evict,
}

impl OwnerStore {
    pub fn committed_offset(&self) -> u64 {
        self.committed_offset
    }

    pub fn row(&self, key: &str) -> Option<&OrderRow> {
        self.primary.get(key)
    }

    pub fn document(&self, key: &str) -> Option<&crate::typed_slots::DocStorage> {
        self.documents.get(key)
    }

    pub fn upsert_document_for_row(&mut self, row: &OrderRow, doc: serde_json::Value) {
        self.documents.upsert_value(row.key.clone(), doc);
    }

    pub fn set_typed_slot_config(&mut self, cfg: TypedSlotConfig) {
        self.documents.set_config(cfg);
    }

    pub fn version_of(&self, key: &str) -> Option<u64> {
        self.versions.get(key).copied()
    }

    /// Test for a previously applied offset. With history disabled the owner
    /// relies on contiguous commits, including after a checkpoint restore.
    pub fn has_applied_offset(&self, offset: u64) -> bool {
        if self.history_off {
            return offset != 0 && offset <= self.committed_offset;
        }
        self.applied_offsets.contains_key(&offset)
    }

    /// Stop keeping per-offset history (see `history_off`) and drop what is held.
    pub fn disable_history(&mut self) {
        self.history_off = true;
        self.applied_offsets = BTreeMap::new();
        self.event_log = ChunkedDeque::new();
    }

    /// A history-free copy, without cloning the history first.
    pub fn clone_without_history(&self) -> Self {
        Self {
            committed_offset: self.committed_offset,
            primary: self.primary.clone(),
            documents: self.documents.clone(),
            versions: self.versions.clone(),
            applied_offsets: BTreeMap::new(),
            pending_expire: self.pending_expire.clone(),
            event_log: ChunkedDeque::new(),
            by_version: BTreeMap::new(),
            by_version_kept: VersionIndex::No,
            history_off: true,
        }
    }

    /// [`Self::disable_history`] by value.
    pub fn without_history(mut self) -> Self {
        self.disable_history();
        self
    }

    pub fn keeps_history(&self) -> bool {
        !self.history_off
    }

    /// Append matching rows after key `after` to `out`, in key order, until it holds `limit`
    /// or `max_keys` more keys were examined. Returns the key to resume after, or `None`
    /// when the read is complete.
    pub fn visible_page(
        &self,
        filter: &Filter,
        after: Option<&str>,
        max_keys: usize,
        limit: usize,
        out: &mut Vec<OrderRow>,
    ) -> Option<String> {
        use std::ops::Bound;
        let after = after.map_or(Bound::Unbounded, Bound::Excluded);
        let mut last: Option<String> = None;
        for (n, (key, row)) in self
            .primary
            .range::<str, _>((after, Bound::Unbounded))
            .enumerate()
        {
            if out.len() >= limit {
                return None;
            }
            if n == max_keys.max(1) {
                return last;
            }
            if filter.matches(row) {
                out.push(row.clone());
            }
            last = Some(key.clone());
        }
        None
    }

    pub fn visible_rows(&self, filter: &Filter) -> Vec<OrderRow> {
        // `primary` iterates in key order.
        let rows: Vec<_> = self
            .primary
            .iter()
            .map(|(_, r)| r)
            .filter(|r| filter.matches(r))
            .cloned()
            .collect();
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

    /// Check conditions and resolve changes against the current row without
    /// advancing the partition. `Ok(None)` consumes no offset. Apply a prepared
    /// result against this same state, before accepting another mutation.
    pub fn try_prepare(
        &self,
        mutation: &StateMutation,
    ) -> Result<Option<PreparedMutation>, VoltsError> {
        self.try_prepare_reusing(mutation, &mut None)
    }

    /// Prepare with storage from a previously displaced row. The log still owns
    /// its mutation, and validation runs before taking any scratch storage.
    pub fn try_prepare_reusing(
        &self,
        mutation: &StateMutation,
        spare: &mut Option<OrderRow>,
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
                let next = if let Some(mut old) = spare.take() {
                    let OrderRow {
                        key,
                        region,
                        status,
                        filled,
                    } = row;
                    old.key.clone_from(key);
                    old.region.clone_from(region);
                    old.status.clone_from(status);
                    old.filled = *filled;
                    old
                } else {
                    row.clone()
                };
                Ok(Some(PreparedMutation::Replace(next)))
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
            StateMutation::Evict { key, version } => {
                if self.versions.get(key).copied() != Some(*version)
                    || !self.primary.contains_key(key)
                {
                    return Ok(None);
                }
                Ok(Some(PreparedMutation::Evict { key: key.clone() }))
            }
        }
    }

    /// Install a validated change at the supplied offset. The owner is
    /// responsible for assigning the next offset and excluding concurrent
    /// writers between [`Self::try_prepare`] and this call.
    pub fn apply_prepared(&mut self, offset: u64, prepared: PreparedMutation) -> EventRecord {
        self.apply_prepared_for_broker(offset, prepared)
    }

    /// Broker-oriented apply: in-place replace on existing keys when per-offset
    /// history is off and the eviction index is not being built; otherwise the
    /// same semantics as the reference apply path.
    pub fn apply_prepared_for_broker(
        &mut self,
        offset: u64,
        prepared: PreparedMutation,
    ) -> EventRecord {
        if self.history_off && self.by_version_kept == VersionIndex::No {
            if let PreparedMutation::Replace(row) = prepared {
                let key = row.key.clone();
                match self.replace_broker_hot_existing(offset, row, &mut None) {
                    Ok(_) => {
                        return EventRecord {
                            offset,
                            kind: EventKind::Replace,
                            key,
                        };
                    }
                    Err(row) => {
                        return self
                            .apply_prepared_reference(offset, PreparedMutation::Replace(row));
                    }
                }
            }
        }
        self.apply_prepared_reference(offset, prepared)
    }

    /// Like [`Self::apply_prepared_for_broker`], but skips constructing an
    /// [`EventRecord`] on the lean hot-replace path (history off, eviction index
    /// idle, key already present).
    pub fn apply_prepared_for_broker_discarding_event(
        &mut self,
        offset: u64,
        prepared: PreparedMutation,
    ) {
        self.apply_prepared_for_broker_with_hint(offset, prepared, &mut None)
    }

    /// Use a previously returned primary slot for this key when it is still
    /// live. The hint is local to the current store and never persisted.
    pub fn apply_prepared_for_broker_with_hint(
        &mut self,
        offset: u64,
        prepared: PreparedMutation,
        hint: &mut Option<crate::RowHandle>,
    ) {
        self.apply_prepared_recycling(offset, prepared, hint, &mut None);
    }

    /// Return at most one small displaced row to the caller for the next
    /// preparation. The scratch row never enters a snapshot or the replay log.
    pub fn apply_prepared_recycling(
        &mut self,
        offset: u64,
        prepared: PreparedMutation,
        hint: &mut Option<crate::RowHandle>,
        spare: &mut Option<OrderRow>,
    ) {
        if self.history_off && self.by_version_kept == VersionIndex::No {
            if let PreparedMutation::Replace(row) = prepared {
                match self.replace_broker_hot_existing(offset, row, hint) {
                    Ok(old) => {
                        if old.key.capacity() <= 256
                            && old.region.capacity() <= 256
                            && old.status.capacity() <= 256
                        {
                            *spare = Some(old);
                        }
                        return;
                    }
                    Err(row) => {
                        let _ =
                            self.apply_prepared_reference(offset, PreparedMutation::Replace(row));
                        return;
                    }
                }
            }
        }
        *hint = None;
        let _ = self.apply_prepared_reference(offset, prepared);
    }

    /// Reference replace / remove path (kept for equivalence checks and fallback).
    fn apply_prepared_reference(&mut self, offset: u64, prepared: PreparedMutation) -> EventRecord {
        match prepared {
            PreparedMutation::Replace(row) => {
                let key = row.key.clone();
                if !self.pending_expire.is_empty() {
                    self.pending_expire.remove(&key);
                }
                self.primary.insert(key.clone(), row);
                let old = self.versions.insert(key.clone(), offset);
                if self.by_version_kept != VersionIndex::No {
                    if let Some(old) = old {
                        self.by_version.remove(&old);
                    }
                    self.by_version.insert(offset, key.clone());
                }
                self.record(offset, EventKind::Replace, key)
            }
            PreparedMutation::Delete { key } => self.remove_key(offset, EventKind::Delete, key),
            PreparedMutation::Expire { key } => self.remove_key(offset, EventKind::Expire, key),
            PreparedMutation::Evict { key } => self.remove_key(offset, EventKind::Evict, key),
        }
    }

    /// History-off in-place replace when the key is already in `primary` (single
    /// btree lookup, no event). Returns `Err(row)` when the key is absent so the
    /// caller can fall back to the reference path (inserts and index maintenance).
    fn replace_broker_hot_existing(
        &mut self,
        offset: u64,
        row: OrderRow,
        hint: &mut Option<crate::RowHandle>,
    ) -> Result<OrderRow, OrderRow> {
        debug_assert!(self.history_off);
        debug_assert_eq!(self.by_version_kept, VersionIndex::No);
        let Some(slot) = self.primary.get_mut_with_hint(&row.key, hint) else {
            return Err(row);
        };
        if !self.pending_expire.is_empty() {
            self.pending_expire.remove(&row.key);
        }
        if let Some(v) = self.versions.get_mut(&row.key) {
            *v = offset;
        } else {
            let key = row.key.clone();
            self.versions.insert(key, offset);
        }
        let old = std::mem::replace(slot, row);
        self.committed_offset = offset;
        Ok(old)
    }

    fn remove_key(&mut self, offset: u64, kind: EventKind, key: String) -> EventRecord {
        self.pending_expire.remove(&key);
        if !self.documents.is_empty() {
            self.documents.remove(&key);
        }
        self.primary.remove(&key);
        if let Some(old) = self.versions.remove(&key) {
            if self.by_version_kept != VersionIndex::No {
                self.by_version.remove(&old);
            }
        }
        self.record(offset, kind, key)
    }

    fn record(&mut self, offset: u64, kind: EventKind, key: String) -> EventRecord {
        self.committed_offset = offset;
        let ev = EventRecord { offset, kind, key };
        if !self.history_off {
            self.applied_offsets.insert(offset, ());
            self.event_log.push_back(ev.clone());
        }
        ev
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

    pub fn primary_key_count(&self) -> usize {
        self.primary.len()
    }

    /// Drop replay bookkeeping below the volatile retention floor.
    pub fn prune_history_before(&mut self, retention_floor: u64) {
        self.prune_history_before_budget(retention_floor, usize::MAX);
    }

    /// Like [`Self::prune_history_before`], but removes at most `max_ops` tombstone/history
    /// records per call so a delete storm cannot pin the topic lock long enough to spike
    /// live publish p99.
    pub fn prune_history_before_budget(&mut self, retention_floor: u64, max_ops: usize) {
        if max_ops == 0 {
            return;
        }
        if retention_floor == 0 || (self.history_off && self.pending_expire.is_empty()) {
            return;
        }
        let floor = retention_floor.saturating_sub(1);
        let mut budget = max_ops;
        // Both structures are offset-ordered, so pruning is O(evicted), not O(retained).
        while budget > 0
            && self
                .applied_offsets
                .first_key_value()
                .is_some_and(|(off, _)| *off < floor)
        {
            self.applied_offsets.pop_first();
            budget -= 1;
        }
        while budget > 0 && self.event_log.front().is_some_and(|ev| ev.offset < floor) {
            self.event_log.pop_front();
            budget -= 1;
        }
        if !self.pending_expire.is_empty() && budget > 0 {
            self.pending_expire
                .retain(|_, scheduled| *scheduled >= floor);
        }
    }

    /// The lowest-version key while the SOW holds more than `max_keys` rows, with its
    /// version, without removing it (the caller commits an `Evict` for it).
    pub fn eviction_victim(&mut self, max_keys: usize) -> Option<(String, u64)> {
        // `primary` and `versions` are public, so callers may bypass `apply_prepared`;
        // compact before the cap check so a bypassed index never grows unchecked.
        if self.eviction_order_ready() && self.by_version.len() > self.versions.len() + 1024 {
            self.rebuild_version_index();
        }
        if max_keys == 0 || self.primary.len() <= max_keys {
            return None;
        }
        self.maintain_eviction_order();
        let mut rebuilt = false;
        loop {
            let Some((&version, key)) = self.by_version.first_key_value() else {
                if rebuilt {
                    return None;
                }
                self.rebuild_version_index();
                rebuilt = true;
                continue;
            };
            if self.versions.get(key) == Some(&version) && self.primary.contains_key(key) {
                return Some((key.clone(), version));
            }
            self.by_version.pop_first();
        }
    }

    /// Bound keyed SOW rows; evicts lowest-version keys first (demo / soak profile).
    pub fn enforce_max_primary_keys(&mut self, max_keys: usize) -> Vec<String> {
        if self.eviction_order_ready() && self.by_version.len() > self.versions.len() + 1024 {
            self.rebuild_version_index();
        }
        if max_keys == 0 || self.primary.len() <= max_keys {
            return Vec::new();
        }
        let mut removed = Vec::new();
        let mut rebuilt = false;
        if !self.eviction_order_ready() {
            self.rebuild_version_index();
            rebuilt = true;
        }
        while self.primary.len() > max_keys {
            let Some((version, key)) = self.by_version.pop_first() else {
                if rebuilt {
                    break;
                }
                self.rebuild_version_index();
                rebuilt = true;
                continue;
            };
            if self.versions.get(&key) != Some(&version) {
                continue;
            }
            self.primary.remove(&key);
            self.versions.remove(&key);
            self.pending_expire.remove(&key);
            removed.push(key);
        }
        removed
    }

    /// Keep the eviction index from now on instead of building it at the first eviction,
    /// where it would hold up the write that crosses the cap.
    pub fn maintain_eviction_order(&mut self) {
        if !self.eviction_order_ready() {
            self.rebuild_version_index();
        }
    }

    /// Whether every live key is in the eviction index.
    pub fn eviction_order_ready(&self) -> bool {
        self.by_version_kept == VersionIndex::Complete
    }

    /// Add up to `keys` more live keys to the eviction index, which every write keeps up to
    /// date from the first step on.
    pub fn extend_eviction_order(&mut self, keys: usize) {
        let from = match std::mem::take(&mut self.by_version_kept) {
            VersionIndex::Complete => {
                self.by_version_kept = VersionIndex::Complete;
                return;
            }
            VersionIndex::Through(key) => Bound::Excluded(key),
            VersionIndex::No => Bound::Unbounded,
        };
        let mut last = None;
        let rest = self.versions.range((from, Bound::Unbounded));
        for (key, version) in rest.take(keys) {
            if self.primary.contains_key(key) {
                self.by_version.insert(*version, key.clone());
            }
            last = Some(key);
        }
        self.by_version_kept = match last {
            Some(key) => VersionIndex::Through(key.clone()),
            None => VersionIndex::Complete,
        };
    }

    /// Entries in the eviction index (`0` while it is not kept).
    pub fn version_index_len(&self) -> usize {
        self.by_version.len()
    }

    fn rebuild_version_index(&mut self) {
        self.by_version = self
            .versions
            .iter()
            .filter(|(k, _)| self.primary.contains_key(k))
            .map(|(k, v)| (*v, k.clone()))
            .collect();
        self.by_version_kept = VersionIndex::Complete;
    }
}

/// How much of the store its eviction index covers.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
enum VersionIndex {
    #[default]
    No,
    /// The keys up to this one, and every key written since the first.
    Through(String),
    Complete,
}

#[derive(Debug, Clone)]
pub enum PreparedMutation {
    Replace(OrderRow),
    Delete { key: String },
    Expire { key: String },
    Evict { key: String },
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

pub fn digest_state(primary: &PrimaryTable, versions: &BTreeMap<String, u64>) -> String {
    let mut hasher = Sha256::new();
    for (k, row) in primary.iter() {
        hasher.update(k.as_bytes());
        hasher.update(row.key.as_bytes());
        hasher.update(row.region.as_bytes());
        hasher.update(row.status.as_bytes());
        hasher.update(row.filled.unwrap_or(0).to_le_bytes());
        hasher.update(versions.get(k).copied().unwrap_or(0).to_le_bytes());
    }
    hex::encode(hasher.finalize())
}

/// Derive the change for a single subscriber while the previous row is
/// still present. A delete or expiry only removes a row the filter could
/// see. A replacement can remove a row from the view even as the store
/// keeps its new version.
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
        PreparedMutation::Delete { key }
        | PreparedMutation::Expire { key }
        | PreparedMutation::Evict { key } => {
            if let Some(before) = state.primary.get(key) {
                if filter.matches(before) {
                    let reason = match prepared {
                        PreparedMutation::Expire { .. } => RemovalReason::Expire,
                        PreparedMutation::Evict { .. } => RemovalReason::Evict,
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

#[cfg(test)]
mod retention_tests {
    use super::*;
    use crate::record::OrderRow;

    fn row(key: &str) -> OrderRow {
        OrderRow {
            key: key.to_string(),
            region: "EMEA".into(),
            status: "WORKING".into(),
            filled: Some(1),
        }
    }

    #[test]
    fn enforce_max_primary_keys_evicts_lowest_versions() {
        let mut store = OwnerStore::default();
        for (off, key) in [(1_u64, "a"), (2, "b"), (3, "c")] {
            store.apply_prepared(off, PreparedMutation::Replace(row(key)));
        }
        let removed = store.enforce_max_primary_keys(2);
        assert_eq!(removed, vec!["a".to_string()]);
        assert_eq!(store.primary_key_count(), 2);
        assert!(store.row("b").is_some());
        assert!(store.row("c").is_some());
    }

    #[test]
    fn hot_replacements_keep_one_eviction_entry_per_live_key() {
        const CAP: usize = 8_192;
        let mut store = OwnerStore::default();
        let mut off = 0u64;
        fn put(store: &mut OwnerStore, off: &mut u64, key: &str) {
            *off += 1;
            store.apply_prepared(*off, PreparedMutation::Replace(row(key)));
        }
        for i in 0..=CAP {
            put(&mut store, &mut off, &format!("k{i:05}"));
        }
        // The first over-cap insert activates the index lazily.
        assert_eq!(store.version_index_len(), 0);
        let (victim, version) = store.eviction_victim(CAP).expect("over cap");
        assert_eq!((victim.as_str(), version), ("k00000", 1));
        off += 1;
        store.apply_prepared(off, PreparedMutation::Evict { key: victim });
        assert_eq!(store.primary_key_count(), CAP);
        assert_eq!(store.version_index_len(), CAP);

        let started = std::time::Instant::now();
        for _ in 0..100_000 {
            put(&mut store, &mut off, "k00001");
            assert!(store.eviction_victim(CAP).is_none());
        }
        assert_eq!(store.version_index_len(), store.primary_key_count());
        assert!(
            started.elapsed() < std::time::Duration::from_secs(20),
            "hot replacements stay O(log n)"
        );

        put(&mut store, &mut off, "fresh");
        assert_eq!(store.version_index_len(), CAP + 1);
        // The hot key now has the newest version, so the oldest untouched key goes.
        let (victim, version) = store.eviction_victim(CAP).expect("over cap again");
        assert_eq!((victim.as_str(), version), ("k00002", 3));
        off += 1;
        store.apply_prepared(
            off,
            PreparedMutation::Delete {
                key: "k00003".into(),
            },
        );
        assert_eq!(store.version_index_len(), store.primary_key_count());
        assert_eq!(store.eviction_victim(CAP), None);
    }

    #[test]
    fn eviction_order_kept_from_the_start_picks_the_same_victims() {
        let mut kept = OwnerStore::default();
        kept.maintain_eviction_order();
        let mut lazy = OwnerStore::default();
        for i in 1..=50u64 {
            let row = OrderRow {
                key: format!("k{:02}", (i * 7) % 31),
                ..OrderRow::default()
            };
            for store in [&mut kept, &mut lazy] {
                store.apply_prepared(i, PreparedMutation::Replace(row.clone()));
            }
            assert_eq!(kept.version_index_len(), kept.primary_key_count());
        }
        assert_eq!(lazy.version_index_len(), 0);
        assert_eq!(kept.eviction_victim(10), lazy.eviction_victim(10));
        assert_eq!(
            kept.enforce_max_primary_keys(10),
            lazy.enforce_max_primary_keys(10)
        );
    }

    #[test]
    fn eviction_order_built_in_steps_between_writes_is_exact() {
        let mut store = OwnerStore::default();
        let mut offset = 0;
        let mut write = |store: &mut OwnerStore, n: u64, delete: bool| {
            offset += 1;
            let key = format!("k{n:03}");
            let change = if delete {
                PreparedMutation::Delete { key }
            } else {
                PreparedMutation::Replace(row(&key))
            };
            store.apply_prepared(offset, change);
        };
        for n in 0..200 {
            write(&mut store, (n * 37) % 200, false);
        }
        assert_eq!(store.version_index_len(), 0);
        let mut steps = 0;
        while !store.eviction_order_ready() {
            store.extend_eviction_order(7);
            // Behind, ahead of and at the step, plus keys that come and go.
            write(&mut store, (steps * 53) % 220, steps % 3 == 0);
            write(&mut store, steps * 7, false);
            steps += 1;
        }
        assert!((29..60).contains(&steps), "{steps}");
        let mut rebuilt = store.clone();
        rebuilt.rebuild_version_index();
        assert_eq!(store.by_version, rebuilt.by_version);
        assert_eq!(store.eviction_victim(10), rebuilt.eviction_victim(10));
    }

    #[test]
    fn version_index_rebuilds_after_recovery() {
        let mut store = OwnerStore::default();
        for (off, key) in [(1_u64, "a"), (2, "b"), (3, "c")] {
            store.apply_prepared(off, PreparedMutation::Replace(row(key)));
        }
        assert_eq!(store.eviction_victim(2).map(|(k, _)| k), Some("a".into()));
        let mut recovered: OwnerStore =
            serde_json::from_str(&serde_json::to_string(&store).unwrap()).unwrap();
        assert_eq!(recovered.version_index_len(), 0);
        recovered.apply_prepared(4, PreparedMutation::Replace(row("a")));
        assert_eq!(recovered.eviction_victim(2), Some(("b".into(), 2)));
        assert_eq!(recovered.version_index_len(), recovered.primary_key_count());
    }

    #[test]
    fn history_free_store_matches_the_tracked_state_without_per_offset_history() {
        let mut tracked = OwnerStore::default();
        let mut free = OwnerStore::default().without_history();
        for off in 1..=1_000_u64 {
            let p = if off % 7 == 0 {
                PreparedMutation::Delete {
                    key: format!("k{}", (off - 1) % 50),
                }
            } else {
                PreparedMutation::Replace(row(&format!("k{}", off % 50)))
            };
            tracked.apply_prepared(off, p.clone());
            free.apply_prepared(off, p);
        }
        assert_eq!(free.state_digest(), tracked.state_digest());
        assert_eq!(free.committed_offset(), 1_000);
        assert!(free.applied_offsets.is_empty() && free.event_log.is_empty());
        assert!(free.has_applied_offset(1) && free.has_applied_offset(1_000));
        assert!(!free.has_applied_offset(0) && !free.has_applied_offset(1_001));
        let copy = tracked.clone_without_history();
        assert!(!copy.keeps_history() && copy.event_log.is_empty());
        assert_eq!(copy.state_digest(), tracked.state_digest());
        let json = serde_json::to_string(&free).unwrap();
        assert!(json.len() < serde_json::to_string(&tracked).unwrap().len() / 4);
    }

    #[test]
    fn prune_history_drops_stale_offsets() {
        let mut store = OwnerStore::default();
        for off in 1..=5_u64 {
            store.apply_prepared(off, PreparedMutation::Replace(row(&format!("k{off}"))));
        }
        store.prune_history_before(4);
        assert!(!store.applied_offsets.contains_key(&1));
        assert!(store.applied_offsets.contains_key(&4));
        assert!(store.event_log.iter().all(|e| e.offset >= 3));
    }

    #[test]
    fn prune_history_budget_slices_work_across_calls() {
        let mut store = OwnerStore::default();
        for off in 1..=20_u64 {
            store.apply_prepared(off, PreparedMutation::Replace(row(&format!("k{off}"))));
        }
        store.prune_history_before_budget(15, 3);
        assert!(!store.applied_offsets.is_empty());
        let remaining_before = store.applied_offsets.len();
        store.prune_history_before_budget(15, 100);
        assert!(store.applied_offsets.len() < remaining_before);
        assert!(store.event_log.iter().all(|e| e.offset >= 14));
    }
}

#[cfg(test)]
mod broker_inplace_tests {
    use super::*;
    use crate::patch::PatchOp;
    use crate::record::StateMutation;

    fn splitmix64(mut x: u64) -> u64 {
        x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = x;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn row(key: &str, seed: u64) -> OrderRow {
        OrderRow {
            key: key.to_string(),
            region: ["EMEA", "AMER", "APAC"][(seed % 3) as usize].into(),
            status: ["WORKING", "FILLED", "CANCELLED"][((seed >> 3) % 3) as usize].into(),
            filled: Some(((seed >> 8) % 1000) as i64),
        }
    }

    #[test]
    fn broker_reuses_displaced_buffers_without_aliasing_history() {
        let mut store = OwnerStore::default().without_history();
        let (mut spare, mut hint) = (None, None);
        let mut reference = store.clone();
        let mut log = Vec::new();
        for offset in 1..=500 {
            let key = if offset % 2 == 0 { "A" } else { "B" };
            let mut next = row(key, offset);
            if offset == 30 {
                next.region = "wide".repeat(200);
            }
            let op = StateMutation::Replace(next);
            let recycled = spare.as_ref().map(|r: &OrderRow| r.key.as_ptr());
            let prepared = store.try_prepare_reusing(&op, &mut spare).unwrap().unwrap();
            if let (Some(ptr), PreparedMutation::Replace(r)) = (recycled, &prepared) {
                assert_eq!(r.key.as_ptr(), ptr);
            }
            let expected = reference.try_prepare(&op).unwrap().unwrap();
            reference.apply_prepared_reference(offset, expected);
            store.apply_prepared_recycling(offset, prepared, &mut hint, &mut spare);
            assert_eq!(store.row(key), reference.row(key));
            assert_eq!(store.version_of(key), Some(offset));
            if offset >= 3 {
                assert_eq!(spare.is_some(), offset != 32);
            }
            log.push(op);
        }
        assert!(store
            .try_prepare_reusing(&StateMutation::Replace(row("", 1)), &mut spare)
            .is_err());
        assert!(spare.is_some());
        assert!(matches!(&log[29], StateMutation::Replace(r) if r.region.len() == 800));
    }

    #[test]
    fn broker_hint_rejects_wrong_key_and_reused_slot() {
        let mut store = OwnerStore::default().without_history();
        let mut hint = None;
        for (offset, key) in [(1, "A"), (2, "A"), (3, "B"), (4, "B")] {
            store.apply_prepared_for_broker_with_hint(
                offset,
                PreparedMutation::Replace(row(key, offset)),
                &mut hint,
            );
        }
        let old_b = hint.expect("second replace obtains the handle");
        store.apply_prepared_for_broker_with_hint(
            5,
            PreparedMutation::Replace(row("A", 5)),
            &mut hint,
        );
        assert_eq!(store.row("B"), Some(&row("B", 4)));
        assert_ne!(hint, Some(old_b));
        store.apply_prepared_for_broker_discarding_event(
            6,
            PreparedMutation::Delete { key: "B".into() },
        );
        store.apply_prepared_for_broker_discarding_event(7, PreparedMutation::Replace(row("C", 7)));
        hint = Some(old_b);
        store.apply_prepared_for_broker_with_hint(
            8,
            PreparedMutation::Replace(row("B", 8)),
            &mut hint,
        );
        assert_eq!(store.row("C"), Some(&row("C", 7)));
        assert_eq!(store.row("B"), Some(&row("B", 8)));
        assert_eq!(store.version_of("B"), Some(8));
        assert_eq!(store.version_of("C"), Some(7));
        hint = Some(crate::RowHandle {
            slot: u32::MAX,
            generation: 0,
        });
        store.apply_prepared_for_broker_with_hint(
            9,
            PreparedMutation::Replace(row("B", 9)),
            &mut hint,
        );
        assert_eq!(store.row("B"), Some(&row("B", 9)));
        // Public table access can change the stored row independently of its lookup key.
        store.primary.get_mut("B").unwrap().key = "C".into();
        store.apply_prepared_for_broker_with_hint(
            10,
            PreparedMutation::Replace(row("C", 10)),
            &mut hint,
        );
        assert_eq!(store.version_of("B"), Some(9));
        assert_eq!(store.row("C"), Some(&row("C", 10)));
    }

    fn apply_reference(
        store: &mut OwnerStore,
        offset: u64,
        prepared: PreparedMutation,
    ) -> EventRecord {
        store.apply_prepared_reference(offset, prepared)
    }

    fn apply_broker(
        store: &mut OwnerStore,
        offset: u64,
        prepared: PreparedMutation,
    ) -> EventRecord {
        store.apply_prepared_for_broker(offset, prepared)
    }

    fn apply_broker_discarding(store: &mut OwnerStore, offset: u64, prepared: PreparedMutation) {
        store.apply_prepared_for_broker_discarding_event(offset, prepared);
    }

    fn assert_stores_match(fast: &OwnerStore, reference: &OwnerStore, at: u64) {
        assert_eq!(
            fast.state_digest(),
            reference.state_digest(),
            "state digest mismatch at offset {at}"
        );
        assert_eq!(
            fast.committed_offset(),
            reference.committed_offset(),
            "committed_offset mismatch at {at}"
        );
        assert_eq!(fast.primary, reference.primary, "primary mismatch at {at}");
        assert_eq!(
            fast.versions, reference.versions,
            "versions mismatch at {at}"
        );
        assert_eq!(
            fast.pending_expire, reference.pending_expire,
            "pending_expire mismatch at {at}"
        );
    }

    #[test]
    fn broker_inplace_matches_reference_on_randomized_trace() {
        let mut fast = OwnerStore::default().without_history();
        let mut reference = OwnerStore::default().without_history();
        let mut seed = 0x91_u64;
        let mut offset = 0u64;
        const OPS: u64 = 50_000;
        const KEYS: u64 = 400;

        for step in 1..=OPS {
            seed = splitmix64(seed);
            let key = format!("K{}", seed % KEYS);
            let prepared = match seed % 29 {
                0 => PreparedMutation::Delete { key: key.clone() },
                1 => {
                    let scheduled = reference.version_of(&key).unwrap_or(0);
                    if scheduled > 0
                        && reference.primary.contains_key(&key)
                        && reference.versions.get(&key).copied() == Some(scheduled)
                    {
                        PreparedMutation::Expire { key: key.clone() }
                    } else {
                        continue;
                    }
                }
                2..=5 => {
                    if !reference.primary.contains_key(&key) {
                        continue;
                    }
                    let live = reference.version_of(&key).unwrap();
                    let patch = StateMutation::Patch {
                        key: key.clone(),
                        base_version: live,
                        ops: vec![PatchOp::Increment {
                            field: "filled".into(),
                            delta: (seed % 7) as i64 + 1,
                        }],
                    };
                    match reference.try_prepare(&patch).unwrap() {
                        Some(p) => p,
                        None => continue,
                    }
                }
                _ => PreparedMutation::Replace(row(&key, seed)),
            };

            if let PreparedMutation::Delete { .. } | PreparedMutation::Expire { .. } = &prepared {
                if !reference.primary.contains_key(&key) {
                    continue;
                }
            }

            offset += 1;
            let ev_ref = apply_reference(&mut reference, offset, prepared.clone());
            let ev_fast = apply_broker(&mut fast, offset, prepared);
            assert_eq!(ev_ref, ev_fast, "event mismatch step {step}");

            if step % 500 == 0 {
                assert_stores_match(&fast, &reference, offset);
            }
        }
        assert_stores_match(&fast, &reference, offset);
    }

    #[test]
    fn broker_inplace_hot_key_99_percent_replace() {
        let mut fast = OwnerStore::default().without_history();
        let mut reference = OwnerStore::default().without_history();
        let hot = "HOT-ORD";
        let mut offset = 0u64;
        for i in 0..20u64 {
            offset += 1;
            let p = PreparedMutation::Replace(row(&format!("cold{i:03}"), i));
            apply_reference(&mut reference, offset, p.clone());
            apply_broker(&mut fast, offset, p);
        }
        for round in 0..25_000u64 {
            offset += 1;
            let p = if round % 100 == 0 {
                PreparedMutation::Replace(row(&format!("side{}", round % 50), round))
            } else {
                PreparedMutation::Replace(row(hot, round))
            };
            apply_reference(&mut reference, offset, p.clone());
            apply_broker(&mut fast, offset, p);
        }
        assert_stores_match(&fast, &reference, offset);
        assert!(reference.row(hot).is_some());
    }

    #[test]
    fn broker_fast_path_falls_back_when_history_or_index() {
        let mut with_history = OwnerStore::default();
        let mut reference = OwnerStore::default();
        let key = "k1";
        let off = 1;
        let p = PreparedMutation::Replace(row(key, 1));
        apply_reference(&mut reference, off, p.clone());
        with_history.apply_prepared_for_broker(off, p);
        assert_stores_match(&with_history, &reference, off);

        let mut indexed = OwnerStore::default().without_history();
        let mut ref2 = OwnerStore::default().without_history();
        indexed.maintain_eviction_order();
        for off in 1..=5u64 {
            let p = PreparedMutation::Replace(row(&format!("k{off}"), off));
            apply_reference(&mut ref2, off, p.clone());
            indexed.apply_prepared_for_broker(off, p);
        }
        assert_stores_match(&indexed, &ref2, 5);
        assert!(indexed.eviction_order_ready());
    }

    #[test]
    fn tracked_history_fast_and_reference_event_digests_match() {
        let mut fast = OwnerStore::default();
        let mut reference = OwnerStore::default();
        let mut seed = 99_u64;
        let mut offset = 0u64;
        for _ in 0..2_000 {
            seed = splitmix64(seed);
            let key = format!("K{}", seed % 80);
            let p = PreparedMutation::Replace(row(&key, seed));
            offset += 1;
            apply_reference(&mut reference, offset, p.clone());
            // History on: always reference path.
            fast.apply_prepared_for_broker(offset, p);
        }
        assert_stores_match(&fast, &reference, offset);
        assert_eq!(fast.event_digest(), reference.event_digest());
    }

    #[test]
    fn broker_discarding_matches_reference_on_randomized_trace() {
        let mut fast = OwnerStore::default().without_history();
        let mut reference = OwnerStore::default().without_history();
        let mut seed = 0x4e9f_u64;
        let mut offset = 0u64;
        const OPS: u64 = 50_000;
        const KEYS: u64 = 400;

        for step in 1..=OPS {
            seed = splitmix64(seed);
            let key = format!("K{}", seed % KEYS);
            let prepared = match seed % 29 {
                0 => PreparedMutation::Delete { key: key.clone() },
                1 => {
                    let scheduled = reference.version_of(&key).unwrap_or(0);
                    if scheduled > 0
                        && reference.primary.contains_key(&key)
                        && reference.versions.get(&key).copied() == Some(scheduled)
                    {
                        PreparedMutation::Expire { key: key.clone() }
                    } else {
                        continue;
                    }
                }
                2..=5 => {
                    if !reference.primary.contains_key(&key) {
                        continue;
                    }
                    let live = reference.version_of(&key).unwrap();
                    let patch = StateMutation::Patch {
                        key: key.clone(),
                        base_version: live,
                        ops: vec![PatchOp::Increment {
                            field: "filled".into(),
                            delta: (seed % 7) as i64 + 1,
                        }],
                    };
                    match reference.try_prepare(&patch).unwrap() {
                        Some(p) => p,
                        None => continue,
                    }
                }
                _ => PreparedMutation::Replace(row(&key, seed)),
            };

            if let PreparedMutation::Delete { .. } | PreparedMutation::Expire { .. } = &prepared {
                if !reference.primary.contains_key(&key) {
                    continue;
                }
            }

            offset += 1;
            apply_reference(&mut reference, offset, prepared.clone());
            apply_broker_discarding(&mut fast, offset, prepared);

            if step % 500 == 0 {
                assert_stores_match(&fast, &reference, offset);
            }
        }
        assert_stores_match(&fast, &reference, offset);
    }

    #[test]
    fn broker_discarding_through_eviction_index_build() {
        let mut fast = OwnerStore::default().without_history();
        let mut reference = OwnerStore::default().without_history();
        let mut offset = 0u64;
        for n in 0..250_u64 {
            offset += 1;
            let key = format!("k{:03}", n % 120);
            let p = PreparedMutation::Replace(row(&key, n));
            apply_reference(&mut reference, offset, p.clone());
            apply_broker_discarding(&mut fast, offset, p);
            if n % 9 == 0 && !fast.eviction_order_ready() {
                fast.extend_eviction_order(11);
                reference.extend_eviction_order(11);
            }
        }
        while !fast.eviction_order_ready() {
            fast.extend_eviction_order(20);
            reference.extend_eviction_order(20);
        }
        assert_stores_match(&fast, &reference, offset);
        assert_eq!(fast.eviction_victim(40), reference.eviction_victim(40));
    }

    #[test]
    fn broker_discarding_insert_then_hot_replace() {
        let mut fast = OwnerStore::default().without_history();
        let mut reference = OwnerStore::default().without_history();
        let key = "brand-new";
        let mut offset = 0u64;
        offset += 1;
        let p = PreparedMutation::Replace(row(key, 1));
        apply_reference(&mut reference, offset, p.clone());
        apply_broker_discarding(&mut fast, offset, p);
        assert_stores_match(&fast, &reference, offset);
        for round in 2..=5_000u64 {
            offset += 1;
            let p = PreparedMutation::Replace(row(key, round));
            apply_reference(&mut reference, offset, p.clone());
            apply_broker_discarding(&mut fast, offset, p);
        }
        assert_stores_match(&fast, &reference, offset);
        assert_eq!(reference.version_of(key), Some(offset));
    }

    #[test]
    fn broker_discarding_expiration_and_pending_timer_cancel() {
        let mut fast = OwnerStore::default().without_history();
        let mut reference = OwnerStore::default().without_history();
        let key = "ttl-key";
        let mut offset = 0u64;
        offset += 1;
        let p = PreparedMutation::Replace(row(key, 1));
        apply_reference(&mut reference, offset, p.clone());
        apply_broker_discarding(&mut fast, offset, p);
        reference.schedule_expire(key, offset);
        fast.schedule_expire(key, offset);

        for round in 2..=20u64 {
            offset += 1;
            if round == 10 {
                let exp = PreparedMutation::Expire {
                    key: key.to_string(),
                };
                apply_reference(&mut reference, offset, exp.clone());
                apply_broker_discarding(&mut fast, offset, exp);
            } else {
                let p = PreparedMutation::Replace(row(key, round));
                apply_reference(&mut reference, offset, p.clone());
                apply_broker_discarding(&mut fast, offset, p);
                assert!(!fast.pending_expire.contains_key(key));
            }
        }
        assert_stores_match(&fast, &reference, offset);
    }

    #[test]
    fn broker_discarding_overlapping_snapshot_failover() {
        let mut live = OwnerStore::default().without_history();
        let mut reference = OwnerStore::default().without_history();
        let mut offset = 0u64;
        let mut seed = 0xfa11_u64;

        for step in 1..=8_000_u64 {
            seed = splitmix64(seed);
            let key = format!("S{}", seed % 90);
            offset += 1;
            let p = if step % 40 == 0 {
                PreparedMutation::Delete { key: key.clone() }
            } else {
                PreparedMutation::Replace(row(&key, seed))
            };
            if matches!(p, PreparedMutation::Delete { .. }) && !reference.primary.contains_key(&key)
            {
                offset -= 1;
                continue;
            }
            apply_reference(&mut reference, offset, p.clone());
            apply_broker_discarding(&mut live, offset, p);

            if step % 1_000 == 0 {
                let checkpoint: OwnerStore =
                    serde_json::from_str(&serde_json::to_string(&live).unwrap()).unwrap();
                assert_eq!(checkpoint.state_digest(), live.state_digest());
                assert_stores_match(&checkpoint, &reference, offset);
                live = checkpoint;
            }
        }
        assert_stores_match(&live, &reference, offset);
    }
}
