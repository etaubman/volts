use std::collections::BTreeMap;

use crate::filter::Filter;
use crate::oracle::{AppliedTransition, MaterializedRow};
use crate::record::StateMutation;
use crate::store::{transitions_for_mutation, OwnerStore, PreparedMutation};

/// Reference model for handing a reader from snapshot to live delivery.
///
/// A clone fixes the row image at `cut` while the owner continues to commit.
/// Save the computed transitions for later writes, since re-evaluating their
/// keys against the final store would lose intermediate filter exits.
#[derive(Debug)]
pub struct SnapshotHandoff {
    pub cut: u64,
    pinned: OwnerStore,
    buffered: Vec<(u64, Vec<AppliedTransition>)>,
    snapshot_rows: Vec<MaterializedRow>,
    live: bool,
}

impl SnapshotHandoff {
    pub fn begin(store: &OwnerStore, filter: &Filter) -> Self {
        let cut = store.committed_offset();
        let pinned = store.clone();
        let snapshot_rows: Vec<_> = pinned
            .visible_rows(filter)
            .into_iter()
            .map(|row| MaterializedRow {
                key: row.key.clone(),
                version: pinned.version_of(&row.key).unwrap_or(0),
                filled: row.filled_qty(),
            })
            .collect();
        Self {
            cut,
            pinned,
            buffered: Vec::new(),
            snapshot_rows,
            live: false,
        }
    }

    pub fn snapshot_rows(&self) -> &[MaterializedRow] {
        &self.snapshot_rows
    }

    pub fn is_live(&self) -> bool {
        self.live
    }

    /// Buffer live commits while the snapshot is held (offsets strictly > cut).
    pub fn observe_commit(
        &mut self,
        store: &OwnerStore,
        offset: u64,
        prepared: &PreparedMutation,
        filter: &Filter,
        transitions: Vec<AppliedTransition>,
    ) {
        if offset <= self.cut || self.live {
            return;
        }
        let _ = (store, prepared, filter);
        self.buffered.push((offset, transitions));
    }

    /// Expose completed dataset atomically, then drain buffered tail in order.
    pub fn complete_and_drain(&mut self, filter: &Filter) -> Vec<AppliedTransition> {
        self.live = true;
        let mut out = Vec::new();
        self.buffered.sort_by_key(|(o, _)| *o);
        for (_offset, mut ts) in self.buffered.drain(..) {
            out.append(&mut ts);
        }
        let _ = filter;
        out
    }

    /// Validate snapshot equals pinned cut.
    pub fn validate_snapshot(&self, filter: &Filter, got: &[MaterializedRow]) -> bool {
        let expected: Vec<_> = self
            .pinned
            .visible_rows(filter)
            .into_iter()
            .map(|row| MaterializedRow {
                key: row.key.clone(),
                version: self.pinned.version_of(&row.key).unwrap_or(0),
                filled: row.filled_qty(),
            })
            .collect();
        expected == got
    }
}

/// Replay helper for V06 — apply mutations while optionally holding a snapshot open.
pub struct SnapshotReplayer {
    pub store: OwnerStore,
    pub filter: Filter,
    pub handoff: Option<SnapshotHandoff>,
}

impl SnapshotReplayer {
    pub fn new(filter: Filter) -> Self {
        Self {
            store: OwnerStore::default(),
            filter,
            handoff: None,
        }
    }

    /// Pin a new cut. Opening again replaces any unfinished handoff.
    pub fn open_snapshot(&mut self) {
        self.handoff = Some(SnapshotHandoff::begin(&self.store, &self.filter));
    }

    /// Return the transitions computed for this write. While a snapshot is
    /// open, the handoff buffers a copy. A simulated subscriber should apply
    /// that copy at close and avoid counting the immediate result twice.
    pub fn commit(&mut self, offset: u64, mutation: StateMutation) -> Vec<AppliedTransition> {
        if self.store.has_applied_offset(offset) {
            return vec![];
        }
        if offset != self.store.committed_offset() + 1 {
            return vec![];
        }
        let Some(prepared) = self.store.try_prepare(&mutation).ok().flatten() else {
            return vec![];
        };
        let transitions = transitions_for_mutation(&self.store, &self.filter, offset, &prepared);
        if let Some(h) = self.handoff.as_mut() {
            if !h.is_live() && offset > h.cut {
                let transitions_clone = transitions.clone();
                h.observe_commit(
                    &self.store,
                    offset,
                    &prepared,
                    &self.filter,
                    transitions_clone,
                );
            }
        }
        self.store.apply_prepared(offset, prepared);
        transitions
    }

    /// Take the buffered tail once. `None` means no snapshot was open.
    pub fn close_snapshot(&mut self) -> Option<Vec<AppliedTransition>> {
        let mut h = self.handoff.take()?;
        Some(h.complete_and_drain(&self.filter))
    }

    pub fn materialized(&self) -> BTreeMap<String, MaterializedRow> {
        let mut out = BTreeMap::new();
        for row in self.store.visible_rows(&self.filter) {
            out.insert(
                row.key.clone(),
                MaterializedRow {
                    key: row.key.clone(),
                    version: self.store.version_of(&row.key).unwrap_or(0),
                    filled: row.filled_qty(),
                },
            );
        }
        out
    }
}
