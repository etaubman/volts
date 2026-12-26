//! Share immutable ordered change metadata across compatible live wire readers (issue #128).

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
#[cfg(not(test))]
use std::sync::OnceLock;

use crate::frame::ChangeBody;
use crate::subscriber_delivery::{
    is_protected_topic, is_quote_topic, DeliverySink, SlowClientAction, SlowClientPolicy,
    SlowClientState, SESSION_BATCH_FRAME_TARGET,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FanoutMode {
    Disabled,
    Enabled,
    Shadow,
}

fn parse_fanout_mode() -> FanoutMode {
    match std::env::var("VOLTS_SHARED_ORDERED_FANOUT")
        .ok()
        .as_deref()
        .map(str::trim)
    {
        None | Some("") | Some("1") | Some("true") | Some("TRUE") | Some("yes") | Some("on") => {
            FanoutMode::Enabled
        }
        Some("0") | Some("false") | Some("FALSE") | Some("no") | Some("off") => {
            FanoutMode::Disabled
        }
        Some("shadow") | Some("SHADOW") => FanoutMode::Shadow,
        Some(other) if other.eq_ignore_ascii_case("false") || other == "0" => FanoutMode::Disabled,
        Some(other) if other.eq_ignore_ascii_case("shadow") => FanoutMode::Shadow,
        Some(_) => FanoutMode::Enabled,
    }
}

pub(crate) fn fanout_mode() -> FanoutMode {
    #[cfg(not(test))]
    {
        static MODE: OnceLock<FanoutMode> = OnceLock::new();
        *MODE.get_or_init(parse_fanout_mode)
    }
    #[cfg(test)]
    {
        parse_fanout_mode()
    }
}

pub(crate) fn policy_is_non_lossy(policy: SlowClientPolicy) -> bool {
    policy.action == SlowClientAction::Disconnect && policy.backlog > 0
}

/// One row in a sealed shared block.
#[derive(Debug, Clone)]
pub(crate) struct SharedChangeEntry {
    pub offset: u64,
    pub upsert: bool,
    pub delta: bool,
    pub body: Arc<str>,
    pub key: Arc<str>,
}

impl SharedChangeEntry {
    pub(crate) fn from_change(change: &ChangeBody, key: Arc<str>) -> Self {
        Self {
            offset: change.offset,
            upsert: change.upsert,
            delta: change.delta,
            body: change.body.clone(),
            key,
        }
    }

    pub(crate) fn to_change_body(&self) -> ChangeBody {
        ChangeBody {
            offset: self.offset,
            upsert: self.upsert,
            delta: self.delta,
            body: self.body.clone(),
        }
    }
}

#[derive(Debug)]
struct SealedBlock {
    generation: u64,
    entries: Arc<Vec<SharedChangeEntry>>,
}

/// A slice of a sealed block still to hand off to one reader.
#[derive(Debug, Clone)]
pub(crate) struct FanoutRange {
    pub block_generation: u64,
    pub start: u16,
    pub end: u16,
    pub base_dseq: u64,
    pub wire_gen: u64,
}

#[derive(Debug, Default)]
pub(crate) struct SlotFanoutState {
    pub wire_gen: u64,
    #[allow(dead_code)]
    pub eligible: bool,
    pub queued: VecDeque<FanoutRange>,
    pub open_start: u16,
    pub open_count: u16,
    pub open_base_dseq: u64,
}

#[derive(Debug, Default)]
pub(crate) struct SharedOrderedFanout {
    pub block_generation: u64,
    pub open: Vec<SharedChangeEntry>,
    sealed: Vec<SealedBlock>,
    pub slots: HashMap<usize, SlotFanoutState>,
    pub shadow: Vec<ShadowTuple>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ShadowTuple {
    pub sid: String,
    pub wire_gen: u64,
    pub epoch: u32,
    pub dseq: u64,
    pub offset: u64,
    pub upsert: bool,
    pub payload: Arc<str>,
}

static WIRE_GEN: AtomicU64 = AtomicU64::new(1);

impl SharedOrderedFanout {
    pub fn alloc_wire_gen() -> u64 {
        WIRE_GEN.fetch_add(1, Ordering::Relaxed)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn slot_eligible(
        topic: &str,
        generation: &str,
        is_view: bool,
        delta: bool,
        has_select: bool,
        has_conflate: bool,
        snapshot_active: bool,
        slow: &SlowClientState,
        sink: &Option<DeliverySink>,
        filter_match_all: bool,
    ) -> bool {
        if fanout_mode() == FanoutMode::Disabled {
            return false;
        }
        if is_protected_topic(topic) || is_quote_topic(topic) {
            return false;
        }
        if generation.is_empty() {
            return false;
        }
        if is_view || delta || has_select || has_conflate || snapshot_active {
            return false;
        }
        if !filter_match_all {
            return false;
        }
        if slow.catchup_len() > 0 || slow.backlog_len() > 0 || slow.disconnected {
            return false;
        }
        if !policy_is_non_lossy(slow.policy) {
            return false;
        }
        matches!(sink, Some(DeliverySink::WireQueue(_)))
    }

    pub fn register_slot(&mut self, idx: usize, wire_gen: u64, eligible: bool) {
        self.slots.insert(
            idx,
            SlotFanoutState {
                wire_gen,
                eligible,
                ..SlotFanoutState::default()
            },
        );
    }

    pub fn invalidate_slot(&mut self, idx: usize) {
        self.slots.remove(&idx);
    }

    pub fn bump_block_generation(&mut self) {
        self.seal_open_block(true);
        self.block_generation = self.block_generation.wrapping_add(1);
    }

    pub fn seal_open_block(&mut self, force: bool) {
        if self.open.is_empty() {
            return;
        }
        if !force && self.open.len() < SESSION_BATCH_FRAME_TARGET {
            return;
        }
        let entries = Arc::new(std::mem::take(&mut self.open));
        let generation = self.block_generation;
        self.sealed.push(SealedBlock {
            generation,
            entries,
        });
        for st in self.slots.values_mut() {
            if st.open_count == 0 {
                continue;
            }
            st.queued.push_back(FanoutRange {
                block_generation: generation,
                start: st.open_start,
                end: st.open_start.saturating_add(st.open_count),
                base_dseq: st.open_base_dseq,
                wire_gen: st.wire_gen,
            });
            st.open_count = 0;
        }
        self.trim_sealed();
    }

    fn trim_sealed(&mut self) {
        if self.sealed.len() > 16 {
            self.sealed.drain(..self.sealed.len() - 16);
        }
    }

    pub fn push_open_entry(&mut self, entry: SharedChangeEntry) -> u16 {
        if self.open.len() >= SESSION_BATCH_FRAME_TARGET {
            self.seal_open_block(true);
        }
        self.open.push(entry);
        (self.open.len() - 1) as u16
    }

    pub fn open_entry_count(&self) -> u16 {
        self.open.len() as u16
    }

    pub fn open_last_entry(&self) -> Option<&SharedChangeEntry> {
        self.open.last()
    }

    pub fn seal_slot_open(&mut self, idx: usize) {
        let Some(st) = self.slots.get_mut(&idx) else {
            return;
        };
        if st.open_count == 0 {
            return;
        }
        st.queued.push_back(FanoutRange {
            block_generation: self.block_generation,
            start: st.open_start,
            end: st.open_start.saturating_add(st.open_count),
            base_dseq: st.open_base_dseq,
            wire_gen: st.wire_gen,
        });
        st.open_count = 0;
    }

    pub fn begin_open_admission(&mut self, idx: usize, entry_idx: u16, dseq: u64, wire_gen: u64) {
        let needs_seal = self
            .slots
            .get(&idx)
            .is_some_and(|st| st.open_count > 0 && st.open_start + st.open_count != entry_idx);
        if needs_seal {
            self.seal_slot_open(idx);
        }
        let Some(st) = self.slots.get_mut(&idx) else {
            return;
        };
        if st.open_count == 0 {
            st.open_start = entry_idx;
            st.open_base_dseq = dseq;
        }
        st.open_count += 1;
        st.wire_gen = wire_gen;
    }

    pub fn resolve_range_entry(&self, range: &FanoutRange, i: u16) -> Option<SharedChangeEntry> {
        if range.block_generation == self.block_generation {
            return self.open.get(i as usize).cloned();
        }
        let block = self
            .sealed
            .iter()
            .find(|b| b.generation == range.block_generation)?;
        block.entries.get(i as usize).cloned()
    }

    pub fn peek_range(&self, idx: usize, wire_gen: u64) -> Option<FanoutRange> {
        let st = self.slots.get(&idx)?;
        let front = st.queued.front()?;
        if front.wire_gen != wire_gen {
            return None;
        }
        Some(front.clone())
    }

    pub fn pop_range(&mut self, idx: usize) {
        if let Some(st) = self.slots.get_mut(&idx) {
            st.queued.pop_front();
        }
    }

    pub fn advance_range(&mut self, idx: usize, sent: u16) {
        let Some(st) = self.slots.get_mut(&idx) else {
            return;
        };
        let Some(front) = st.queued.front_mut() else {
            return;
        };
        front.start += sent;
        front.base_dseq += sent as u64;
    }

    pub fn record_shadow(
        &mut self,
        sid: &str,
        wire_gen: u64,
        epoch: u32,
        dseq: u64,
        change: &ChangeBody,
    ) {
        self.shadow.push(ShadowTuple {
            sid: sid.to_string(),
            wire_gen,
            epoch,
            dseq,
            offset: change.offset,
            upsert: change.upsert,
            payload: change.body.clone(),
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sealed_block_splits_at_frame_target() {
        let mut fanout = SharedOrderedFanout::default();
        for n in 0..SESSION_BATCH_FRAME_TARGET {
            fanout.push_open_entry(SharedChangeEntry {
                offset: n as u64,
                upsert: true,
                delta: false,
                body: Arc::from(format!("\"n\":{n}}}")),
                key: Arc::from("k"),
            });
        }
        fanout.seal_open_block(false);
        assert_eq!(fanout.sealed.len(), 1);
        assert!(fanout.open.is_empty());
    }
}
