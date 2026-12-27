//! Share immutable ordered change metadata across compatible live wire readers (issue #128).
//!
//! Issue #168 (D2–D5): lease-counted shared ranges stay compact through session credit
//! admission and expand once on the session writer.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
#[cfg(not(test))]
use std::sync::OnceLock;

use crate::frame::{ChangeBody, OutFrame, SubscriptionWireIdentity};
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

/// End-to-end shared fan-out ranges with session-writer expansion (issue #168 D2–D5).
fn parse_fanout_range_lease_enabled() -> bool {
    match std::env::var("VOLTS_SHARED_FANOUT_RANGE_LEASE")
        .ok()
        .as_deref()
        .map(str::trim)
    {
        None | Some("") | Some("1") | Some("true") | Some("TRUE") | Some("yes") | Some("on") => {
            true
        }
        Some("0") | Some("false") | Some("FALSE") | Some("no") | Some("off") => false,
        Some(other) => !other.eq_ignore_ascii_case("false") && other != "0",
    }
}

pub(crate) fn shared_fanout_range_lease_enabled() -> bool {
    #[cfg(not(test))]
    {
        static ON: OnceLock<bool> = OnceLock::new();
        *ON.get_or_init(parse_fanout_range_lease_enabled)
    }
    #[cfg(test)]
    {
        parse_fanout_range_lease_enabled()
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

    pub(crate) fn to_frame_wire(
        &self,
        wire: &Arc<SubscriptionWireIdentity>,
        dseq: u64,
    ) -> OutFrame {
        self.to_change_body()
            .into_frame_wire(wire, dseq, self.key.clone())
    }
}

/// Immutable sealed entries shared across subscribers; freed when all range leases drop.
#[derive(Debug)]
pub(crate) struct SharedFanoutBlockInner {
    pub generation: u64,
    pub entries: Vec<SharedChangeEntry>,
    leases: AtomicUsize,
}

impl SharedFanoutBlockInner {
    pub(crate) fn entry(&self, idx: u16) -> Option<&SharedChangeEntry> {
        self.entries.get(idx as usize)
    }

    pub(crate) fn acquire_lease(&self) {
        self.leases.fetch_add(1, Ordering::AcqRel);
    }

    pub(crate) fn release_lease(&self) {
        self.leases.fetch_sub(1, Ordering::AcqRel);
    }

    pub(crate) fn outstanding_leases(&self) -> usize {
        self.leases.load(Ordering::Acquire)
    }
}

/// Handoff payload for one subscriber slice of a shared block (D3 credit admission).
#[derive(Debug)]
pub(crate) struct SharedFanoutRangeItem {
    pub block: Arc<SharedFanoutBlockInner>,
    pub start: u16,
    pub end: u16,
    pub base_dseq: u64,
    #[allow(dead_code)]
    pub wire_gen: u64,
    pub wire: Arc<SubscriptionWireIdentity>,
}

impl SharedFanoutRangeItem {
    pub(crate) fn new(
        block: Arc<SharedFanoutBlockInner>,
        start: u16,
        end: u16,
        base_dseq: u64,
        wire_gen: u64,
        wire: Arc<SubscriptionWireIdentity>,
    ) -> Self {
        block.acquire_lease();
        Self {
            block,
            start,
            end,
            base_dseq,
            wire_gen,
            wire,
        }
    }

    pub(crate) fn logical_frames(&self) -> usize {
        usize::from(self.end.saturating_sub(self.start))
    }

    pub(crate) fn frame_at(&self, index: u16) -> Option<OutFrame> {
        let entry = self.block.entry(index)?;
        let dseq = self.base_dseq + (index - self.start) as u64;
        Some(entry.to_frame_wire(&self.wire, dseq))
    }

    pub(crate) fn wire_bytes(&self) -> usize {
        let mut total = 0usize;
        for i in self.start..self.end {
            let Some(entry) = self.block.entry(i) else {
                break;
            };
            let dseq = self.base_dseq + (i - self.start) as u64;
            total += entry.to_frame_wire(&self.wire, dseq).len();
        }
        total
    }

    pub(crate) fn last_admitted_offset(&self) -> Option<u64> {
        let last = self.end.checked_sub(1)?;
        self.block.entry(last).map(|e| e.offset)
    }
}

impl Clone for SharedFanoutRangeItem {
    fn clone(&self) -> Self {
        Self::new(
            self.block.clone(),
            self.start,
            self.end,
            self.base_dseq,
            self.wire_gen,
            self.wire.clone(),
        )
    }
}

impl Drop for SharedFanoutRangeItem {
    fn drop(&mut self) {
        self.block.release_lease();
    }
}

/// A slice of a sealed block still to hand off to one reader (metadata only; no block lease).
#[derive(Debug, Clone)]
pub(crate) struct FanoutRange {
    pub block: Option<Arc<SharedFanoutBlockInner>>,
    pub generation: u64,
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

/// Bounded retention for shadow-mode diagnostics (issue #168 D7d).
pub(crate) const SHADOW_SAMPLE_CAP: usize = 256;

#[derive(Debug, Default)]
pub(crate) struct SharedOrderedFanout {
    pub block_generation: u64,
    pub open: Vec<SharedChangeEntry>,
    sealed: Vec<Arc<SharedFanoutBlockInner>>,
    pub slots: HashMap<usize, SlotFanoutState>,
    pub shadow: Vec<ShadowTuple>,
    pub shadow_overflow: u64,
    /// Conservative hint: any slot may hold open or queued fanout ranges (issue F17 D1b).
    may_have_ranges: bool,
}

#[cfg(test)]
pub static FINISH_SCANS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

#[cfg(test)]
pub mod fanout_test_hooks {
    use std::sync::atomic::{AtomicUsize, Ordering};

    pub static TRY_EMIT_CAPACITY_PROBES: AtomicUsize = AtomicUsize::new(0);
    pub static FLUSH_INDEX_COLLECTS: AtomicUsize = AtomicUsize::new(0);
    pub static FLUSH_SWEEP_SKIPS: AtomicUsize = AtomicUsize::new(0);

    pub fn reset() {
        TRY_EMIT_CAPACITY_PROBES.store(0, Ordering::Relaxed);
        FLUSH_INDEX_COLLECTS.store(0, Ordering::Relaxed);
        FLUSH_SWEEP_SKIPS.store(0, Ordering::Relaxed);
        super::FINISH_SCANS.store(0, Ordering::Relaxed);
    }

    pub fn always_sweep() -> bool {
        matches!(
            std::env::var("VOLTS_TEST_FANOUT_ALWAYS_SWEEP")
                .ok()
                .as_deref(),
            Some("1")
        )
    }

    pub fn note_capacity_probe() {
        TRY_EMIT_CAPACITY_PROBES.fetch_add(1, Ordering::Relaxed);
    }

    pub fn note_flush_index_collect() {
        FLUSH_INDEX_COLLECTS.fetch_add(1, Ordering::Relaxed);
    }

    pub fn note_flush_sweep_skipped() {
        FLUSH_SWEEP_SKIPS.fetch_add(1, Ordering::Relaxed);
    }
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

#[cfg(test)]
pub(crate) fn test_fanout_block(entries: Vec<SharedChangeEntry>) -> Arc<SharedFanoutBlockInner> {
    Arc::new(SharedFanoutBlockInner {
        generation: 1,
        entries,
        leases: AtomicUsize::new(0),
    })
}

impl SharedOrderedFanout {
    pub fn alloc_wire_gen() -> u64 {
        WIRE_GEN.fetch_add(1, Ordering::Relaxed)
    }

    pub(crate) fn slots_idle(&self) -> bool {
        self.slots
            .values()
            .all(|st| st.open_count == 0 && st.queued.is_empty())
    }

    fn note_range_activity(&mut self) {
        self.may_have_ranges = true;
    }

    fn flush_sweep_needed(&self) -> bool {
        #[cfg(test)]
        if fanout_test_hooks::always_sweep() {
            return true;
        }
        self.may_have_ranges
    }

    /// Returns true when the end-of-publish all-slot sweep can be skipped.
    pub(crate) fn skip_idle_flush(&self) -> bool {
        if self.flush_sweep_needed() {
            return false;
        }
        debug_assert!(
            self.slots_idle(),
            "may_have_ranges false requires zero open entries and empty queues on every slot"
        );
        true
    }

    pub(crate) fn finish_flush_sweep(&mut self) {
        #[cfg(test)]
        FINISH_SCANS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if self.slots_idle() {
            self.may_have_ranges = false;
        }
    }

    #[cfg(test)]
    pub(crate) fn test_may_have_ranges_flag(&self) -> bool {
        self.may_have_ranges
    }

    #[cfg(test)]
    pub(crate) fn test_queue_range(&mut self, idx: usize, range: FanoutRange) {
        self.note_range_activity();
        if let Some(st) = self.slots.get_mut(&idx) {
            st.queued.push_back(range);
        }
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
        self.note_range_activity();
        let entries = std::mem::take(&mut self.open);
        let generation = self.block_generation;
        let block = Arc::new(SharedFanoutBlockInner {
            generation,
            entries,
            leases: AtomicUsize::new(0),
        });
        self.sealed.push(block.clone());
        self.tag_ranges_with_block(generation, &block);
        for st in self.slots.values_mut() {
            if st.open_count == 0 {
                continue;
            }
            st.queued.push_back(FanoutRange {
                block: Some(block.clone()),
                generation,
                start: st.open_start,
                end: st.open_start.saturating_add(st.open_count),
                base_dseq: st.open_base_dseq,
                wire_gen: st.wire_gen,
            });
            st.open_count = 0;
        }
        self.trim_sealed();
    }

    fn tag_ranges_with_block(&mut self, generation: u64, block: &Arc<SharedFanoutBlockInner>) {
        for st in self.slots.values_mut() {
            for range in &mut st.queued {
                if range.generation == generation && range.block.is_none() {
                    range.block = Some(block.clone());
                }
            }
        }
    }

    fn block_for_generation_readonly(
        &self,
        generation: u64,
    ) -> Option<Arc<SharedFanoutBlockInner>> {
        self.sealed
            .iter()
            .rfind(|b| b.generation == generation)
            .cloned()
    }

    fn clear_block_refs_for_generation(&mut self, generation: u64) {
        for st in self.slots.values_mut() {
            for range in &mut st.queued {
                if range.generation == generation {
                    range.block = None;
                }
            }
        }
    }

    fn trim_sealed(&mut self) {
        while self.sealed.len() > 16 {
            if self
                .sealed
                .first()
                .is_some_and(|b| b.outstanding_leases() == 0)
            {
                let generation = self.sealed[0].generation;
                self.sealed.remove(0);
                self.clear_block_refs_for_generation(generation);
            } else {
                break;
            }
        }
        while self.sealed.len() > 16 {
            let mut removed = false;
            for i in (0..self.sealed.len()).rev() {
                let block = &self.sealed[i];
                if block.outstanding_leases() > 0 {
                    continue;
                }
                let pinned = self
                    .slots
                    .values()
                    .flat_map(|st| &st.queued)
                    .any(|r| r.block.as_ref().is_some_and(|b| Arc::ptr_eq(b, block)));
                if pinned {
                    continue;
                }
                let generation = block.generation;
                let range_pending = self
                    .slots
                    .values()
                    .flat_map(|st| &st.queued)
                    .any(|r| r.generation == generation && r.start < r.end);
                if range_pending {
                    continue;
                }
                self.sealed.remove(i);
                self.clear_block_refs_for_generation(generation);
                removed = true;
                break;
            }
            if !removed {
                break;
            }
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
        let generation = self.block_generation;
        let block = if self.open.is_empty() {
            self.block_for_generation_readonly(generation)
        } else {
            None
        };
        let Some(st) = self.slots.get_mut(&idx) else {
            return;
        };
        if st.open_count == 0 {
            return;
        }
        st.queued.push_back(FanoutRange {
            block,
            generation,
            start: st.open_start,
            end: st.open_start.saturating_add(st.open_count),
            base_dseq: st.open_base_dseq,
            wire_gen: st.wire_gen,
        });
        st.open_count = 0;
    }

    pub fn begin_open_admission(&mut self, idx: usize, entry_idx: u16, dseq: u64, wire_gen: u64) {
        self.note_range_activity();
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

    fn ensure_sealed_for_generation(&mut self, generation: u64) {
        if generation == self.block_generation && !self.open.is_empty() {
            self.seal_open_block(true);
        }
    }

    pub fn resolve_range_entry(&self, range: &FanoutRange, i: u16) -> Option<SharedChangeEntry> {
        if let Some(block) = &range.block {
            return block.entry(i).cloned();
        }
        if range.generation == self.block_generation {
            return self.open.get(i as usize).cloned();
        }
        self.sealed
            .iter()
            .rfind(|b| b.generation == range.generation)?
            .entry(i)
            .cloned()
    }

    pub fn block_for_range(&mut self, range: &FanoutRange) -> Option<Arc<SharedFanoutBlockInner>> {
        if let Some(block) = &range.block {
            return Some(block.clone());
        }
        self.ensure_sealed_for_generation(range.generation);
        let block = self.block_for_generation_readonly(range.generation)?;
        Some(block)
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
        if self.shadow.len() >= SHADOW_SAMPLE_CAP {
            self.shadow_overflow = self.shadow_overflow.saturating_add(1);
            return;
        }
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

    #[test]
    fn range_lease_drop_releases_block() {
        let mut fanout = SharedOrderedFanout::default();
        fanout.push_open_entry(SharedChangeEntry {
            offset: 1,
            upsert: true,
            delta: false,
            body: Arc::from("\"data\":{}}"),
            key: Arc::from("k"),
        });
        fanout.seal_open_block(true);
        let block = fanout.sealed[0].clone();
        block.acquire_lease();
        assert_eq!(block.outstanding_leases(), 1);
        block.release_lease();
        assert_eq!(block.outstanding_leases(), 0);
    }

    #[test]
    fn shadow_recording_is_bounded_with_overflow_counter() {
        let mut fanout = SharedOrderedFanout::default();
        let change = ChangeBody {
            offset: 1,
            upsert: true,
            delta: false,
            body: Arc::from("{\"n\":1}"),
        };
        for i in 0..SHADOW_SAMPLE_CAP + 10 {
            fanout.record_shadow("s", 1, 1, i as u64, &change);
        }
        assert_eq!(fanout.shadow.len(), SHADOW_SAMPLE_CAP);
        assert_eq!(fanout.shadow_overflow, 10);
    }

    #[test]
    fn may_have_ranges_clears_after_idle_sweep() {
        let mut fanout = SharedOrderedFanout::default();
        fanout.register_slot(0, 1, true);
        assert!(!fanout.may_have_ranges);
        fanout.begin_open_admission(0, 0, 1, 1);
        assert!(fanout.may_have_ranges);
        fanout.seal_slot_open(0);
        assert!(
            fanout.slots.get(&0).is_some_and(|st| !st.queued.is_empty()),
            "sealed open range must queue"
        );
        fanout.pop_range(0);
        assert!(fanout.slots_idle());
        fanout.finish_flush_sweep();
        assert!(!fanout.may_have_ranges);
        assert!(fanout.skip_idle_flush());
    }

    #[test]
    fn skip_idle_flush_debug_asserts_empty_slots() {
        let fanout = SharedOrderedFanout::default();
        assert!(fanout.skip_idle_flush());
    }

    #[test]
    fn trim_sealed_reclaims_unleased_blocks_when_reader_stalls() {
        use crate::frame::SubscriptionWireIdentity;
        let mut fanout = SharedOrderedFanout::default();
        fanout.register_slot(0, 1, true);
        for gen in 0..20u64 {
            fanout.push_open_entry(SharedChangeEntry {
                offset: gen,
                upsert: true,
                delta: false,
                body: Arc::from("\"n\":1}"),
                key: Arc::from("k"),
            });
            fanout.seal_open_block(true);
        }
        assert!(fanout.sealed.len() <= 16);
        let stalled = fanout.sealed[0].clone();
        let wire = SubscriptionWireIdentity::intern(&Arc::from("\"s\""), &Arc::from("\"d\""), 1);
        let lease = SharedFanoutRangeItem::new(stalled.clone(), 0, 1, 1, 1, wire);
        assert_eq!(stalled.outstanding_leases(), 1);
        fanout.seal_open_block(true);
        assert!(
            fanout.sealed.len() <= 16,
            "unleased tail blocks must be reclaimed while one lease remains"
        );
        drop(lease);
        assert_eq!(stalled.outstanding_leases(), 0);
    }
}
