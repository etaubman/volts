//! Ready-only subscriber drain scheduling and capacity wake bookkeeping (issue #129).

use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashSet, VecDeque};
use std::time::Instant;

use crate::conflation::Conflator;
use crate::runtime_tuning::ready_only_scheduling;
use crate::subscriber_delivery::{DeliverySink, SubscriberOutbound};

/// Next timed work for one subscription slot (conflation window deadline).
#[derive(Debug, Clone, Eq, PartialEq)]
struct TimedSlot {
    at: Instant,
    wire_gen: u64,
    slot: usize,
}

impl Ord for TimedSlot {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .at
            .cmp(&self.at)
            .then_with(|| other.wire_gen.cmp(&self.wire_gen))
            .then_with(|| other.slot.cmp(&self.slot))
    }
}

impl PartialOrd for TimedSlot {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[derive(Debug, Default)]
pub(crate) struct SubscriberSchedule {
    ready: VecDeque<usize>,
    ready_mark: HashSet<usize>,
    timed: BinaryHeap<TimedSlot>,
    capacity_blocked: HashSet<usize>,
    blocked_gen: Vec<u64>,
}

impl SubscriberSchedule {
    pub(crate) fn ensure_blocked_gens(&mut self, slots: usize) {
        if self.blocked_gen.len() < slots {
            self.blocked_gen.resize(slots, 0);
        }
    }

    pub(crate) fn clear_slot(&mut self, slot: usize) {
        self.ready_mark.remove(&slot);
        self.ready.retain(|s| *s != slot);
        self.capacity_blocked.remove(&slot);
        self.timed.retain(|t| t.slot != slot);
    }

    #[allow(dead_code)]
    pub(crate) fn note_slot_dirty(&mut self, slot: usize) {
        if !ready_only_scheduling() {
            return;
        }
        self.enqueue_ready(slot);
    }

    fn enqueue_ready(&mut self, slot: usize) {
        if self.ready_mark.insert(slot) {
            self.ready.push_back(slot);
        }
        self.capacity_blocked.remove(&slot);
    }

    pub(crate) fn pop_ready(&mut self) -> Option<usize> {
        while let Some(slot) = self.ready.pop_front() {
            self.ready_mark.remove(&slot);
            if self.capacity_blocked.contains(&slot) {
                continue;
            }
            return Some(slot);
        }
        None
    }

    pub(crate) fn requeue_ready(&mut self, slot: usize) {
        if ready_only_scheduling() && !self.capacity_blocked.contains(&slot) {
            self.enqueue_ready(slot);
        }
    }

    pub(crate) fn note_capacity_blocked(
        &mut self,
        slot: usize,
        sink: &DeliverySink,
        slots_len: usize,
    ) {
        if !ready_only_scheduling() {
            return;
        }
        self.ensure_blocked_gens(slots_len);
        self.ready_mark.remove(&slot);
        self.ready.retain(|s| *s != slot);
        self.capacity_blocked.insert(slot);
        if slot < self.blocked_gen.len() {
            // Arm before reading generation so a concurrent wake cannot be missed.
            let gen = sink.capacity_generation();
            self.blocked_gen[slot] = gen;
        }
    }

    pub(crate) fn refresh_capacity_blocked(
        &mut self,
        slot: usize,
        sink: &DeliverySink,
        outbound: &SubscriberOutbound,
        topic: &str,
    ) -> bool {
        if !self.capacity_blocked.contains(&slot) {
            return false;
        }
        let gen = sink.capacity_generation();
        let armed = self.blocked_gen.get(slot).copied().unwrap_or(0);
        if gen != armed || outbound.has_room_reserving(topic, sink, 0) {
            self.capacity_blocked.remove(&slot);
            self.enqueue_ready(slot);
            return true;
        }
        false
    }

    #[allow(dead_code)]
    pub(crate) fn rebuild_timed<F>(&mut self, slots: usize, mut window_at: F)
    where
        F: FnMut(usize) -> Option<(Instant, u64)>,
    {
        self.timed.clear();
        for slot in 0..slots {
            if let Some((at, wire_gen)) = window_at(slot) {
                self.timed.push(TimedSlot { at, wire_gen, slot });
            }
        }
    }

    #[allow(dead_code)]
    pub(crate) fn note_timed(&mut self, slot: usize, at: Instant, wire_gen: u64) {
        if ready_only_scheduling() {
            self.timed.push(TimedSlot { at, wire_gen, slot });
        }
    }

    pub(crate) fn earliest_timed(&self) -> Option<Instant> {
        self.timed.peek().map(|t| t.at)
    }

    #[allow(dead_code)]
    pub(crate) fn is_capacity_blocked(&self, slot: usize) -> bool {
        self.capacity_blocked.contains(&slot)
    }

    pub(crate) fn rebuild_ready<F>(&mut self, slots: usize, mut runnable: F)
    where
        F: FnMut(usize) -> bool,
    {
        self.ready.clear();
        self.ready_mark.clear();
        for slot in 0..slots {
            if runnable(slot) {
                self.enqueue_ready(slot);
            }
        }
    }

    #[allow(dead_code)]
    pub(crate) fn drop_stale_timed(&mut self, slot: usize, wire_gen: u64) {
        if self.timed.is_empty() {
            return;
        }
        let rest: Vec<_> = self
            .timed
            .drain()
            .filter(|t| t.slot != slot || t.wire_gen == wire_gen)
            .collect();
        self.timed.extend(rest);
    }
}

/// Whether a slot can drain held or conflated work right now.
pub(crate) fn slot_drain_runnable(
    snapshot_active: bool,
    sink: Option<&DeliverySink>,
    outbound: &SubscriberOutbound,
    topic: &str,
    conflate: Option<&Conflator>,
    backlog_len: usize,
) -> bool {
    if snapshot_active {
        return false;
    }
    let Some(sink) = sink else {
        return false;
    };
    if !outbound.has_room_reserving(topic, sink, 0) {
        return false;
    }
    if backlog_len > 0 {
        return true;
    }
    if let Some(c) = conflate {
        if c.is_closed() && c.has_sendable() {
            return true;
        }
    }
    false
}

/// Whether [`Engine::tick`] should touch this slot (ready drain or due conflation close).
pub(crate) fn slot_tick_work(
    snapshot_active: bool,
    sink: Option<&DeliverySink>,
    outbound: &SubscriberOutbound,
    topic: &str,
    conflate: Option<&Conflator>,
    backlog_len: usize,
    now: Instant,
) -> bool {
    slot_drain_runnable(
        snapshot_active,
        sink,
        outbound,
        topic,
        conflate,
        backlog_len,
    ) || slot_has_timed_work(snapshot_active, conflate, backlog_len, now)
        || conflate.is_some_and(|c| c.is_close_in_progress())
}

/// Whether a slot still has timer-driven work (open conflation window, etc.).
pub(crate) fn slot_has_timed_work(
    snapshot_active: bool,
    conflate: Option<&Conflator>,
    backlog_len: usize,
    now: Instant,
) -> bool {
    if snapshot_active {
        return false;
    }
    if backlog_len > 0 {
        return false;
    }
    let Some(c) = conflate else {
        return false;
    };
    if c.is_close_in_progress() {
        return true;
    }
    if c.open_keys() == 0 {
        return false;
    }
    c.window_closes_at()
        .is_some_and(|at| now >= at || c.open_keys() >= c.options.max_keys)
}
