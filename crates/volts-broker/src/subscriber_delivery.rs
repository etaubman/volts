//! Per-subscriber outbound path: bounded backlogs, one ordered latest-by-key queue
//! (`conflate` and `td.quotes`), and the catch-up barrier behind snapshots and replays.

use std::cell::UnsafeCell;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
#[cfg(not(test))]
use std::sync::OnceLock;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use serde_json::Value;
use tokio::sync::mpsc::{self, error::TrySendError};
use tokio::sync::Notify;

use crate::frame::{ChangeBody, OutFrame, SubscriptionWireIdentity};
use crate::shared_ordered_fanout::SharedFanoutRangeItem;

/// Logical frames per handoff batch and byte bound before closing a partial batch.
pub(crate) const SESSION_BATCH_FRAME_TARGET: usize = 8;
pub(crate) const SESSION_BATCH_BYTE_TARGET: usize = 16 * 1024;
pub(crate) const SESSION_BATCH_AGE_GUARD: std::time::Duration = std::time::Duration::from_micros(8);

/// Whether a live subscription may use the session batch lane after snapshot catch-up.
#[allow(clippy::too_many_arguments)]
pub(crate) fn session_batch_slot_ready(
    topic: &str,
    generation: &str,
    is_view: bool,
    delta: bool,
    has_select: bool,
    has_conflate: bool,
    snapshot_active: bool,
    slow: &SlowClientState,
    filter_match_all: bool,
) -> bool {
    if !session_batch_handoff_enabled() {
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
    slow.policy.action == SlowClientAction::Disconnect && slow.policy.backlog > 0
}

fn parse_session_batch_handoff_enabled() -> bool {
    match std::env::var("VOLTS_SESSION_BATCH_HANDOFF")
        .ok()
        .as_deref()
        .map(str::trim)
    {
        None | Some("") => false,
        Some("1") | Some("true") | Some("TRUE") | Some("yes") | Some("on") => true,
        Some("0") | Some("false") | Some("FALSE") | Some("no") | Some("off") => false,
        Some(other) => !other.eq_ignore_ascii_case("false") && other != "0",
    }
}

fn parse_session_ring_handoff_enabled() -> bool {
    match std::env::var("VOLTS_SESSION_RING_HANDOFF")
        .ok()
        .as_deref()
        .map(str::trim)
    {
        None | Some("") => SESSION_RING_HANDOFF_DEFAULT,
        Some("1") | Some("true") | Some("TRUE") | Some("yes") | Some("on") => true,
        Some("0") | Some("false") | Some("FALSE") | Some("no") | Some("off") => false,
        Some(other) => !other.eq_ignore_ascii_case("false") && other != "0",
    }
}

fn session_batch_handoff_enabled() -> bool {
    #[cfg(not(test))]
    {
        static ON: OnceLock<bool> = OnceLock::new();
        *ON.get_or_init(parse_session_batch_handoff_enabled)
    }
    #[cfg(test)]
    {
        parse_session_batch_handoff_enabled()
    }
}

fn session_ring_handoff_enabled() -> bool {
    #[cfg(not(test))]
    {
        static ON: OnceLock<bool> = OnceLock::new();
        *ON.get_or_init(parse_session_ring_handoff_enabled)
    }
    #[cfg(test)]
    {
        parse_session_ring_handoff_enabled()
    }
}

/// Compile-time default for the session ring handoff (set from local stress bench A/B).
const SESSION_RING_HANDOFF_DEFAULT: bool = true;

// Producer and consumer publish their own sequence on separate cache lines.
// Round up for adjacent-line prefetch on the desktop target.
#[derive(Debug)]
#[repr(align(128))]
struct RingCursor(AtomicUsize);

/// Bounded single-producer / single-consumer handoff queue for session wire lanes (issue #160).
#[derive(Debug)]
pub(crate) struct SessionWireRing {
    slots: Box<[UnsafeCell<Option<WireQueueItem>>]>,
    capacity: usize,
    head: RingCursor,
    tail: RingCursor,
    closed: AtomicBool,
    wake: Notify,
}

// SAFETY: one producer thread and one consumer task own `tail` and `head` respectively.
unsafe impl Send for SessionWireRing {}
unsafe impl Sync for SessionWireRing {}

impl SessionWireRing {
    fn new(capacity: usize) -> Self {
        let cap = capacity.max(1);
        let slots = (0..cap)
            .map(|_| UnsafeCell::new(None))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            slots,
            capacity: cap,
            head: RingCursor(AtomicUsize::new(0)),
            tail: RingCursor(AtomicUsize::new(0)),
            closed: AtomicBool::new(false),
            wake: Notify::new(),
        }
    }

    fn occupied(&self) -> usize {
        let tail = self.tail.0.load(Ordering::Acquire);
        let head = self.head.0.load(Ordering::Acquire);
        tail.wrapping_sub(head)
    }

    fn free_slots(&self) -> usize {
        self.capacity.saturating_sub(self.occupied())
    }

    fn try_push(&self, item: WireQueueItem) -> Result<(), WireQueueItem> {
        if self.closed.load(Ordering::Acquire) {
            return Err(item);
        }
        let head = self.head.0.load(Ordering::Acquire);
        let tail = self.tail.0.load(Ordering::Relaxed);
        if tail.wrapping_sub(head) >= self.capacity {
            return Err(item);
        }
        let idx = tail % self.capacity;
        // SAFETY: `tail` is owned by the producer; the slot is empty until we publish `tail`.
        unsafe {
            *self.slots[idx].get() = Some(item);
        }
        self.tail.0.store(tail.wrapping_add(1), Ordering::Release);
        self.wake.notify_one();
        Ok(())
    }

    fn try_pop(&self) -> Option<WireQueueItem> {
        let tail = self.tail.0.load(Ordering::Acquire);
        let head = self.head.0.load(Ordering::Relaxed);
        if head == tail {
            return None;
        }
        let idx = head % self.capacity;
        // SAFETY: `head` is owned by the consumer; the slot was published by the producer.
        let item = unsafe { (*self.slots[idx].get()).take() };
        self.head.0.store(head.wrapping_add(1), Ordering::Release);
        item
    }

    fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.wake.notify_one();
        self.wake.notify_waiters();
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    fn wake(&self) -> &Notify {
        &self.wake
    }
}

impl Drop for SessionWireRing {
    fn drop(&mut self) {
        self.close();
        while self.try_pop().is_some() {}
    }
}

#[derive(Debug)]
enum WireHandoffProducer {
    Mpsc(mpsc::Sender<WireQueueItem>),
    Ring(Arc<SessionWireRing>),
}

impl WireHandoffProducer {
    fn is_closed(&self) -> bool {
        match self {
            Self::Mpsc(tx) => tx.is_closed(),
            Self::Ring(ring) => ring.is_closed(),
        }
    }

    fn free_physical_slots(&self) -> usize {
        match self {
            Self::Mpsc(tx) => tx.capacity(),
            Self::Ring(ring) => ring.free_slots(),
        }
    }

    fn max_physical_slots(&self) -> usize {
        match self {
            Self::Mpsc(tx) => tx.max_capacity(),
            Self::Ring(ring) => ring.capacity,
        }
    }

    #[allow(clippy::result_large_err)]
    fn try_send(
        &self,
        item: WireQueueItem,
    ) -> Result<(), tokio::sync::mpsc::error::TrySendError<WireQueueItem>> {
        match self {
            Self::Mpsc(tx) => tx.try_send(item),
            Self::Ring(ring) => match ring.try_push(item) {
                Ok(()) => Ok(()),
                Err(item) if ring.is_closed() => Err(TrySendError::Closed(item)),
                Err(item) => Err(TrySendError::Full(item)),
            },
        }
    }
}

impl Drop for WireHandoffProducer {
    fn drop(&mut self) {
        if let Self::Ring(ring) = self {
            ring.close();
        }
    }
}

/// Consumer end of a session wire lane (MPSC channel or single-owner ring).
#[derive(Debug)]
pub(crate) enum WireQueueHandoffRx {
    Mpsc(mpsc::Receiver<WireQueueItem>),
    Ring(Arc<SessionWireRing>),
}

impl WireQueueHandoffRx {
    pub(crate) fn try_recv(&mut self) -> Result<WireQueueItem, mpsc::error::TryRecvError> {
        match self {
            Self::Mpsc(rx) => rx.try_recv(),
            Self::Ring(ring) => match ring.try_pop() {
                Some(item) => Ok(item),
                // Closing can race the first empty read. Drain the last publication
                // after acquiring the producer's close before declaring EOF.
                None if ring.is_closed() => ring
                    .try_pop()
                    .ok_or(mpsc::error::TryRecvError::Disconnected),
                None => Err(mpsc::error::TryRecvError::Empty),
            },
        }
    }

    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Mpsc(rx) => rx.len(),
            Self::Ring(ring) => ring.occupied(),
        }
    }

    // A promoted lane wakes the session for *sealed work*, not necessarily for
    // a physical ring slot. Only the session may publish those slots. Refill on
    // empty for both ready-prefix drains and the async wait, in FIFO order.
    fn try_recv_session(
        &mut self,
        lane: Option<&WireQueueLane>,
    ) -> Result<WireQueueItem, mpsc::error::TryRecvError> {
        match self.try_recv() {
            Err(mpsc::error::TryRecvError::Empty) if matches!(self, Self::Ring(_)) => {
                if let Some(lane) = lane {
                    lane.refill_session_ring();
                }
                self.try_recv()
            }
            result => result,
        }
    }

    pub(crate) async fn recv_item(
        &mut self,
        lane: Option<&WireQueueLane>,
    ) -> Option<WireQueueItem> {
        if let Self::Mpsc(rx) = self {
            return rx.recv().await;
        }
        loop {
            match self.try_recv_session(lane) {
                Ok(item) => return Some(item),
                Err(mpsc::error::TryRecvError::Disconnected) => return None,
                Err(mpsc::error::TryRecvError::Empty) => {}
            }
            // There is one waiter. notify_one stores a permit if the topic
            // seals a batch between the empty check and polling notified().
            if let Self::Ring(ring) = self {
                ring.wake().notified().await;
            }
        }
    }
}

impl Drop for WireQueueHandoffRx {
    fn drop(&mut self) {
        if let Self::Ring(ring) = self {
            ring.close();
        }
    }
}

/// One item on a session wire lane: a single frame, a committed batch, or a leased shared
/// fan-out slice (expanded on the session writer — issue #168 D4).
#[derive(Debug)]
pub(crate) enum WireQueueItem {
    Single(OutFrame),
    Batch(Vec<OutFrame>),
    SharedRange(SharedFanoutRangeItem),
}

impl Clone for WireQueueItem {
    fn clone(&self) -> Self {
        match self {
            Self::Single(f) => Self::Single(f.clone()),
            Self::Batch(v) => Self::Batch(v.clone()),
            Self::SharedRange(r) => Self::SharedRange(r.clone()),
        }
    }
}

impl WireQueueItem {
    pub(crate) fn logical_frames(&self) -> usize {
        match self {
            Self::Single(_) => 1,
            Self::Batch(b) => b.len().max(1),
            Self::SharedRange(r) => r.logical_frames().max(1),
        }
    }

    /// Expand to individual frames (tests and legacy-only lanes).
    pub(crate) fn expand_frames(&self) -> Vec<OutFrame> {
        match self {
            Self::Single(f) => vec![f.clone()],
            Self::Batch(b) => b.clone(),
            Self::SharedRange(r) => {
                let mut out = Vec::with_capacity(r.logical_frames());
                for i in r.start..r.end {
                    if let Some(frame) = r.frame_at(i) {
                        out.push(frame);
                    }
                }
                out
            }
        }
    }
}

/// Producer side of a session wire lane with synchronous credit reservation.
#[derive(Debug)]
pub(crate) struct WireQueueLane {
    handoff: WireHandoffProducer,
    max_logical: usize,
    logical_queued: AtomicUsize,
    staged: Mutex<WireStaging>,
    /// Mirror of staged frame count for lock-free depth reads on ring lanes (issue #160).
    staged_frames: AtomicUsize,
    ring_handoff: bool,
    legacy_only: AtomicBool,
    bytes_queued: AtomicUsize,
    max_bytes: usize,
    /// Bumped when consumer progress may have opened send room (issue #129).
    writable_gen: AtomicU64,
    /// When set, only the session task may push into the SPSC ring (issue #168 D7a).
    session_ring_producer: AtomicBool,
    /// Frames sealed on the topic owner while [`Self::session_ring_producer`] is set.
    deferred_handoffs: Mutex<VecDeque<WireQueueItem>>,
}

#[derive(Debug, Default)]
struct WireStaging {
    frames: Vec<OutFrame>,
    bytes: usize,
    oldest: Option<Instant>,
}

#[derive(Debug, Default)]
pub(crate) struct WireQueueLaneStats {
    pub batches_committed: u64,
    pub singles_committed: u64,
    pub frames_committed: u64,
    pub batch_frames_sum: u64,
}

impl WireQueueLane {
    pub(crate) fn pair(capacity: usize, max_bytes: usize) -> (Arc<Self>, WireQueueHandoffRx) {
        let cap = capacity.max(1);
        let max_bytes = max_bytes.max(SESSION_BATCH_BYTE_TARGET);
        let ring_handoff = session_ring_handoff_enabled();
        let (handoff, rx) = if ring_handoff {
            let ring = Arc::new(SessionWireRing::new(cap));
            (
                WireHandoffProducer::Ring(ring.clone()),
                WireQueueHandoffRx::Ring(ring),
            )
        } else {
            let (tx, rx) = mpsc::channel(cap);
            (WireHandoffProducer::Mpsc(tx), WireQueueHandoffRx::Mpsc(rx))
        };
        let lane = Arc::new(Self {
            handoff,
            max_logical: cap,
            logical_queued: AtomicUsize::new(0),
            staged: Mutex::new(WireStaging::default()),
            staged_frames: AtomicUsize::new(0),
            ring_handoff,
            legacy_only: AtomicBool::new(false),
            bytes_queued: AtomicUsize::new(0),
            max_bytes,
            writable_gen: AtomicU64::new(0),
            session_ring_producer: AtomicBool::new(false),
            deferred_handoffs: Mutex::new(VecDeque::new()),
        });
        (lane, rx)
    }

    /// Transfer ring push ownership to the session writer task (batched normal lane).
    pub(crate) fn set_session_ring_producer(&self, session: bool) {
        let was = self.session_ring_producer.swap(session, Ordering::AcqRel);
        if was && !session {
            let mut stats = None;
            self.drain_deferred_handoffs(&mut stats, true);
            let _ = self.drain_staging(true, &mut stats, true);
        }
        self.writable_gen.fetch_add(1, Ordering::Release);
        self.handoff_ring_wake();
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn session_ring_producer_active(&self) -> bool {
        self.session_ring_producer.load(Ordering::Acquire)
    }

    /// The topic owner seals staging. A concurrent session must never take
    /// newer staged frames ahead of the already sealed deferred FIFO.
    pub(crate) fn refill_session_ring(&self) {
        if self.ring_handoff && self.session_ring_producer_active() {
            self.drain_deferred_handoffs(&mut None, true);
        }
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn deferred_handoff_frames(&self) -> usize {
        self.deferred_handoffs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .map(WireQueueItem::logical_frames)
            .sum()
    }

    #[cfg(test)]
    pub(crate) fn staged_frame_count(&self) -> usize {
        self.staged_len_for_depth()
    }

    pub(crate) fn session_batch_globally_enabled() -> bool {
        session_batch_handoff_enabled()
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn uses_ring_handoff(&self) -> bool {
        self.ring_handoff
    }

    fn publish_staged_len(&self, len: usize) {
        if self.ring_handoff {
            self.staged_frames.store(len, Ordering::Release);
        }
    }

    fn staged_len_for_depth(&self) -> usize {
        if self.ring_handoff {
            self.staged_frames.load(Ordering::Acquire)
        } else {
            self.staged
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .frames
                .len()
        }
    }

    pub(crate) fn fence_legacy_only(&self) {
        self.legacy_only.store(true, Ordering::Release);
        self.flush_staged(true);
    }

    pub(crate) fn logical_depth(&self) -> usize {
        self.logical_queued.load(Ordering::Acquire) + self.staged_len_for_depth()
    }

    pub(crate) fn physical_capacity(&self) -> usize {
        self.handoff.free_physical_slots()
    }

    pub(crate) fn physical_max_capacity(&self) -> usize {
        self.handoff.max_physical_slots()
    }

    pub(crate) fn free_admission_slots(&self, reserve: usize) -> usize {
        if self.handoff.is_closed() {
            return 0;
        }
        let staged_len = self.staged_len_for_depth();
        self.free_logical(staged_len)
            .min(self.physical_capacity())
            .saturating_sub(reserve)
    }

    fn free_logical(&self, staged_len: usize) -> usize {
        self.max_logical
            .saturating_sub(self.logical_queued.load(Ordering::Acquire) + staged_len)
    }

    fn wire_barrier(frame: &OutFrame) -> bool {
        frame.closes_session_batch()
    }

    fn frame_bytes(frame: &OutFrame) -> usize {
        frame.len()
    }

    fn should_close(staging: &WireStaging, legacy_only: bool) -> bool {
        if staging.frames.is_empty() {
            return false;
        }
        if legacy_only {
            return true;
        }
        if staging.frames.len() >= SESSION_BATCH_FRAME_TARGET {
            return true;
        }
        if staging.bytes >= SESSION_BATCH_BYTE_TARGET {
            return true;
        }
        if let Some(oldest) = staging.oldest {
            if oldest.elapsed() >= SESSION_BATCH_AGE_GUARD {
                return true;
            }
        }
        false
    }

    fn handoff_ring_wake(&self) {
        if let WireHandoffProducer::Ring(ring) = &self.handoff {
            ring.wake().notify_one();
        }
    }

    fn defer_to_session_handoff(
        &self,
        item: WireQueueItem,
        stats: &mut Option<&mut WireQueueLaneStats>,
    ) -> Result<(), WireQueueItem> {
        let logical = item.logical_frames();
        let bytes: usize = match &item {
            WireQueueItem::Single(f) => Self::frame_bytes(f),
            WireQueueItem::Batch(v) => v.iter().map(Self::frame_bytes).sum(),
            WireQueueItem::SharedRange(r) => r.wire_bytes(),
        };
        if self.logical_queued.load(Ordering::Acquire) + logical > self.max_logical {
            return Err(item);
        }
        if self.bytes_queued.load(Ordering::Acquire) + bytes > self.max_bytes {
            return Err(item);
        }
        self.logical_queued.fetch_add(logical, Ordering::AcqRel);
        self.bytes_queued.fetch_add(bytes, Ordering::AcqRel);
        self.deferred_handoffs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push_back(item);
        self.writable_gen.fetch_add(1, Ordering::Release);
        self.handoff_ring_wake();
        if let Some(s) = stats.as_deref_mut() {
            match logical {
                1 => {
                    s.singles_committed += 1;
                    s.frames_committed += 1;
                }
                n => {
                    s.batches_committed += 1;
                    s.batch_frames_sum += n as u64;
                    s.frames_committed += n as u64;
                }
            }
        }
        Ok(())
    }

    fn push_handoff_physical(&self, item: WireQueueItem) -> Result<(), WireQueueItem> {
        match self.handoff.try_send(item) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(item) | TrySendError::Closed(item)) => Err(item),
        }
    }

    fn drain_deferred_handoffs(
        &self,
        _stats: &mut Option<&mut WireQueueLaneStats>,
        session_producer: bool,
    ) {
        if self.ring_handoff
            && self.session_ring_producer.load(Ordering::Acquire)
            && !session_producer
        {
            return;
        }
        loop {
            let item = {
                let mut guard = self
                    .deferred_handoffs
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                guard.pop_front()
            };
            let Some(item) = item else {
                return;
            };
            match self.push_handoff_physical(item) {
                Ok(()) => {
                    self.writable_gen.fetch_add(1, Ordering::Release);
                }
                Err(item) => {
                    let mut guard = self
                        .deferred_handoffs
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    guard.push_front(item);
                    return;
                }
            }
        }
    }

    fn try_commit_item(
        &self,
        item: WireQueueItem,
        stats: &mut Option<&mut WireQueueLaneStats>,
        session_producer: bool,
    ) -> Result<(), WireQueueItem> {
        if self.ring_handoff
            && self.session_ring_producer.load(Ordering::Acquire)
            && !session_producer
        {
            return self.defer_to_session_handoff(item, stats);
        }
        let legacy_only = self.legacy_only.load(Ordering::Acquire);
        let item = if legacy_only {
            match item {
                WireQueueItem::SharedRange(r) => {
                    let frames = WireQueueItem::SharedRange(r).expand_frames();
                    if frames.len() == 1 {
                        WireQueueItem::Single(frames.into_iter().next().expect("one"))
                    } else {
                        WireQueueItem::Batch(frames)
                    }
                }
                other => other,
            }
        } else {
            item
        };
        let logical = item.logical_frames();
        let bytes: usize = match &item {
            WireQueueItem::Single(f) => Self::frame_bytes(f),
            WireQueueItem::Batch(v) => v.iter().map(Self::frame_bytes).sum(),
            WireQueueItem::SharedRange(r) => r.wire_bytes(),
        };
        if self.handoff.free_physical_slots() == 0 {
            return Err(item);
        }
        if self.logical_queued.load(Ordering::Acquire) + logical > self.max_logical {
            return Err(item);
        }
        if self.bytes_queued.load(Ordering::Acquire) + bytes > self.max_bytes {
            return Err(item);
        }
        // Reserve credits before the receiver can observe the item on the channel.
        self.logical_queued.fetch_add(logical, Ordering::AcqRel);
        self.bytes_queued.fetch_add(bytes, Ordering::AcqRel);
        match self.push_handoff_physical(item) {
            Ok(()) => {
                self.writable_gen.fetch_add(1, Ordering::Release);
                if let Some(s) = stats.as_deref_mut() {
                    match logical {
                        1 => {
                            s.singles_committed += 1;
                            s.frames_committed += 1;
                        }
                        n => {
                            s.batches_committed += 1;
                            s.batch_frames_sum += n as u64;
                            s.frames_committed += n as u64;
                        }
                    }
                }
                Ok(())
            }
            Err(item) => {
                self.logical_queued.fetch_sub(logical, Ordering::AcqRel);
                self.bytes_queued.fetch_sub(bytes, Ordering::AcqRel);
                Err(item)
            }
        }
    }

    fn drain_staging(
        &self,
        force: bool,
        stats: &mut Option<&mut WireQueueLaneStats>,
        session_producer: bool,
    ) -> Result<(), ()> {
        loop {
            let (legacy_only, item) = {
                let mut guard = self
                    .staged
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if guard.frames.is_empty() {
                    return Ok(());
                }
                let legacy_only = self.legacy_only.load(Ordering::Acquire);
                if !force && !Self::should_close(&guard, legacy_only) {
                    return Ok(());
                }
                let item = if legacy_only {
                    let f = guard.frames.pop_front_one();
                    guard.bytes = guard.frames.iter().map(Self::frame_bytes).sum();
                    if guard.frames.is_empty() {
                        guard.oldest = None;
                    }
                    WireQueueItem::Single(f)
                } else if guard.frames.len() == 1 {
                    let f = guard.frames.pop_front_one();
                    guard.bytes = 0;
                    guard.oldest = None;
                    WireQueueItem::Single(f)
                } else {
                    let frames = std::mem::take(&mut guard.frames);
                    guard.bytes = 0;
                    guard.oldest = None;
                    WireQueueItem::Batch(frames)
                };
                let staged_len = guard.frames.len();
                drop(guard);
                self.publish_staged_len(staged_len);
                (legacy_only, item)
            };
            match self.try_commit_item(item, stats, session_producer) {
                Ok(()) => {
                    if legacy_only && self.staged_len_for_depth() == 0 {
                        return Ok(());
                    }
                    if !force {
                        return Ok(());
                    }
                }
                Err(item) => {
                    // Put back: never lose staged work on a full queue.
                    let mut guard = self
                        .staged
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    match item {
                        WireQueueItem::Single(f) => {
                            guard.bytes += Self::frame_bytes(&f);
                            guard.frames.insert(0, f);
                            guard.oldest.get_or_insert_with(Instant::now);
                        }
                        WireQueueItem::Batch(mut v) => {
                            v.append(&mut guard.frames);
                            guard.frames = v;
                            guard.bytes = guard.frames.iter().map(Self::frame_bytes).sum();
                            guard.oldest.get_or_insert_with(Instant::now);
                        }
                        WireQueueItem::SharedRange(r) => {
                            let mut v = WireQueueItem::SharedRange(r).expand_frames();
                            v.append(&mut guard.frames);
                            guard.frames = v;
                            guard.bytes = guard.frames.iter().map(Self::frame_bytes).sum();
                            guard.oldest.get_or_insert_with(Instant::now);
                        }
                    }
                    self.publish_staged_len(guard.frames.len());
                    return Err(());
                }
            }
        }
    }

    /// Admit a shared fan-out range after sealing staged singles (issue #168 D3).
    pub(crate) fn admit_shared_range(
        &self,
        mut item: SharedFanoutRangeItem,
        stats: &mut Option<&mut WireQueueLaneStats>,
    ) -> Result<(), SharedFanoutRangeItem> {
        if self.legacy_only.load(Ordering::Acquire) {
            while item.start < item.end {
                let Some(frame) = item.frame_at(item.start) else {
                    break;
                };
                if self.stage(frame, stats).is_err() {
                    self.flush_staged(true);
                    return Err(item);
                }
                item.start = item.start.saturating_add(1);
                item.base_dseq = item.base_dseq.saturating_add(1);
            }
            return Ok(());
        }
        self.flush_staged(true);
        match self.try_commit_item(WireQueueItem::SharedRange(item), stats, false) {
            Ok(()) => Ok(()),
            Err(WireQueueItem::SharedRange(r)) => Err(r),
            Err(_) => unreachable!("shared range handoff preserves variant"),
        }
    }

    pub(crate) fn flush_staged(&self, force: bool) {
        let mut stats = None;
        let _ = self.drain_staging(force, &mut stats, false);
        self.drain_deferred_handoffs(&mut stats, false);
    }

    /// Seal every staged frame on each lane (end of an owner write-lock hold).
    pub(crate) fn flush_hold_lanes(lanes: &[Arc<Self>]) {
        for lane in lanes {
            lane.flush_staged(true);
        }
    }

    pub(crate) fn merge_touch_lanes(target: &mut Vec<Arc<Self>>, touched: &[Arc<Self>]) {
        for lane in touched {
            if !target.iter().any(|l| Arc::ptr_eq(l, lane)) {
                target.push(lane.clone());
            }
        }
    }

    pub(crate) fn stage(
        &self,
        frame: OutFrame,
        stats: &mut Option<&mut WireQueueLaneStats>,
    ) -> Result<(), Option<OutFrame>> {
        if frame.is_priority_wire_frame() {
            self.flush_staged(true);
            return match self.try_commit_item(WireQueueItem::Single(frame), stats, false) {
                Ok(()) => Ok(()),
                Err(WireQueueItem::Single(f)) => Err(Some(f)),
                Err(_) => unreachable!("single frame handoff"),
            };
        }
        if Self::wire_barrier(&frame) {
            self.flush_staged(true);
        }
        let mut guard = self
            .staged
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let staged_len = guard.frames.len();
        if self.free_logical(staged_len) == 0 || self.handoff.free_physical_slots() == 0 {
            drop(guard);
            self.flush_staged(true);
            guard = self
                .staged
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let staged_len = guard.frames.len();
            if self.free_logical(staged_len) == 0 || self.handoff.free_physical_slots() == 0 {
                return Err(Some(frame));
            }
        }
        let len = Self::frame_bytes(&frame);
        if self.bytes_queued.load(Ordering::Acquire) + guard.bytes + len > self.max_bytes {
            return Err(Some(frame));
        }
        guard.oldest.get_or_insert_with(Instant::now);
        guard.bytes += len;
        guard.frames.push(frame);
        self.publish_staged_len(guard.frames.len());
        drop(guard);
        let _ = self.drain_staging(false, stats, false);
        Ok(())
    }

    pub(crate) fn note_consumer_frames(&self, n: usize, bytes: usize) {
        if n > 0 {
            self.logical_queued.fetch_sub(n, Ordering::AcqRel);
            self.writable_gen.fetch_add(1, Ordering::Release);
        }
        if bytes > 0 {
            self.bytes_queued.fetch_sub(bytes, Ordering::AcqRel);
        }
    }

    pub(crate) fn writable_generation(&self) -> u64 {
        self.writable_gen.load(Ordering::Acquire)
    }

    pub(crate) fn is_handoff_closed(&self) -> bool {
        self.handoff.is_closed()
    }
}

/// Receiver-side expansion of [`WireQueueItem`] batches with per-frame credit release.
#[derive(Debug, Default)]
pub(crate) struct WireQueueBatchRx {
    pub rx: Option<WireQueueHandoffRx>,
    pub lane: Option<Arc<WireQueueLane>>,
    pub pending: VecDeque<OutFrame>,
    pending_shared: Option<SharedFanoutRangeItem>,
    shared_cursor: u16,
}

impl WireQueueBatchRx {
    pub(crate) fn is_active(&self) -> bool {
        self.rx.is_some()
    }

    pub(crate) fn queued_len(&self) -> usize {
        // Credits remain charged until individual frames leave this receiver.
        // Include deferred, partial and closed-but-buffered work during slow close.
        self.lane.as_ref().map_or_else(
            || self.rx.as_ref().map_or(0, WireQueueHandoffRx::len) + self.pending_len(),
            |lane| lane.logical_depth(),
        )
    }

    pub(crate) fn pending_len(&self) -> usize {
        self.pending.len()
            + self.pending_shared.as_ref().map_or(0, |range| {
                usize::from(range.end.saturating_sub(self.shared_cursor))
            })
    }

    fn release_one(&self, frame: &OutFrame) {
        if let Some(lane) = &self.lane {
            lane.note_consumer_frames(1, frame.len());
        }
    }

    pub(crate) fn ingest_item(&mut self, item: WireQueueItem) -> Option<OutFrame> {
        match item {
            WireQueueItem::Single(f) => {
                self.release_one(&f);
                Some(f)
            }
            WireQueueItem::Batch(mut v) => {
                if v.is_empty() {
                    return None;
                }
                if v.len() == 1 {
                    let f = v.pop().expect("one");
                    self.release_one(&f);
                    return Some(f);
                }
                let first = v.remove(0);
                self.release_one(&first);
                self.pending.extend(v);
                Some(first)
            }
            WireQueueItem::SharedRange(r) => {
                debug_assert!(self.pending_shared.is_none());
                self.pending_shared = Some(r);
                self.shared_cursor = self.pending_shared.as_ref().expect("set").start;
                self.pop_shared_pending()
            }
        }
    }

    fn pop_shared_pending(&mut self) -> Option<OutFrame> {
        let range = self.pending_shared.as_ref()?;
        if self.shared_cursor >= range.end {
            self.pending_shared = None;
            return None;
        }
        let index = self.shared_cursor;
        self.shared_cursor += 1;
        let frame = range.frame_at(index)?;
        self.release_one(&frame);
        if self.shared_cursor >= range.end {
            self.pending_shared = None;
        }
        Some(frame)
    }

    fn pop_pending(&mut self) -> Option<OutFrame> {
        if let Some(frame) = self.pop_shared_pending() {
            return Some(frame);
        }
        let frame = self.pending.pop_front()?;
        self.release_one(&frame);
        Some(frame)
    }

    pub(crate) fn try_recv(&mut self) -> Option<OutFrame> {
        if let Some(frame) = self.pop_pending() {
            return Some(frame);
        }
        loop {
            let item = {
                let rx = self.rx.as_mut()?;
                rx.try_recv_session(self.lane.as_deref()).ok()?
            };
            if let Some(frame) = self.ingest_item(item) {
                return Some(frame);
            }
        }
    }

    /// Take a deferred frame before polling the batch channel (strict FIFO across slow-close).
    pub(crate) fn take_deferred_or_recv(
        pending: &mut Option<OutFrame>,
        batch: &mut Self,
    ) -> Option<OutFrame> {
        if let Some(frame) = pending.take() {
            Some(frame)
        } else {
            batch.try_recv()
        }
    }

    /// Park `frame` when it does not fit the slice; never overwrites an occupied slot.
    pub(crate) fn defer_if_no_room(
        pending: &mut Option<OutFrame>,
        frame: OutFrame,
        fits: bool,
    ) -> bool {
        if fits {
            return true;
        }
        debug_assert!(
            pending.is_none(),
            "caller must drain deferred frames before taking new ones"
        );
        *pending = Some(frame);
        false
    }
}

trait PopFrontOne {
    fn pop_front_one(&mut self) -> OutFrame;
}

impl PopFrontOne for Vec<OutFrame> {
    fn pop_front_one(&mut self) -> OutFrame {
        if self.len() == 1 {
            return self.pop().expect("one");
        }
        self.remove(0)
    }
}

/// Topics that must never be conflated or dropped on lag.
pub fn is_protected_topic(topic: &str) -> bool {
    matches!(
        topic,
        "td.control" | "td.control_ack" | "td.orders" | "td.executions"
    )
}

/// Topics whose keyed changes are held latest-by-key behind a deep or full queue whatever
/// the subscription's policy (top-of-book quotes only need the newest state).
pub fn is_quote_topic(topic: &str) -> bool {
    topic == "td.quotes"
}

/// Session wire queues: ordinary frames and optional priority lane for safety-critical changes.
#[derive(Debug, Clone)]
pub struct SessionWireSink {
    pub(crate) normal: mpsc::Sender<OutFrame>,
    pub(crate) priority: Option<mpsc::Sender<OutFrame>>,
}

impl SessionWireSink {
    pub fn single(normal: mpsc::Sender<OutFrame>) -> Self {
        Self {
            normal,
            priority: None,
        }
    }

    pub fn with_priority(normal: mpsc::Sender<OutFrame>, priority: mpsc::Sender<OutFrame>) -> Self {
        Self {
            normal,
            priority: Some(priority),
        }
    }

    fn target(&self, frame: &OutFrame) -> &mpsc::Sender<OutFrame> {
        if frame.is_priority_wire_frame() {
            self.priority.as_ref().unwrap_or(&self.normal)
        } else {
            &self.normal
        }
    }

    fn queued_frames(&self) -> usize {
        let normal = self
            .normal
            .max_capacity()
            .saturating_sub(self.normal.capacity());
        let priority = self
            .priority
            .as_ref()
            .map(|p| p.max_capacity().saturating_sub(p.capacity()))
            .unwrap_or(0);
        normal + priority
    }
}

/// Where a subscription's live frames go. `Wire` carries pre-serialized text (server path);
/// `Json` decodes frames for in-process consumers.
#[derive(Debug, Clone)]
pub enum DeliverySink {
    Json(mpsc::Sender<Value>),
    /// Direct per-frame queue (in-process wire sink and legacy session path).
    Wire(SessionWireSink),
    /// Server session lane: batches admitted change frames before one queue send.
    #[allow(private_interfaces)]
    WireQueue(Arc<WireQueueLane>),
}

impl DeliverySink {
    pub fn capacity(&self) -> usize {
        match self {
            DeliverySink::Json(tx) => tx.capacity(),
            DeliverySink::Wire(w) => w.normal.capacity(),
            DeliverySink::WireQueue(lane) => lane.physical_capacity(),
        }
    }

    pub fn max_capacity(&self) -> usize {
        match self {
            DeliverySink::Json(tx) => tx.max_capacity(),
            DeliverySink::Wire(w) => w.normal.max_capacity(),
            DeliverySink::WireQueue(lane) => lane.physical_max_capacity(),
        }
    }

    pub(crate) fn wire_queue_lane(&self) -> Option<&Arc<WireQueueLane>> {
        match self {
            Self::WireQueue(lane) => Some(lane),
            _ => None,
        }
    }

    pub(crate) fn logical_queue_depth(&self) -> usize {
        match self {
            Self::Wire(w) => w.queued_frames(),
            Self::WireQueue(lane) => lane.logical_depth(),
            Self::Json(tx) => tx.max_capacity().saturating_sub(tx.capacity()),
        }
    }

    pub(crate) fn flush_wire_queue(&self) {
        if let Some(lane) = self.wire_queue_lane() {
            lane.flush_staged(true);
        }
    }

    pub(crate) fn capacity_generation(&self) -> u64 {
        match self {
            DeliverySink::Wire(w) => w.queued_frames() as u64,
            DeliverySink::WireQueue(lane) => lane.writable_generation(),
            DeliverySink::Json(tx) => tx.max_capacity().saturating_sub(tx.capacity()) as u64,
        }
    }

    pub(crate) fn try_send_shared_range(
        &self,
        range: SharedFanoutRangeItem,
    ) -> Result<(), SharedFanoutRangeItem> {
        match self {
            DeliverySink::WireQueue(lane) => {
                if lane.is_handoff_closed() {
                    return Err(range);
                }
                lane.admit_shared_range(range, &mut None)
            }
            _ => Err(range),
        }
    }

    #[allow(clippy::result_large_err)]
    pub(crate) fn try_send(&self, frame: OutFrame) -> Result<(), TrySendError<OutFrame>> {
        match self {
            DeliverySink::Wire(w) => w.target(&frame).try_send(frame),
            DeliverySink::WireQueue(lane) => {
                if lane.is_handoff_closed() {
                    return Err(TrySendError::Closed(frame));
                }
                match lane.stage(frame, &mut None) {
                    Ok(()) => Ok(()),
                    Err(Some(frame)) => Err(TrySendError::Full(frame)),
                    Err(None) => unreachable!("stage returns Some on failure"),
                }
            }
            DeliverySink::Json(tx) => match tx.try_send(frame.to_value()) {
                Ok(()) => Ok(()),
                Err(TrySendError::Full(_)) => Err(TrySendError::Full(frame)),
                Err(TrySendError::Closed(_)) => Err(TrySendError::Closed(frame)),
            },
        }
    }
}

/// What happens when a subscriber cannot keep up: its session queue is full and its
/// backlog (if any) is at its limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SlowClientAction {
    /// Discard the incoming message (the subscriber sees a `dseq` gap).
    #[default]
    DropNewest,
    /// Discard the oldest backlogged message to make room for the incoming one.
    DropOldest,
    /// End the subscriber's session with a `SLOW_CLIENT` error naming the offset delivered
    /// through, so the client can resume from a bookmark without a gap.
    Disconnect,
    /// Hold only the newest change per SOW key behind the full queue, delivered in commit
    /// order once it drains: superseded changes are skipped (a `dseq` gap), the latest
    /// state of every key is kept. More distinct keys than the backlog ends the session
    /// with `SLOW_CLIENT`, because latest state could no longer be kept.
    Conflate,
}

impl SlowClientAction {
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().replace('-', "_").as_str() {
            "drop_newest" | "drop" => Some(Self::DropNewest),
            "drop_oldest" | "ring" => Some(Self::DropOldest),
            "disconnect" => Some(Self::Disconnect),
            "conflate" | "latest" | "conflate_latest" => Some(Self::Conflate),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::DropNewest => "drop_newest",
            Self::DropOldest => "drop_oldest",
            Self::Disconnect => "disconnect",
            Self::Conflate => "conflate",
        }
    }
}

/// Per-subscription slow-consumer handling. Messages that do not fit the session queue
/// wait in a bounded in-memory backlog (oldest first, drained ahead of new messages);
/// `action` applies once the backlog is full. Under `conflate`, `backlog` is the number of
/// distinct keys held.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlowClientPolicy {
    pub action: SlowClientAction,
    /// Messages (or, for `conflate`, keys) held per subscription beyond the session queue.
    pub backlog: usize,
}

/// Backlog used by `drop_oldest` when none is configured (it needs one to drop from).
pub const DEFAULT_RING_BACKLOG: usize = 1024;

/// Distinct keys `conflate` (and the `td.quotes` latest-by-key queue) holds when no backlog
/// is configured.
pub const DEFAULT_CONFLATE_KEYS: usize = 65_536;

/// Messages a protected-topic subscription holds behind its full session queue before it
/// is disconnected, when no larger backlog is configured.
pub const DEFAULT_PROTECTED_BACKLOG: usize = 4_096;

/// Default bound on bytes held behind full session queues, across one topic's subscriptions.
pub const DEFAULT_TOPIC_HOLD_BYTES: usize = 256 * 1024 * 1024;

/// Frames drained from a slow subscription's backlog during one foreground `offer` call.
pub const FOREGROUND_DRAIN_FRAMES: usize = 32;
/// Bytes drained from a slow subscription's backlog during one foreground `offer` call.
pub const FOREGROUND_DRAIN_BYTES: usize = 32 * 1024;

/// Frame and byte caps for one bounded backlog drain (engine tick or nested offer).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DrainBudget {
    pub max_frames: usize,
    pub max_bytes: usize,
    pub deadline: Option<Instant>,
}

impl DrainBudget {
    pub fn foreground_offer() -> Self {
        Self {
            max_frames: FOREGROUND_DRAIN_FRAMES,
            max_bytes: FOREGROUND_DRAIN_BYTES,
            deadline: None,
        }
    }

    pub(crate) fn spend(&mut self, moved: DrainMoved) {
        self.max_frames = self.max_frames.saturating_sub(moved.frames);
        self.max_bytes = self.max_bytes.saturating_sub(moved.bytes);
    }

    pub(crate) fn exhausted(&self) -> bool {
        self.max_frames == 0
            || self.max_bytes == 0
            || self
                .deadline
                .is_some_and(|deadline| Instant::now() >= deadline)
    }
}

/// Work completed by [`SlowClientState::drain_limited`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DrainMoved {
    pub frames: usize,
    pub bytes: usize,
}

impl Default for SlowClientPolicy {
    fn default() -> Self {
        Self {
            action: SlowClientAction::DropNewest,
            backlog: 0,
        }
    }
}

impl SlowClientPolicy {
    pub fn new(action: SlowClientAction, backlog: Option<usize>) -> Self {
        let backlog = match (action, backlog) {
            (SlowClientAction::DropOldest, None | Some(0)) => DEFAULT_RING_BACKLOG,
            (SlowClientAction::Conflate, None | Some(0)) => DEFAULT_CONFLATE_KEYS,
            (_, b) => b.unwrap_or(0),
        };
        Self { action, backlog }
    }

    /// `"disconnect"`, or `{"policy": "drop_oldest", "backlog": 5000}`.
    pub fn from_json(v: &Value, default: SlowClientPolicy) -> Result<Self, String> {
        let (action, backlog) = match v {
            Value::String(s) => (Some(s.as_str()), None),
            Value::Object(m) => (
                m.get("policy").and_then(Value::as_str),
                m.get("backlog").and_then(Value::as_u64).map(|b| b as usize),
            ),
            _ => return Err("slowClient must be a policy name or object".into()),
        };
        let action = match action {
            Some(a) => SlowClientAction::parse(a)
                .ok_or_else(|| format!("unknown slowClient policy {a:?}"))?,
            None => default.action,
        };
        let backlog = match backlog {
            Some(b) => Some(b),
            // A message backlog default is not a key count.
            None if action == SlowClientAction::Conflate && default.action != action => None,
            None => Some(default.backlog),
        };
        Ok(Self::new(action, backlog))
    }

    /// Refuse a policy a subscriber asked for explicitly that could lose a message on a
    /// protected topic (orders, executions, control): only `disconnect` is allowed there.
    pub fn check_topic(self, topic: &str) -> Result<Self, String> {
        if is_protected_topic(topic) && self.action != SlowClientAction::Disconnect {
            return Err(format!(
                "slowClient {:?} is not allowed on protected topic {topic}; use \"disconnect\"",
                self.action.as_str()
            ));
        }
        Ok(self.for_topic(topic))
    }

    /// The policy a subscription to `topic` runs under. Protected topics never drop or
    /// conflate: they hold a bounded backlog, then disconnect with a resume cursor.
    pub fn for_topic(self, topic: &str) -> Self {
        if !is_protected_topic(topic) {
            return self;
        }
        let backlog = match self.action {
            SlowClientAction::Disconnect if self.backlog > 0 => self.backlog,
            _ => self.backlog.max(DEFAULT_PROTECTED_BACKLOG),
        };
        Self {
            action: SlowClientAction::Disconnect,
            backlog,
        }
    }
}

/// Bytes held behind full session queues across one topic's subscriptions (backlogs,
/// latest-by-key holds and catch-up barriers). A subscription that would push the topic
/// past `limit` is treated as if its own backlog were full, so one slow consumer cannot
/// grow broker memory without bound, and fast subscribers (which hold nothing) are never
/// affected.
#[derive(Debug)]
pub struct HoldBudget {
    limit: AtomicUsize,
    used: AtomicUsize,
    peak: AtomicUsize,
    refusals: AtomicU64,
}

impl Default for HoldBudget {
    fn default() -> Self {
        Self::new(DEFAULT_TOPIC_HOLD_BYTES)
    }
}

impl HoldBudget {
    /// `limit` bytes (`0`: unbounded).
    pub fn new(limit: usize) -> Self {
        Self {
            limit: AtomicUsize::new(limit),
            used: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            refusals: AtomicU64::new(0),
        }
    }

    pub fn set_limit(&self, limit: usize) {
        self.limit.store(limit, Ordering::Relaxed);
    }

    pub fn limit(&self) -> usize {
        self.limit.load(Ordering::Relaxed)
    }

    pub fn used(&self) -> usize {
        self.used.load(Ordering::Relaxed)
    }

    pub fn peak(&self) -> usize {
        self.peak.load(Ordering::Relaxed)
    }

    pub fn refusals(&self) -> u64 {
        self.refusals.load(Ordering::Relaxed)
    }

    pub(crate) fn try_reserve(&self, bytes: usize) -> bool {
        let limit = self.limit();
        let mut used = self.used.load(Ordering::Relaxed);
        loop {
            let next = used.saturating_add(bytes);
            if limit > 0 && next > limit {
                self.refusals.fetch_add(1, Ordering::Relaxed);
                return false;
            }
            match self
                .used
                .compare_exchange_weak(used, next, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => {
                    self.peak.fetch_max(next, Ordering::Relaxed);
                    return true;
                }
                Err(now) => used = now,
            }
        }
    }

    pub(crate) fn release(&self, bytes: usize) {
        let _ = self
            .used
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |u| {
                Some(u.saturating_sub(bytes))
            });
    }
}

/// A subscription disconnected as a slow consumer, with the newest change offset it was
/// handed before the break: resubscribing with `bookmark` set to `cursor` resumes it
/// without a gap.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Kicked {
    pub sid: String,
    pub cursor: u64,
}

/// Sessions learn here which of their subscriptions were disconnected as slow consumers.
#[derive(Debug, Default)]
pub struct SlowClientKick {
    sids: Mutex<Vec<Kicked>>,
    pub notify: tokio::sync::Notify,
}

impl SlowClientKick {
    pub fn kick(&self, sid: &str, cursor: u64) {
        if let Ok(mut sids) = self.sids.lock() {
            sids.push(Kicked {
                sid: sid.to_string(),
                cursor,
            });
        }
        self.notify.notify_one();
    }

    pub fn take(&self) -> Vec<Kicked> {
        self.sids
            .lock()
            .map(|mut s| std::mem::take(&mut *s))
            .unwrap_or_default()
    }
}

/// Newest held change per key, in commit order (`conflate` and `td.quotes`).
#[derive(Debug, Default)]
struct LatestByKey {
    order: BTreeMap<u64, (Arc<str>, OutFrame)>,
    index: HashMap<Arc<str>, u64>,
    next: u64,
}

impl LatestByKey {
    fn len(&self) -> usize {
        self.order.len()
    }

    fn held(&self, key: &Arc<str>) -> Option<&OutFrame> {
        self.index
            .get(key)
            .and_then(|seq| self.order.get(seq))
            .map(|(_, f)| f)
    }

    /// Replace the held change for `key`, moving it to the back (commit order); returns the
    /// replaced frame's size.
    fn replace(&mut self, key: &Arc<str>, frame: OutFrame) -> Option<usize> {
        let old = self.index.get(key).copied()?;
        let (_, prev) = self.order.remove(&old)?;
        self.next += 1;
        self.order.insert(self.next, (key.clone(), frame));
        self.index.insert(key.clone(), self.next);
        Some(prev.len())
    }

    fn insert(&mut self, key: Arc<str>, frame: OutFrame) {
        self.next += 1;
        self.index.insert(key.clone(), self.next);
        self.order.insert(self.next, (key, frame));
    }

    fn peek_front(&self) -> Option<(u64, Arc<str>, &OutFrame)> {
        self.order
            .first_key_value()
            .map(|(seq, (key, frame))| (*seq, key.clone(), frame))
    }

    fn pop_front(&mut self) -> Option<(u64, Arc<str>, OutFrame)> {
        let (seq, (key, frame)) = self.order.pop_first()?;
        self.index.remove(&key);
        Some((seq, key, frame))
    }

    /// Put back a frame just taken by [`LatestByKey::pop_front`], at its old position.
    fn restore(&mut self, seq: u64, key: Arc<str>, frame: OutFrame) {
        self.index.insert(key.clone(), seq);
        self.order.insert(seq, (key, frame));
    }

    fn clear(&mut self) {
        self.order.clear();
        self.index.clear();
    }
}

/// A change held while a snapshot or replay is in progress.
#[derive(Debug)]
pub(crate) struct HeldChange {
    pub key: Arc<str>,
    pub change: ChangeBody,
}

/// Bytes charged for a held change beyond its key and body.
const HELD_CHANGE_OVERHEAD: usize = 96;

pub(crate) fn held_change_bytes(key: &str, change: &ChangeBody) -> usize {
    HELD_CHANGE_OVERHEAD + key.len() + change.body.len()
}

/// The changes committed after a snapshot or replay cut, in order. Their frames are built
/// as the session queue takes them.
#[derive(Debug, Default)]
pub(crate) struct CatchupSegment {
    pub changes: VecDeque<HeldChange>,
    pub sid_json: Arc<str>,
    pub delivery_sid: Arc<str>,
    pub epoch: u32,
    /// `dseq` of the first change.
    pub dseq: u64,
}

/// Why a subscription was disconnected as a slow consumer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DisconnectCause {
    /// Its policy's backlog (messages or keys) was full.
    Backlog,
    /// The topic's [`HoldBudget`] refused more bytes.
    Budget,
    /// A snapshot or replay catch-up exceeded its byte bound.
    Catchup,
    /// A held change could not be replaced by a delta without losing fields.
    DeltaResync,
}

/// Slow-consumer handling state of one subscription.
#[derive(Debug, Default)]
pub struct SlowClientState {
    pub policy: SlowClientPolicy,
    pub kick: Option<Arc<SlowClientKick>>,
    /// Changes committed after a snapshot or replay cut, then every newer frame until it
    /// drains: delivered ahead of everything else and never dropped or conflated.
    segment: CatchupSegment,
    /// Frames that arrived behind `segment`.
    catchup: VecDeque<OutFrame>,
    /// Bytes charged for both.
    catchup_bytes: usize,
    /// Bytes `catchup` may hold (`0`: bounded by the topic budget only).
    catchup_limit: usize,
    backlog: VecDeque<OutFrame>,
    latest: LatestByKey,
    budget: Option<Arc<HoldBudget>>,
    held_bytes: usize,
    /// Highest change offset handed to the session queue (or the subscription's cut).
    delivered_through: u64,
    pub backlog_peak: usize,
    /// Peak session queue occupancy (frames already handed to the socket task).
    pub queue_watermark: usize,
    pub held_bytes_peak: usize,
    pub dropped_oldest: u64,
    pub dropped_newest: u64,
    /// Held changes replaced by a newer change to the same key (latest-by-key).
    pub coalesced: u64,
    /// Holds refused because the topic's [`HoldBudget`] was exhausted.
    pub budget_refusals: u64,
    pub disconnected: bool,
    pub disconnect_cause: Option<DisconnectCause>,
    /// Cached wire head for the active catch-up segment.
    catchup_wire: Option<Arc<SubscriptionWireIdentity>>,
}

/// Result of offering a message to a subscription under its [`SlowClientPolicy`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SlowOutcome {
    Delivered,
    Backlogged,
    /// Replaced an older held change to the same key (latest-by-key).
    Coalesced,
    DroppedOldest,
    DroppedNewest,
    Disconnected,
    Closed,
}

impl Drop for SlowClientState {
    fn drop(&mut self) {
        self.release_all();
    }
}

impl SlowClientState {
    pub fn new(policy: SlowClientPolicy, kick: Option<Arc<SlowClientKick>>) -> Self {
        Self {
            policy,
            kick,
            segment: CatchupSegment::default(),
            catchup: VecDeque::new(),
            catchup_bytes: 0,
            catchup_limit: 0,
            backlog: VecDeque::new(),
            latest: LatestByKey::default(),
            budget: None,
            held_bytes: 0,
            delivered_through: 0,
            backlog_peak: 0,
            queue_watermark: 0,
            held_bytes_peak: 0,
            dropped_oldest: 0,
            dropped_newest: 0,
            coalesced: 0,
            budget_refusals: 0,
            disconnected: false,
            disconnect_cause: None,
            catchup_wire: None,
        }
    }

    /// Charge held messages to a topic-wide byte budget.
    pub fn with_budget(mut self, budget: Arc<HoldBudget>) -> Self {
        self.budget = Some(budget);
        self
    }

    /// Bound the bytes a catch-up barrier may hold (`0`: topic budget only).
    pub fn with_catchup_limit(mut self, bytes: usize) -> Self {
        self.catchup_limit = bytes;
        self
    }

    /// The offset everything up to which is already accounted for (a snapshot or replay
    /// cut); later deliveries advance it.
    pub fn set_delivered_through(&mut self, offset: u64) {
        self.delivered_through = offset;
    }

    /// Update resume cursor and queue watermark after a successful leased shared-range handoff.
    pub(crate) fn note_shared_range_admitted(&mut self, sink: &DeliverySink, last_offset: u64) {
        let depth = sink.logical_queue_depth();
        self.queue_watermark = self.queue_watermark.max(depth);
        self.delivered_through = self.delivered_through.max(last_offset);
    }

    /// Newest change offset handed to the session queue: the resume cursor on disconnect.
    pub fn delivered_through(&self) -> u64 {
        self.delivered_through
    }

    /// Messages held behind the session queue (catch-up, backlog or latest-by-key).
    pub fn backlog_len(&self) -> usize {
        self.catchup_len() + self.backlog.len() + self.latest.len()
    }

    pub fn catchup_len(&self) -> usize {
        self.segment.changes.len() + self.catchup.len()
    }

    /// Whether frames are held latest-by-key, where a newer frame may replace one.
    pub fn holds_latest(&self) -> bool {
        self.latest.len() > 0
    }

    pub fn held_bytes(&self) -> usize {
        self.held_bytes
    }

    fn coalesces(&self, topic: &str) -> bool {
        self.policy.action == SlowClientAction::Conflate || is_quote_topic(topic)
    }

    fn key_limit(&self) -> usize {
        match self.policy.action {
            SlowClientAction::Conflate => self.policy.backlog.max(1),
            _ => DEFAULT_CONFLATE_KEYS,
        }
    }

    /// Charge `bytes` to the topic budget; `false` when they do not fit.
    pub(crate) fn reserve(&mut self, bytes: usize) -> bool {
        let ok = self.budget.as_ref().is_none_or(|b| b.try_reserve(bytes));
        if ok {
            self.held_bytes += bytes;
            self.held_bytes_peak = self.held_bytes_peak.max(self.held_bytes);
        } else {
            self.budget_refusals += 1;
        }
        ok
    }

    pub(crate) fn release(&mut self, bytes: usize) {
        let bytes = bytes.min(self.held_bytes);
        self.held_bytes -= bytes;
        if let Some(b) = &self.budget {
            b.release(bytes);
        }
    }

    fn release_all(&mut self) {
        self.segment.changes = VecDeque::new();
        self.catchup.clear();
        self.catchup_bytes = 0;
        self.backlog.clear();
        self.latest.clear();
        self.catchup_wire = None;
        let held = self.held_bytes;
        self.release(held);
    }

    fn send(
        &mut self,
        outbound: &mut SubscriberOutbound,
        topic: &str,
        frame: OutFrame,
        sink: &DeliverySink,
    ) -> Result<(), Option<OutFrame>> {
        let offset = frame.offset();
        outbound.offer(topic, frame, sink)?;
        let depth = sink.logical_queue_depth();
        self.queue_watermark = self.queue_watermark.max(depth);
        self.delivered_through = self.delivered_through.max(offset);
        Ok(())
    }

    /// Hold `segment` as a barrier: its changes reach the session queue before anything
    /// newer, and newer frames queue behind them until they drain. Its `bytes` were reserved
    /// as the changes were captured.
    pub(crate) fn begin_catchup(&mut self, segment: CatchupSegment, bytes: usize) {
        self.catchup_bytes += bytes;
        self.catchup_wire = Some(SubscriptionWireIdentity::intern(
            &segment.sid_json,
            &segment.delivery_sid,
            segment.epoch,
        ));
        self.segment = segment;
        self.backlog_peak = self.backlog_peak.max(self.backlog_len());
    }

    fn push_catchup(&mut self, mut frame: OutFrame) -> SlowOutcome {
        frame.settle();
        let len = frame.len();
        if self.catchup_limit > 0 && self.catchup_bytes + len > self.catchup_limit {
            return self.disconnect(DisconnectCause::Catchup);
        }
        if !self.reserve(len) {
            return self.disconnect(DisconnectCause::Budget);
        }
        self.catchup_bytes += len;
        self.catchup.push_back(frame);
        self.backlog_peak = self.backlog_peak.max(self.backlog_len());
        SlowOutcome::Backlogged
    }

    fn budget_allows(len: usize, moved: &DrainMoved, budget: &DrainBudget) -> bool {
        if moved.frames >= budget.max_frames {
            return false;
        }
        if budget
            .deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            return false;
        }
        moved.frames == 0 || len <= budget.max_bytes.saturating_sub(moved.bytes)
    }

    /// Move held messages to the queue while it has room, up to `budget` and leaving
    /// `sink_reserve` free slots on `sink` for a frame about to be offered.
    pub fn drain_limited(
        &mut self,
        outbound: &mut SubscriberOutbound,
        topic: &str,
        sink: &DeliverySink,
        budget: DrainBudget,
        sink_reserve: usize,
    ) -> DrainMoved {
        let mut moved = DrainMoved::default();
        // Nothing is taken from its place until the queue can take it.
        while outbound.has_room_reserving(topic, sink, sink_reserve) {
            let CatchupSegment { changes, dseq, .. } = &self.segment;
            let Some(HeldChange { key, change }) = changes.front() else {
                break;
            };
            let bytes = held_change_bytes(key, change);
            let wire = self.catchup_wire.as_ref().expect("catchup wire identity");
            let frame = change.clone().into_frame_wire(wire, *dseq, key.clone());
            let wire_len = frame.len();
            if !Self::budget_allows(wire_len, &moved, &budget) {
                break;
            }
            match self.send(outbound, topic, frame, sink) {
                Ok(()) => {
                    moved.frames += 1;
                    moved.bytes += wire_len;
                    self.segment.changes.pop_front();
                    self.segment.dseq += 1;
                    self.catchup_bytes -= bytes.min(self.catchup_bytes);
                    self.release(bytes);
                }
                Err(Some(_)) => return moved,
                Err(None) => {
                    self.release_all();
                    return moved;
                }
            }
        }
        if !self.segment.changes.is_empty()
            || !outbound.has_room_reserving(topic, sink, sink_reserve)
        {
            return moved;
        }
        while let Some(frame) = self.catchup.front() {
            let len = frame.len();
            if !Self::budget_allows(len, &moved, &budget) {
                break;
            }
            let frame = self.catchup.pop_front().expect("front");
            match self.send(outbound, topic, frame, sink) {
                Ok(()) => {
                    moved.frames += 1;
                    moved.bytes += len;
                    self.catchup_bytes -= len.min(self.catchup_bytes);
                    self.release(len);
                }
                Err(Some(frame)) => {
                    self.catchup.push_front(frame);
                    return moved;
                }
                Err(None) => {
                    self.release_all();
                    return moved;
                }
            }
        }
        while let Some(frame) = self.backlog.front() {
            let len = frame.len();
            if !Self::budget_allows(len, &moved, &budget) {
                break;
            }
            let frame = self.backlog.pop_front().expect("front");
            match self.send(outbound, topic, frame, sink) {
                Ok(()) => {
                    moved.frames += 1;
                    moved.bytes += len;
                    self.release(len);
                }
                Err(Some(frame)) => {
                    self.backlog.push_front(frame);
                    return moved;
                }
                Err(None) => {
                    self.release_all();
                    return moved;
                }
            }
        }
        while outbound.has_room_reserving(topic, sink, sink_reserve) {
            let Some((_, _, frame)) = self.latest.peek_front() else {
                break;
            };
            let len = frame.len();
            if !Self::budget_allows(len, &moved, &budget) {
                break;
            }
            let Some((seq, key, frame)) = self.latest.pop_front() else {
                break;
            };
            match self.send(outbound, topic, frame, sink) {
                Ok(()) => {
                    moved.frames += 1;
                    moved.bytes += len;
                    self.release(len);
                }
                Err(Some(frame)) => {
                    self.latest.restore(seq, key, frame);
                    break;
                }
                Err(None) => {
                    self.release_all();
                    break;
                }
            }
        }
        moved
    }

    /// Move held messages to the queue while it has room. Returns how many moved.
    #[allow(dead_code)]
    pub fn drain(
        &mut self,
        outbound: &mut SubscriberOutbound,
        topic: &str,
        sink: &DeliverySink,
    ) -> usize {
        self.drain_limited(
            outbound,
            topic,
            sink,
            DrainBudget {
                max_frames: usize::MAX,
                max_bytes: usize::MAX,
                deadline: None,
            },
            0,
        )
        .frames
    }

    fn synthetic_key(&self) -> Arc<str> {
        // Unkeyed frames (view frames) are never coalesced: each gets its own slot.
        Arc::from(format!("\u{0}#{}", self.latest.next + 1))
    }

    /// Offer `frame`, keeping order behind anything already held.
    pub fn offer(
        &mut self,
        outbound: &mut SubscriberOutbound,
        topic: &str,
        frame: OutFrame,
        sink: &DeliverySink,
        shared_budget: Option<&mut DrainBudget>,
    ) -> SlowOutcome {
        if self.disconnected {
            return SlowOutcome::Closed;
        }
        if self.backlog_len() > 0 {
            let sink_reserve = usize::from(self.catchup_len() == 0);
            let budget = match shared_budget.as_deref() {
                None => DrainBudget::foreground_offer(),
                Some(b) if b.exhausted() => DrainBudget {
                    max_frames: 0,
                    max_bytes: 0,
                    deadline: b.deadline,
                },
                Some(b) => *b,
            };
            let spend_shared = matches!(shared_budget.as_deref(), Some(b) if !b.exhausted());
            let moved = self.drain_limited(outbound, topic, sink, budget, sink_reserve);
            if spend_shared {
                if let Some(b) = shared_budget {
                    b.spend(moved);
                }
            }
        }
        if self.catchup_len() > 0 {
            return self.push_catchup(frame);
        }
        let mut frame = if self.backlog_len() == 0 {
            match self.send(outbound, topic, frame, sink) {
                Ok(()) => return SlowOutcome::Delivered,
                Err(None) => return SlowOutcome::Closed,
                Err(Some(frame)) => frame,
            }
        } else {
            frame
        };
        if self.coalesces(topic) {
            return self.hold_latest(frame);
        }
        let len = frame.len();
        if self.backlog.len() < self.policy.backlog && self.reserve(len) {
            frame.settle();
            self.backlog.push_back(frame);
            self.backlog_peak = self.backlog_peak.max(self.backlog.len());
            return SlowOutcome::Backlogged;
        }
        match self.policy.action {
            SlowClientAction::DropOldest if !self.backlog.is_empty() => {
                if let Some(old) = self.backlog.pop_front() {
                    self.release(old.len());
                }
                self.dropped_oldest += 1;
                if self.reserve(len) {
                    frame.settle();
                    self.backlog.push_back(frame);
                } else {
                    self.dropped_newest += 1;
                }
                SlowOutcome::DroppedOldest
            }
            SlowClientAction::Disconnect => {
                let cause = if self.backlog.len() < self.policy.backlog {
                    DisconnectCause::Budget
                } else {
                    DisconnectCause::Backlog
                };
                self.disconnect(cause)
            }
            _ => {
                self.dropped_newest += 1;
                SlowOutcome::DroppedNewest
            }
        }
    }

    /// Hold the newest change per key in commit order: a newer change (a REMOVE included)
    /// replaces the held one and moves behind every other held key. The replacement is
    /// charged the size difference; more keys than the limit, a budget refusal, or a delta
    /// that would replace a held change (the client would miss that change's fields) end
    /// the subscription with `SLOW_CLIENT`, so the client resynchronizes.
    fn hold_latest(&mut self, mut frame: OutFrame) -> SlowOutcome {
        frame.settle();
        let len = frame.len();
        let key = frame
            .change_key()
            .cloned()
            .unwrap_or_else(|| self.synthetic_key());
        if let Some(prev) = self.latest.held(&key) {
            if frame.is_delta() {
                return self.disconnect(DisconnectCause::DeltaResync);
            }
            let prev = prev.len();
            if len > prev && !self.reserve(len - prev) {
                return self.disconnect(DisconnectCause::Budget);
            }
            if let Some(prev) = self.latest.replace(&key, frame) {
                if prev > len {
                    self.release(prev - len);
                }
            }
            self.coalesced += 1;
            return SlowOutcome::Coalesced;
        }
        if self.latest.len() >= self.key_limit() {
            return self.disconnect(DisconnectCause::Backlog);
        }
        if !self.reserve(len) {
            return self.disconnect(DisconnectCause::Budget);
        }
        self.latest.insert(key, frame);
        self.backlog_peak = self.backlog_peak.max(self.latest.len());
        SlowOutcome::Backlogged
    }

    fn disconnect(&mut self, cause: DisconnectCause) -> SlowOutcome {
        self.disconnected = true;
        self.disconnect_cause = Some(cause);
        self.release_all();
        SlowOutcome::Disconnected
    }
}

/// The session-queue side of a subscription. `td.quotes` treats a queue deeper than its
/// quote ring as full, so quotes queue latest-by-key in [`SlowClientState`] rather than
/// crowding out the session's other subscriptions.
#[derive(Debug, Default)]
pub struct SubscriberOutbound {
    quote_ring_capacity: usize,
}

impl SubscriberOutbound {
    pub fn new(quote_ring_capacity: usize) -> Self {
        Self {
            quote_ring_capacity: quote_ring_capacity.max(64),
        }
    }

    /// Whether `sink` would take a frame now, leaving `reserve` slots unused.
    pub fn has_room_reserving(&self, topic: &str, sink: &DeliverySink, reserve: usize) -> bool {
        let (free, depth) = match sink {
            DeliverySink::WireQueue(lane) => (lane.free_admission_slots(0), lane.logical_depth()),
            _ => {
                let free = sink.capacity();
                (free, sink.max_capacity().saturating_sub(free))
            }
        };
        free > reserve && !(is_quote_topic(topic) && depth >= self.quote_ring_capacity)
    }

    /// Whether `sink` would take a frame now.
    fn has_room(&self, topic: &str, sink: &DeliverySink) -> bool {
        self.has_room_reserving(topic, sink, 0)
    }

    /// Place `frame` on `sink` or hand it back (`Err(Some(frame))`) when the queue is full
    /// (for quotes: at least `quote_ring_capacity` deep); `Err(None)` means the sink is
    /// closed. Never blocks the publisher.
    fn offer(
        &mut self,
        topic: &str,
        frame: OutFrame,
        sink: &DeliverySink,
    ) -> Result<(), Option<OutFrame>> {
        if is_quote_topic(topic) && !self.has_room(topic, sink) {
            return Err(Some(frame));
        }
        match sink.try_send(frame) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(frame)) => Err(Some(frame)),
            Err(TrySendError::Closed(_)) => Err(None),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(n: u64) -> OutFrame {
        OutFrame::from_text(format!("{{\"n\":{n}}}"))
    }

    fn n_of(f: &OutFrame) -> u64 {
        f.to_value()["n"].as_u64().unwrap()
    }

    fn run(
        policy: SlowClientPolicy,
        offered: u64,
    ) -> (Vec<SlowOutcome>, SlowClientState, Vec<u64>) {
        let (tx, mut rx) = mpsc::channel(2);
        let sink = DeliverySink::Wire(SessionWireSink::single(tx));
        let mut out = SubscriberOutbound::new(64);
        let mut slow = SlowClientState::new(policy, None);
        let outcomes = (0..offered)
            .map(|n| slow.offer(&mut out, "orders", frame(n), &sink, None))
            .collect();
        let mut got = Vec::new();
        loop {
            while let Ok(f) = rx.try_recv() {
                got.push(n_of(&f));
            }
            if slow.drain(&mut out, "orders", &sink) == 0 {
                break;
            }
        }
        (outcomes, slow, got)
    }

    #[test]
    fn drop_newest_without_backlog_keeps_the_queue_and_drops_the_rest() {
        let (outcomes, slow, got) = run(SlowClientPolicy::default(), 5);
        assert_eq!(got, vec![0, 1]);
        assert_eq!(slow.dropped_newest, 3);
        assert_eq!(outcomes[4], SlowOutcome::DroppedNewest);
    }

    #[test]
    fn drop_oldest_keeps_the_newest_backlog_in_order() {
        let policy = SlowClientPolicy::new(SlowClientAction::DropOldest, Some(3));
        let (_, slow, got) = run(policy, 10);
        assert_eq!(got, vec![0, 1, 7, 8, 9]);
        assert_eq!(slow.dropped_oldest, 5);
        assert_eq!(slow.backlog_peak, 3);
    }

    #[test]
    fn disconnect_fires_once_the_backlog_is_full_and_then_refuses() {
        let kick = Arc::new(SlowClientKick::default());
        let (tx, _rx) = mpsc::channel(1);
        let sink = DeliverySink::Wire(SessionWireSink::single(tx));
        let mut out = SubscriberOutbound::new(64);
        let policy = SlowClientPolicy::new(SlowClientAction::Disconnect, Some(2));
        let mut slow = SlowClientState::new(policy, Some(kick.clone()));
        let outcomes: Vec<_> = (0..5)
            .map(|n| slow.offer(&mut out, "orders", frame(n), &sink, None))
            .collect();
        assert_eq!(
            outcomes,
            vec![
                SlowOutcome::Delivered,
                SlowOutcome::Backlogged,
                SlowOutcome::Backlogged,
                SlowOutcome::Disconnected,
                SlowOutcome::Closed,
            ]
        );
        assert!(slow.disconnected);
        assert_eq!(slow.backlog_len(), 0);
    }

    #[test]
    fn backlog_drains_ahead_of_new_messages() {
        let (tx, mut rx) = mpsc::channel(1);
        let sink = DeliverySink::Wire(SessionWireSink::single(tx));
        let mut out = SubscriberOutbound::new(64);
        let mut slow = SlowClientState::new(
            SlowClientPolicy::new(SlowClientAction::DropNewest, Some(8)),
            None,
        );
        for n in 0..4 {
            slow.offer(&mut out, "orders", frame(n), &sink, None);
        }
        let mut got = vec![n_of(&rx.try_recv().unwrap())];
        assert_eq!(
            slow.offer(&mut out, "orders", frame(4), &sink, None),
            SlowOutcome::Backlogged
        );
        while got.len() < 5 {
            slow.drain(&mut out, "orders", &sink);
            while let Ok(f) = rx.try_recv() {
                got.push(n_of(&f));
            }
        }
        assert_eq!(got, vec![0, 1, 2, 3, 4]);
    }

    #[test]
    fn policy_json_accepts_names_and_objects() {
        let base = SlowClientPolicy::default();
        let p = SlowClientPolicy::from_json(&serde_json::json!("disconnect"), base).unwrap();
        assert_eq!(p.action, SlowClientAction::Disconnect);
        let p = SlowClientPolicy::from_json(&serde_json::json!({"policy": "drop-oldest"}), base)
            .unwrap();
        assert_eq!(
            (p.action, p.backlog),
            (SlowClientAction::DropOldest, DEFAULT_RING_BACKLOG)
        );
        let p = SlowClientPolicy::from_json(&serde_json::json!({"backlog": 50}), base).unwrap();
        assert_eq!((p.action, p.backlog), (SlowClientAction::DropNewest, 50));
        assert!(SlowClientPolicy::from_json(&serde_json::json!("pause"), base).is_err());
    }

    fn keyed(key: &str, n: u64, upsert: bool) -> OutFrame {
        let sid: Arc<str> = Arc::from("\"s\"");
        let delivery_sid: Arc<str> = Arc::from("s");
        let body: Arc<str> = Arc::from(format!("\"key\":\"{key}\",\"n\":{n}}}"));
        if upsert {
            OutFrame::upsert(&sid, &delivery_sid, 1, n, body, Arc::from(key))
        } else {
            OutFrame::remove(&sid, &delivery_sid, 1, n, body, Arc::from(key))
        }
    }

    fn drain_all(
        rx: &mut mpsc::Receiver<OutFrame>,
        slow: &mut SlowClientState,
        out: &mut SubscriberOutbound,
        sink: &DeliverySink,
    ) -> Vec<Value> {
        let mut got = Vec::new();
        loop {
            while let Ok(f) = rx.try_recv() {
                got.push(f.to_value());
            }
            if slow.drain(out, "orders", sink) == 0 {
                return got;
            }
        }
    }

    #[test]
    fn conflate_keeps_the_latest_change_per_key_in_commit_order() {
        let (tx, mut rx) = mpsc::channel(2);
        let sink = DeliverySink::Wire(SessionWireSink::single(tx));
        let mut out = SubscriberOutbound::new(64);
        let mut slow = SlowClientState::new(
            SlowClientPolicy::new(SlowClientAction::Conflate, None),
            None,
        );
        let changes = [
            ("a", true),
            ("b", true),
            ("c", true),
            ("a", true),
            ("d", true),
            ("c", false),
            ("b", true),
            ("a", true),
        ];
        let outcomes: Vec<_> = changes
            .iter()
            .enumerate()
            .map(|(n, (k, up))| {
                slow.offer(&mut out, "orders", keyed(k, n as u64, *up), &sink, None)
            })
            .collect();
        assert_eq!(outcomes[0], SlowOutcome::Delivered);
        assert_eq!(outcomes[2], SlowOutcome::Backlogged);
        assert_eq!(outcomes[3], SlowOutcome::Backlogged);
        assert_eq!(outcomes[5], SlowOutcome::Coalesced);
        assert_eq!(slow.coalesced, 2);
        let got = drain_all(&mut rx, &mut slow, &mut out, &sink);
        let seen: Vec<(String, String, u64)> = got
            .iter()
            .map(|f| {
                (
                    f["op"].as_str().unwrap().to_string(),
                    f["key"].as_str().unwrap().to_string(),
                    f["n"].as_u64().unwrap(),
                )
            })
            .collect();
        // a@0 and b@1 went straight to the queue; then the newest per key in commit order,
        // the delete of c included.
        assert_eq!(
            seen,
            vec![
                ("UPSERT".into(), "a".into(), 0),
                ("UPSERT".into(), "b".into(), 1),
                ("UPSERT".into(), "d".into(), 4),
                ("REMOVE".into(), "c".into(), 5),
                ("UPSERT".into(), "b".into(), 6),
                ("UPSERT".into(), "a".into(), 7),
            ]
        );
        assert_eq!(slow.held_bytes(), 0);
    }

    #[test]
    fn conflate_disconnects_once_it_cannot_keep_every_key() {
        let kick = Arc::new(SlowClientKick::default());
        let (tx, _rx) = mpsc::channel(1);
        let sink = DeliverySink::Wire(SessionWireSink::single(tx));
        let mut out = SubscriberOutbound::new(64);
        let mut slow = SlowClientState::new(
            SlowClientPolicy::new(SlowClientAction::Conflate, Some(2)),
            Some(kick),
        );
        let mut outcomes = Vec::new();
        for (n, k) in ["a", "b", "c", "b", "d"].iter().enumerate() {
            outcomes.push(slow.offer(&mut out, "orders", keyed(k, n as u64, true), &sink, None));
        }
        assert_eq!(
            outcomes,
            vec![
                SlowOutcome::Delivered,
                SlowOutcome::Backlogged,
                SlowOutcome::Backlogged,
                SlowOutcome::Coalesced,
                SlowOutcome::Disconnected,
            ]
        );
        assert!(slow.disconnected);
        assert_eq!(slow.held_bytes(), 0);
    }

    #[test]
    fn hold_budget_bounds_a_topic_without_touching_fast_subscribers() {
        let frame_len = keyed("k", 0, true).len();
        let budget = Arc::new(HoldBudget::new(frame_len * 10));
        let mut slow_subs: Vec<_> = (0..2)
            .map(|_| {
                let (tx, rx) = mpsc::channel(1);
                let state = SlowClientState::new(
                    SlowClientPolicy::new(SlowClientAction::DropNewest, Some(1_000)),
                    None,
                )
                .with_budget(budget.clone());
                (
                    DeliverySink::Wire(SessionWireSink::single(tx)),
                    rx,
                    state,
                    SubscriberOutbound::new(64),
                )
            })
            .collect();
        let (fast_tx, mut fast_rx) = mpsc::channel(10_000);
        let fast_sink = DeliverySink::Wire(SessionWireSink::single(fast_tx));
        let mut fast =
            SlowClientState::new(SlowClientPolicy::default(), None).with_budget(budget.clone());
        let mut fast_out = SubscriberOutbound::new(64);
        for n in 0..100u64 {
            for (sink, _, state, out) in slow_subs.iter_mut() {
                state.offer(out, "orders", keyed(&format!("k{n}"), n, true), sink, None);
            }
            assert_eq!(
                fast.offer(
                    &mut fast_out,
                    "orders",
                    keyed(&format!("k{n}"), n, true),
                    &fast_sink,
                    None,
                ),
                SlowOutcome::Delivered
            );
        }
        assert!(budget.used() <= budget.limit());
        assert!(budget.used() + frame_len > budget.limit());
        assert!(budget.refusals() > 0);
        let held: usize = slow_subs.iter().map(|(_, _, s, _)| s.held_bytes()).sum();
        assert_eq!(held, budget.used());
        let mut fast_got = 0;
        while fast_rx.try_recv().is_ok() {
            fast_got += 1;
        }
        assert_eq!(fast_got, 100);
        // Draining one subscriber returns its bytes; dropping the other returns the rest.
        let (sink, rx, state, out) = &mut slow_subs[0];
        while rx.try_recv().is_ok() || state.drain(out, "orders", sink) > 0 {}
        assert_eq!(state.held_bytes(), 0);
        slow_subs.clear();
        assert_eq!(budget.used(), 0);
        assert!(budget.peak() <= budget.limit());
    }

    #[test]
    fn conflate_policy_parses_and_defaults_to_a_key_bound() {
        let base = SlowClientPolicy::new(SlowClientAction::DropNewest, Some(500));
        let p = SlowClientPolicy::from_json(&serde_json::json!("conflate"), base).unwrap();
        assert_eq!(
            (p.action, p.backlog),
            (SlowClientAction::Conflate, DEFAULT_CONFLATE_KEYS)
        );
        let p = SlowClientPolicy::from_json(&serde_json::json!("disconnect"), base).unwrap();
        assert_eq!((p.action, p.backlog), (SlowClientAction::Disconnect, 500));
    }

    fn quote(key: &str, n: u64, upsert: bool) -> OutFrame {
        keyed(key, n, upsert).at_offset(n, false)
    }

    #[test]
    fn quotes_queue_latest_by_key_behind_a_deep_ring_and_a_remove_supersedes() {
        // A queue of 128 with a 64-deep quote ring: quotes beyond 64 queued hold latest-by-key.
        let (tx, mut rx) = mpsc::channel(128);
        let sink = DeliverySink::Wire(SessionWireSink::single(tx));
        let mut out = SubscriberOutbound::new(64);
        let budget = Arc::new(HoldBudget::new(0));
        let mut slow =
            SlowClientState::new(SlowClientPolicy::default(), None).with_budget(budget.clone());
        let mut n = 0u64;
        let mut book: BTreeMap<String, u64> = BTreeMap::new();
        for _round in 0..20 {
            for k in 0..300u64 {
                n += 1;
                let key = format!("q{k}");
                slow.offer(&mut out, "td.quotes", quote(&key, n, true), &sink, None);
                book.insert(key, n);
            }
        }
        n += 1;
        assert_eq!(
            slow.offer(&mut out, "td.quotes", quote("q7", n, false), &sink, None),
            SlowOutcome::Coalesced
        );
        book.remove("q7");
        assert_eq!(rx.len(), 64, "the quote ring bounds the session queue");
        assert_eq!(slow.backlog_len(), 300, "one held change per key");
        let frame_len = quote("q100", 1000, true).len();
        assert!(slow.held_bytes() <= 300 * frame_len);
        assert_eq!(budget.used(), slow.held_bytes());
        let peak = budget.peak();
        assert!(peak <= 300 * frame_len, "peak {peak}");

        let mut seen: BTreeMap<String, u64> = BTreeMap::new();
        loop {
            while let Ok(f) = rx.try_recv() {
                let v = f.to_value();
                let key = v["key"].as_str().unwrap().to_string();
                let at = v["n"].as_u64().unwrap();
                if v["op"] == "REMOVE" {
                    seen.remove(&key);
                } else {
                    seen.insert(key, at);
                }
            }
            if slow.drain(&mut out, "td.quotes", &sink) == 0 && rx.is_empty() {
                break;
            }
        }
        assert_eq!(seen, book, "final book is the latest state of every key");
        assert_eq!(slow.held_bytes(), 0);
        assert_eq!(budget.used(), 0);
        assert!(slow.coalesced > 0);
        assert_eq!(slow.delivered_through(), n);
    }

    #[test]
    fn quote_overload_disconnects_at_the_key_or_byte_bound() {
        let kick = Arc::new(SlowClientKick::default());
        let (tx, _rx) = mpsc::channel(1);
        let sink = DeliverySink::Wire(SessionWireSink::single(tx));
        let mut out = SubscriberOutbound::new(64);
        let mut slow = SlowClientState::new(
            SlowClientPolicy::new(SlowClientAction::Conflate, Some(10)),
            Some(kick),
        );
        let outcomes: Vec<_> = (0..12u64)
            .map(|n| {
                slow.offer(
                    &mut out,
                    "td.quotes",
                    quote(&format!("k{n}"), n + 1, true),
                    &sink,
                    None,
                )
            })
            .collect();
        assert_eq!(outcomes[0], SlowOutcome::Delivered);
        assert_eq!(outcomes[10], SlowOutcome::Backlogged);
        assert_eq!(outcomes[11], SlowOutcome::Disconnected);
        assert_eq!(slow.disconnect_cause, Some(DisconnectCause::Backlog));
        assert_eq!(slow.delivered_through(), 1);

        let frame_len = quote("k1", 1, true).len();
        let budget = Arc::new(HoldBudget::new(frame_len * 3));
        let (tx, _rx) = mpsc::channel(1);
        let sink = DeliverySink::Wire(SessionWireSink::single(tx));
        let mut slow =
            SlowClientState::new(SlowClientPolicy::default(), None).with_budget(budget.clone());
        let outcomes: Vec<_> = (0..6u64)
            .map(|n| {
                slow.offer(
                    &mut out,
                    "td.quotes",
                    quote(&format!("k{n}"), n + 1, true),
                    &sink,
                    None,
                )
            })
            .collect();
        assert_eq!(outcomes[4], SlowOutcome::Disconnected);
        assert_eq!(slow.disconnect_cause, Some(DisconnectCause::Budget));
        assert_eq!(budget.used(), 0);
        assert_eq!(budget.peak(), frame_len * 3);
        assert_eq!(budget.refusals(), 1);
    }

    #[test]
    fn a_delta_never_replaces_a_held_change() {
        let (tx, _rx) = mpsc::channel(1);
        let sink = DeliverySink::Wire(SessionWireSink::single(tx));
        let mut out = SubscriberOutbound::new(64);
        let mut slow = SlowClientState::new(
            SlowClientPolicy::new(SlowClientAction::Conflate, None),
            None,
        );
        slow.offer(&mut out, "orders", quote("a", 1, true), &sink, None);
        assert_eq!(
            slow.offer(&mut out, "orders", quote("a", 2, true), &sink, None),
            SlowOutcome::Backlogged
        );
        let delta = keyed("a", 3, true).at_offset(3, true);
        assert_eq!(
            slow.offer(&mut out, "orders", delta, &sink, None),
            SlowOutcome::Disconnected
        );
        assert_eq!(slow.disconnect_cause, Some(DisconnectCause::DeltaResync));
    }

    #[test]
    fn protected_topics_only_disconnect_behind_a_bounded_backlog() {
        for action in [
            SlowClientAction::DropNewest,
            SlowClientAction::DropOldest,
            SlowClientAction::Conflate,
        ] {
            let p = SlowClientPolicy::new(action, None);
            assert!(p.check_topic("td.orders").is_err(), "{action:?}");
            assert_eq!(p.check_topic("td.quotes"), Ok(p));
            let coerced = p.for_topic("td.executions");
            assert_eq!(coerced.action, SlowClientAction::Disconnect);
            assert!(coerced.backlog >= DEFAULT_PROTECTED_BACKLOG);
        }
        let p = SlowClientPolicy::new(SlowClientAction::Disconnect, None);
        assert_eq!(
            p.check_topic("td.control").unwrap().backlog,
            DEFAULT_PROTECTED_BACKLOG
        );
        let p = SlowClientPolicy::new(SlowClientAction::Disconnect, Some(7));
        assert_eq!(p.check_topic("td.control_ack").unwrap().backlog, 7);
        assert_eq!(SlowClientPolicy::default().for_topic("orders").backlog, 0);
    }

    #[test]
    fn disconnect_reports_the_offset_delivered_through() {
        let (tx, mut rx) = mpsc::channel(2);
        let sink = DeliverySink::Wire(SessionWireSink::single(tx));
        let mut out = SubscriberOutbound::new(64);
        let mut slow = SlowClientState::new(
            SlowClientPolicy::new(SlowClientAction::Disconnect, Some(2)),
            None,
        );
        slow.set_delivered_through(10);
        let outcomes: Vec<_> = (11..=16u64)
            .map(|n| slow.offer(&mut out, "td.orders", quote("o", n, true), &sink, None))
            .collect();
        assert_eq!(outcomes[4], SlowOutcome::Disconnected);
        // 11 and 12 reached the queue; 13 and 14 were backlogged and discarded.
        assert_eq!(slow.delivered_through(), 12);
        let got: Vec<u64> = std::iter::from_fn(|| rx.try_recv().ok().map(|f| f.offset())).collect();
        assert_eq!(got, [11, 12]);
    }

    #[test]
    fn catchup_is_a_barrier_ahead_of_live_frames_and_is_byte_bounded() {
        let change = |n: u64| ChangeBody {
            offset: n,
            upsert: true,
            delta: false,
            body: Arc::from(format!("\"n\":{n}}}")),
        };
        let held: VecDeque<HeldChange> = (101..=110u64)
            .map(|n| HeldChange {
                key: Arc::from("k"),
                change: change(n),
            })
            .collect();
        let bytes: usize = held
            .iter()
            .map(|h| held_change_bytes(&h.key, &h.change))
            .sum();
        let (tx, mut rx) = mpsc::channel(4);
        let sink = DeliverySink::Wire(SessionWireSink::single(tx));
        let mut out = SubscriberOutbound::new(64);
        let budget = Arc::new(HoldBudget::new(0));
        let live = quote("k", 111, true);
        let mut slow = SlowClientState::new(SlowClientPolicy::default(), None)
            .with_budget(budget.clone())
            .with_catchup_limit(bytes);
        assert!(slow.reserve(bytes));
        let segment = CatchupSegment {
            changes: held,
            sid_json: Arc::from("\"s\""),
            delivery_sid: Arc::from("s"),
            epoch: 1,
            dseq: 7,
        };
        slow.begin_catchup(segment, bytes);
        slow.drain(&mut out, "orders", &sink);
        // Live frames under drop_newest still wait behind the barrier instead of dropping.
        assert_eq!(
            slow.offer(&mut out, "orders", live, &sink, None),
            SlowOutcome::Backlogged
        );
        assert_eq!(slow.catchup_len(), 7);
        let mut got = Vec::new();
        let mut dseqs = Vec::new();
        loop {
            while let Ok(f) = rx.try_recv() {
                got.push(f.offset());
                dseqs.push(
                    f.to_value()["dseq"]
                        .as_str()
                        .unwrap()
                        .parse::<u64>()
                        .unwrap(),
                );
            }
            if slow.drain(&mut out, "orders", &sink) == 0 {
                break;
            }
        }
        assert_eq!(got, (101..=111).collect::<Vec<_>>());
        assert_eq!(dseqs[..10], (7..=16).collect::<Vec<_>>());
        assert_eq!(budget.used(), 0);
        // Once drained, live frames take the normal path again.
        assert_eq!(
            slow.offer(&mut out, "orders", quote("k", 112, true), &sink, None),
            SlowOutcome::Delivered
        );

        // Frames that queue behind the barrier count toward its bound.
        let len = quote("k", 103, true).len();
        let two: VecDeque<HeldChange> = (101..=102u64)
            .map(|n| HeldChange {
                key: Arc::from("k"),
                change: change(n),
            })
            .collect();
        let one_held = held_change_bytes("k", &change(101));
        let mut tight = SlowClientState::new(SlowClientPolicy::default(), None)
            .with_catchup_limit(2 * len + one_held);
        let segment = CatchupSegment {
            changes: two,
            ..CatchupSegment::default()
        };
        tight.begin_catchup(segment, 2 * one_held);
        let (tx, _rx) = mpsc::channel(1);
        let full = DeliverySink::Wire(SessionWireSink::single(tx));
        assert_eq!(
            tight.offer(&mut out, "orders", quote("k", 103, true), &full, None),
            SlowOutcome::Backlogged
        );
        assert_eq!(
            tight.offer(&mut out, "orders", quote("k", 104, true), &full, None),
            SlowOutcome::Backlogged
        );
        assert_eq!(
            tight.offer(&mut out, "orders", quote("k", 105, true), &full, None),
            SlowOutcome::Disconnected
        );
        assert_eq!(tight.disconnect_cause, Some(DisconnectCause::Catchup));
    }

    #[test]
    fn drain_limited_stops_at_frame_and_byte_budgets() {
        let (tx, _rx) = mpsc::channel(10_000);
        let sink = DeliverySink::Wire(SessionWireSink::single(tx));
        let mut out = SubscriberOutbound::new(64);
        let policy = SlowClientPolicy::new(SlowClientAction::DropNewest, Some(20_000));
        let mut slow = SlowClientState::new(policy, None);
        for n in 0..5000u64 {
            let f = frame(n);
            let len = f.len();
            assert!(slow.reserve(len));
            slow.backlog.push_back(f);
        }
        assert_eq!(slow.backlog_len(), 5000);
        let moved = slow.drain_limited(
            &mut out,
            "orders",
            &sink,
            DrainBudget {
                max_frames: 4096,
                max_bytes: usize::MAX,
                deadline: None,
            },
            0,
        );
        assert_eq!(moved.frames, 4096);
        assert_eq!(slow.backlog_len(), 904);

        let large = OutFrame::from_text(format!("{{\"n\":9999,\"pad\":\"{}\"}}", "x".repeat(200)));
        let one_len = large.len();
        assert!(one_len > 64);
        assert!(slow.reserve(one_len));
        slow.backlog.push_front(large);
        let moved = slow.drain_limited(
            &mut out,
            "orders",
            &sink,
            DrainBudget {
                max_frames: 8,
                max_bytes: 64,
                deadline: None,
            },
            0,
        );
        assert_eq!(moved.frames, 1);
        assert!(moved.bytes >= one_len);
    }

    #[test]
    fn foreground_offer_drain_leaves_a_queue_slot_for_the_incoming_frame() {
        let (tx, mut rx) = mpsc::channel(3);
        let sink = DeliverySink::Wire(SessionWireSink::single(tx));
        let mut out = SubscriberOutbound::new(64);
        let mut slow = SlowClientState::new(
            SlowClientPolicy::new(SlowClientAction::DropNewest, Some(64)),
            None,
        );
        for n in 0..3u64 {
            assert_eq!(
                slow.offer(&mut out, "orders", frame(n), &sink, None),
                SlowOutcome::Delivered
            );
        }
        for n in 3..=10u64 {
            assert_eq!(
                slow.offer(&mut out, "orders", frame(n), &sink, None),
                SlowOutcome::Backlogged
            );
        }
        assert_eq!(rx.len(), 3);
        assert_eq!(slow.backlog_len(), 8);
        let _ = rx.try_recv().unwrap();
        assert_eq!(
            slow.offer(&mut out, "orders", frame(100), &sink, None),
            SlowOutcome::Backlogged
        );
        assert_eq!(
            rx.len(),
            2,
            "nested drain must not consume the last free slot"
        );
        assert_eq!(slow.backlog_len(), 9);
    }

    #[test]
    fn wire_batch_hands_off_multiple_frames_in_one_queue_item() {
        let (lane, mut rx) = WireQueueLane::pair(64, DEFAULT_TOPIC_HOLD_BYTES);
        let sink = DeliverySink::WireQueue(lane);
        let mut out = SubscriberOutbound::new(64);
        let mut slow = SlowClientState::new(SlowClientPolicy::default(), None);
        for n in 0..8u64 {
            assert_eq!(
                slow.offer(
                    &mut out,
                    "orders",
                    keyed(&format!("k{n}"), n, true),
                    &sink,
                    None
                ),
                SlowOutcome::Delivered
            );
        }
        sink.flush_wire_queue();
        let mut items = Vec::new();
        while let Ok(item) = rx.try_recv() {
            items.push(item);
        }
        let logical: usize = items.iter().map(WireQueueItem::logical_frames).sum();
        assert_eq!(logical, 8, "queue items {:?}", items.len());
        assert!(
            items
                .iter()
                .any(|i| matches!(i, WireQueueItem::Batch(b) if b.len() >= 2)),
            "expected at least one multi-frame batch among {} items",
            items.len()
        );
    }

    #[test]
    fn wire_batch_legacy_fence_drains_as_singles() {
        let (lane, mut rx) = WireQueueLane::pair(64, DEFAULT_TOPIC_HOLD_BYTES);
        let sink = DeliverySink::WireQueue(lane.clone());
        let mut out = SubscriberOutbound::new(64);
        let mut slow = SlowClientState::new(SlowClientPolicy::default(), None);
        for n in 0..3u64 {
            slow.offer(
                &mut out,
                "orders",
                keyed(&format!("k{n}"), n, true),
                &sink,
                None,
            );
        }
        lane.fence_legacy_only();
        sink.flush_wire_queue();
        let mut got = Vec::new();
        while let Ok(item) = rx.try_recv() {
            match item {
                WireQueueItem::Single(f) => got.push(f.to_value()["n"].as_u64().unwrap()),
                WireQueueItem::Batch(b) => {
                    for f in b {
                        got.push(f.to_value()["n"].as_u64().unwrap());
                    }
                }
                WireQueueItem::SharedRange(_) => {}
            }
        }
        assert_eq!(got, vec![0, 1, 2]);
        assert!(
            got.len() == 3,
            "legacy fence must drain every staged frame in order"
        );
    }

    #[test]
    fn wire_batch_respects_logical_capacity() {
        let (lane, _rx) = WireQueueLane::pair(2, DEFAULT_TOPIC_HOLD_BYTES);
        let sink = DeliverySink::WireQueue(lane);
        let mut out = SubscriberOutbound::new(64);
        let mut slow = SlowClientState::new(
            SlowClientPolicy::new(SlowClientAction::DropNewest, Some(0)),
            None,
        );
        let outcomes: Vec<_> = (0..5)
            .map(|n| slow.offer(&mut out, "orders", frame(n), &sink, None))
            .collect();
        assert_eq!(outcomes[0], SlowOutcome::Delivered);
        assert_eq!(outcomes[1], SlowOutcome::Delivered);
        assert!(matches!(
            outcomes[2],
            SlowOutcome::DroppedNewest | SlowOutcome::Backlogged
        ));
    }

    #[test]
    fn drain_limited_keeps_barrier_order_under_a_byte_cap() {
        let change = |n: u64| ChangeBody {
            offset: n,
            upsert: true,
            delta: false,
            body: Arc::from(format!("\"n\":{n}}}")),
        };
        let held: VecDeque<HeldChange> = (1..=5u64)
            .map(|n| HeldChange {
                key: Arc::from("k"),
                change: change(n),
            })
            .collect();
        let bytes: usize = held
            .iter()
            .map(|h| held_change_bytes(&h.key, &h.change))
            .sum();
        let (tx, mut rx) = mpsc::channel(8);
        let sink = DeliverySink::Wire(SessionWireSink::single(tx));
        let mut out = SubscriberOutbound::new(64);
        let mut slow = SlowClientState::new(SlowClientPolicy::default(), None);
        assert!(slow.reserve(bytes));
        slow.begin_catchup(
            CatchupSegment {
                changes: held,
                sid_json: Arc::from("\"s\""),
                delivery_sid: Arc::from("s"),
                epoch: 1,
                dseq: 1,
            },
            bytes,
        );
        let per = held_change_bytes("k", &change(1));
        let mut order = Vec::new();
        loop {
            let moved = slow.drain_limited(
                &mut out,
                "orders",
                &sink,
                DrainBudget {
                    max_frames: 2,
                    max_bytes: per * 2,
                    deadline: None,
                },
                0,
            );
            while let Ok(f) = rx.try_recv() {
                order.push(f.offset());
            }
            if moved.frames == 0 {
                break;
            }
        }
        assert_eq!(order, vec![1, 2, 3, 4, 5]);
    }

    fn commit_keyed_batch(lane: &Arc<WireQueueLane>, count: u64) {
        let sink = DeliverySink::WireQueue(lane.clone());
        let mut out = SubscriberOutbound::new(64);
        let mut slow = SlowClientState::new(SlowClientPolicy::default(), None);
        for n in 0..count {
            assert_eq!(
                slow.offer(
                    &mut out,
                    "orders",
                    keyed(&format!("k{n}"), n, true),
                    &sink,
                    None
                ),
                SlowOutcome::Delivered
            );
        }
        sink.flush_wire_queue();
    }

    #[test]
    fn wire_batch_credits_reserved_before_channel_publish_race() {
        use std::sync::Barrier;
        let (lane, item_rx) = WireQueueLane::pair(64, 512 * 1024);
        let barrier = Arc::new(Barrier::new(2));
        let start = barrier.clone();
        let lane_consumer = lane.clone();
        let consumer = std::thread::spawn(move || {
            start.wait();
            let mut batch = WireQueueBatchRx {
                rx: Some(item_rx),
                lane: Some(lane_consumer.clone()),
                pending: VecDeque::new(),
                pending_shared: None,
                shared_cursor: 0,
            };
            let items: Vec<_> = {
                let rx = batch.rx.as_mut().expect("rx");
                std::iter::from_fn(|| rx.try_recv().ok()).collect()
            };
            assert!(!items.is_empty(), "commit must publish before consume");
            assert!(
                lane_consumer.logical_depth() > 0,
                "credits must be reserved before the consumer observes handoffs"
            );
            for item in items {
                if batch.ingest_item(item).is_some() {
                    while batch.try_recv().is_some() {}
                }
            }
        });
        commit_keyed_batch(&lane, 8);
        barrier.wait();
        consumer.join().expect("consumer thread");
        assert_eq!(lane.logical_depth(), 0);
    }

    #[test]
    fn wire_batch_pending_retains_lane_credits_until_drained() {
        let (lane, mut rx) = WireQueueLane::pair(8, DEFAULT_TOPIC_HOLD_BYTES);
        commit_keyed_batch(&lane, 8);
        let queued: Vec<_> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
        let batch_idx = queued
            .iter()
            .position(|i| matches!(i, WireQueueItem::Batch(b) if b.len() >= 2))
            .expect("expected a multi-frame batch handoff on the lane");
        let batch_item = queued[batch_idx].clone();
        let batch_frames = batch_item.logical_frames();
        let mut batch = WireQueueBatchRx {
            rx: None,
            lane: Some(lane.clone()),
            pending: VecDeque::new(),
            pending_shared: None,
            shared_cursor: 0,
        };
        for (idx, item) in queued.into_iter().enumerate() {
            if idx == batch_idx {
                continue;
            }
            if batch.ingest_item(item).is_some() {
                while batch.try_recv().is_some() {}
            }
        }
        assert_eq!(lane.logical_depth(), batch_frames);
        assert!(batch.ingest_item(batch_item).is_some());
        assert_eq!(lane.logical_depth(), batch_frames - 1);
        assert_eq!(batch.pending_len(), batch_frames - 1);
        while batch.try_recv().is_some() {}
        assert_eq!(lane.logical_depth(), 0);
        assert_eq!(batch.pending_len(), 0);
    }

    // Other tests create lanes concurrently. Run configuration changes in a
    // child containing only this test, so no other lane sees a transient mode.
    fn run_handoff_test_in_child(name: &str) -> bool {
        const CHILD: &str = "VOLTS_HANDOFF_TEST_CHILD";
        if std::env::var(CHILD).as_deref() == Ok(name) {
            return false;
        }
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg(format!("subscriber_delivery::tests::{name}"))
            .env(CHILD, name)
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{name}: {stdout}{}",
            String::from_utf8_lossy(&output.stderr)
        );
        true
    }

    #[test]
    fn session_batch_handoff_defaults_off() {
        if run_handoff_test_in_child("session_batch_handoff_defaults_off") {
            return;
        }
        std::env::remove_var("VOLTS_SESSION_BATCH_HANDOFF");
        assert!(!WireQueueLane::session_batch_globally_enabled());
        std::env::set_var("VOLTS_SESSION_BATCH_HANDOFF", "1");
        assert!(WireQueueLane::session_batch_globally_enabled());
        std::env::remove_var("VOLTS_SESSION_BATCH_HANDOFF");
    }

    #[test]
    fn session_ring_handoff_env_toggle() {
        if run_handoff_test_in_child("session_ring_handoff_env_toggle") {
            return;
        }
        std::env::set_var("VOLTS_SESSION_RING_HANDOFF", "0");
        let (legacy, _) = WireQueueLane::pair(4, DEFAULT_TOPIC_HOLD_BYTES);
        assert!(!legacy.uses_ring_handoff());
        std::env::set_var("VOLTS_SESSION_RING_HANDOFF", "1");
        let (ring, _) = WireQueueLane::pair(4, DEFAULT_TOPIC_HOLD_BYTES);
        assert!(ring.uses_ring_handoff());
        std::env::remove_var("VOLTS_SESSION_RING_HANDOFF");
        let (default, _) = WireQueueLane::pair(4, DEFAULT_TOPIC_HOLD_BYTES);
        assert_eq!(default.uses_ring_handoff(), SESSION_RING_HANDOFF_DEFAULT);
    }

    fn with_ring_handoff<F: FnOnce()>(f: F) {
        std::env::set_var("VOLTS_SESSION_RING_HANDOFF", "1");
        f();
        std::env::remove_var("VOLTS_SESSION_RING_HANDOFF");
    }

    #[test]
    fn session_ring_sequences_do_not_share_a_cache_line() {
        let ring = SessionWireRing::new(8);
        let head = std::ptr::addr_of!(ring.head) as usize;
        let tail = std::ptr::addr_of!(ring.tail) as usize;
        assert_eq!((head % 128, tail % 128), (0, 0));
        assert!(head.abs_diff(tail) >= 128);
    }

    #[test]
    fn session_ring_fifo_no_reorder_or_credit_drift() {
        with_ring_handoff(|| {
            let (lane, rx) = WireQueueLane::pair(16, DEFAULT_TOPIC_HOLD_BYTES);
            commit_keyed_batch(&lane, 12);
            let mut batch = WireQueueBatchRx {
                rx: Some(rx),
                lane: Some(lane.clone()),
                pending: VecDeque::new(),
                pending_shared: None,
                shared_cursor: 0,
            };
            let mut order = Vec::new();
            while let Some(f) = batch.try_recv() {
                order.push(f.to_value()["n"].as_u64().unwrap());
            }
            assert_eq!(order, (0..12).collect::<Vec<_>>());
            assert_eq!(lane.logical_depth(), 0);
        });
    }

    #[test]
    fn session_ring_quote_admission_uses_lock_free_depth() {
        with_ring_handoff(|| {
            let (lane, _rx) = WireQueueLane::pair(128, DEFAULT_TOPIC_HOLD_BYTES);
            let sink = DeliverySink::WireQueue(lane.clone());
            let out = SubscriberOutbound::new(64);
            for n in 0..64u64 {
                lane.stage(frame(n), &mut None).unwrap();
            }
            lane.flush_staged(true);
            assert_eq!(lane.logical_depth(), 64);
            assert!(
                !out.has_room_reserving("td.quotes", &sink, 0),
                "quote admission must treat ring logical depth like channel depth"
            );
        });
    }

    #[test]
    fn session_ring_backpressure_reports_full_without_dropping_staged() {
        with_ring_handoff(|| {
            let (lane, mut rx) = WireQueueLane::pair(2, DEFAULT_TOPIC_HOLD_BYTES);
            let sink = DeliverySink::WireQueue(lane.clone());
            let mut out = SubscriberOutbound::new(64);
            let mut slow = SlowClientState::new(
                SlowClientPolicy::new(SlowClientAction::DropNewest, Some(0)),
                None,
            );
            let o0 = slow.offer(&mut out, "orders", frame(0), &sink, None);
            let o1 = slow.offer(&mut out, "orders", frame(1), &sink, None);
            let o2 = slow.offer(&mut out, "orders", frame(2), &sink, None);
            assert_eq!(o0, SlowOutcome::Delivered);
            assert_eq!(o1, SlowOutcome::Delivered);
            assert!(matches!(
                o2,
                SlowOutcome::DroppedNewest | SlowOutcome::Backlogged
            ));
            let mut got = 0usize;
            while rx.try_recv().is_ok() {
                got += 1;
            }
            assert!(got >= 1);
            lane.flush_staged(true);
            while rx.try_recv().is_ok() {
                got += 1;
            }
            assert_eq!(got, 2, "must not drop committed frames");
        });
    }

    #[test]
    fn session_ring_slow_close_deferred_frame_keeps_fifo() {
        with_ring_handoff(|| {
            let sized = |tag: char, bytes: usize| {
                OutFrame::from_text(format!(
                    "{{\"tag\":\"{tag}\",\"pad\":\"{}\"}}",
                    "x".repeat(bytes)
                ))
            };
            let (lane, mut handoff_rx) = WireQueueLane::pair(4, DEFAULT_TOPIC_HOLD_BYTES);
            handoff_rx.try_recv().expect_err("empty ring");
            lane.stage(sized('2', 8), &mut None).unwrap();
            lane.stage(sized('3', 8), &mut None).unwrap();
            lane.flush_staged(true);
            let mut batch = WireQueueBatchRx {
                rx: Some(handoff_rx),
                lane: Some(lane),
                pending: VecDeque::new(),
                pending_shared: None,
                shared_cursor: 0,
            };
            let mut pending_normal = Some(sized('1', 8));
            let mut order = Vec::new();
            for _ in 0..3 {
                let Some(frame) =
                    WireQueueBatchRx::take_deferred_or_recv(&mut pending_normal, &mut batch)
                else {
                    break;
                };
                order.push(
                    frame.to_value()["tag"]
                        .as_str()
                        .and_then(|s| s.chars().next())
                        .unwrap(),
                );
            }
            assert_eq!(order, vec!['1', '2', '3']);
        });
    }

    #[tokio::test]
    async fn session_ring_parked_receiver_drains_on_seal_without_socket_activity() {
        use futures_util::FutureExt;

        let (lane, mut rx) = WireQueueLane::pair(8, DEFAULT_TOPIC_HOLD_BYTES);
        lane.set_session_ring_producer(true);
        // Poll through the initial role-change wake and park before publishing.
        // No heartbeat, socket traffic or manual session flush can rescue this.
        let wait = rx.recv_item(Some(&lane));
        tokio::pin!(wait);
        assert!(wait.as_mut().now_or_never().is_none());
        lane.stage(frame(7), &mut None).unwrap();
        lane.flush_staged(true);
        assert_eq!(lane.deferred_handoff_frames(), 1);
        let item = tokio::time::timeout(std::time::Duration::from_secs(1), wait)
            .await
            .expect("sealed batch failed to wake the session")
            .expect("lane closed");
        let mut batch = WireQueueBatchRx {
            lane: Some(lane.clone()),
            ..Default::default()
        };
        assert_eq!(n_of(&batch.ingest_item(item).expect("single frame")), 7);
        assert_eq!(lane.logical_depth(), 0);
        assert_eq!(lane.bytes_queued.load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    async fn session_ring_drop_lane_wakes_awaiting_recv_item() {
        std::env::set_var("VOLTS_SESSION_RING_HANDOFF", "1");
        let (lane, mut rx) = WireQueueLane::pair(4, DEFAULT_TOPIC_HOLD_BYTES);
        let waiter = tokio::spawn(async move { rx.recv_item(None).await });
        drop(lane);
        let got = tokio::time::timeout(std::time::Duration::from_secs(1), waiter)
            .await
            .expect("recv_item must not hang after producer drop")
            .expect("join");
        assert!(got.is_none());
        std::env::remove_var("VOLTS_SESSION_RING_HANDOFF");
    }

    #[test]
    fn session_ring_drop_rx_closes_lane_handoff() {
        std::env::set_var("VOLTS_SESSION_RING_HANDOFF", "1");
        let (lane, rx) = WireQueueLane::pair(4, DEFAULT_TOPIC_HOLD_BYTES);
        drop(rx);
        assert!(lane.is_handoff_closed());
        std::env::remove_var("VOLTS_SESSION_RING_HANDOFF");
    }

    #[test]
    fn session_ring_concurrent_producer_consumer_credit_race() {
        use std::sync::Barrier;
        with_ring_handoff(|| {
            let (lane, item_rx) = WireQueueLane::pair(64, 512 * 1024);
            let barrier = Arc::new(Barrier::new(2));
            let start = barrier.clone();
            let lane_consumer = lane.clone();
            let consumer = std::thread::spawn(move || {
                start.wait();
                let mut batch = WireQueueBatchRx {
                    rx: Some(item_rx),
                    lane: Some(lane_consumer.clone()),
                    pending: VecDeque::new(),
                    pending_shared: None,
                    shared_cursor: 0,
                };
                let mut logical_sum = 0usize;
                while logical_sum < 8 {
                    if let Some(f) = batch.try_recv() {
                        logical_sum += 1;
                        let _ = f;
                    }
                }
                assert_eq!(lane_consumer.logical_depth(), 0);
            });
            commit_keyed_batch(&lane, 8);
            barrier.wait();
            consumer.join().expect("consumer");
            assert_eq!(lane.logical_depth(), 0);
        });
    }

    #[test]
    fn flush_hold_lanes_seals_every_touched_lane() {
        let (lane_a, mut rx_a) = WireQueueLane::pair(64, DEFAULT_TOPIC_HOLD_BYTES);
        let (lane_b, mut rx_b) = WireQueueLane::pair(64, DEFAULT_TOPIC_HOLD_BYTES);
        for n in 0..4u64 {
            lane_a
                .stage(keyed(&format!("a{n}"), n, true), &mut None)
                .unwrap();
            lane_b
                .stage(keyed(&format!("b{n}"), n, true), &mut None)
                .unwrap();
        }
        let mut touched = Vec::new();
        WireQueueLane::merge_touch_lanes(&mut touched, &[lane_a.clone(), lane_b.clone()]);
        assert_eq!(touched.len(), 2);
        WireQueueLane::flush_hold_lanes(&touched);
        let a_frames: usize = std::iter::from_fn(|| rx_a.try_recv().ok())
            .map(|i| i.logical_frames())
            .sum();
        let b_frames: usize = std::iter::from_fn(|| rx_b.try_recv().ok())
            .map(|i| i.logical_frames())
            .sum();
        assert_eq!(a_frames, 4);
        assert_eq!(b_frames, 4);
    }

    #[test]
    fn wire_batch_deferred_frame_preempts_batch_recv_and_is_not_overwritten() {
        let sized =
            |tag: char, bytes: usize| OutFrame::from_text(format!("{tag}{}", "x".repeat(bytes)));
        let (tx, item_rx) = mpsc::channel(4);
        tx.try_send(WireQueueItem::Single(sized('2', 8))).unwrap();
        tx.try_send(WireQueueItem::Single(sized('3', 8))).unwrap();
        drop(tx);
        let mut batch = WireQueueBatchRx {
            rx: Some(WireQueueHandoffRx::Mpsc(item_rx)),
            lane: None,
            pending: VecDeque::new(),
            pending_shared: None,
            shared_cursor: 0,
        };
        let mut pending_normal = Some(sized('1', 8));
        let byte_cap = 32usize;

        // Slice 1: one frame already in the socket slice; deferred frame does not fit.
        let slice_f = 1usize;
        let slice_b = 26usize;
        let frame =
            WireQueueBatchRx::take_deferred_or_recv(&mut pending_normal, &mut batch).expect("one");
        let room = byte_cap.saturating_sub(slice_b);
        assert!(slice_f > 0 && frame.len() > room);
        assert!(!WireQueueBatchRx::defer_if_no_room(
            &mut pending_normal,
            frame,
            false,
        ));
        assert!(pending_normal.is_some());

        // Slice 2: fresh budget — deferred frame must run before batch items.
        let mut order = Vec::new();
        let mut slice_b = 0usize;
        for _ in 0..3 {
            let Some(frame) =
                WireQueueBatchRx::take_deferred_or_recv(&mut pending_normal, &mut batch)
            else {
                break;
            };
            let byte_len = frame.len();
            let room = byte_cap.saturating_sub(slice_b);
            let fits = order.is_empty() || byte_len <= room;
            if fits {
                order.push(frame.into_text().chars().next().expect("tag"));
                slice_b += byte_len;
            } else {
                assert!(!WireQueueBatchRx::defer_if_no_room(
                    &mut pending_normal,
                    frame,
                    false,
                ));
                break;
            }
        }
        assert_eq!(
            order,
            vec!['1', '2', '3'],
            "strict FIFO: deferred first, then batch queue, no overwrites"
        );
    }

    #[test]
    fn session_ring_producer_defers_topic_owner_then_session_flushes_fifo() {
        with_ring_handoff(|| {
            let (lane, mut rx) = WireQueueLane::pair(8, DEFAULT_TOPIC_HOLD_BYTES);
            lane.set_session_ring_producer(true);
            assert!(lane.session_ring_producer_active());
            commit_keyed_batch(&lane, 6);
            assert_eq!(lane.deferred_handoff_frames(), 6);
            assert_eq!(lane.staged_frame_count(), 0);
            assert!(rx.try_recv().is_err());
            lane.refill_session_ring();
            let mut batch = WireQueueBatchRx {
                rx: Some(rx),
                lane: Some(lane.clone()),
                pending: VecDeque::new(),
                pending_shared: None,
                shared_cursor: 0,
            };
            let mut order = Vec::new();
            while let Some(f) = batch.try_recv() {
                order.push(f.to_value()["n"].as_u64().unwrap());
            }
            assert_eq!(order, (0..6).collect::<Vec<_>>());
            assert_eq!(lane.logical_depth(), 0);
        });
    }

    #[test]
    fn session_ring_ready_drain_preserves_sealed_fifo_and_credits() {
        with_ring_handoff(|| {
            let (lane, rx) = WireQueueLane::pair(8, DEFAULT_TOPIC_HOLD_BYTES);
            lane.set_session_ring_producer(true);
            let mut batch = WireQueueBatchRx {
                rx: Some(rx),
                lane: Some(lane.clone()),
                ..Default::default()
            };
            lane.stage(frame(1), &mut None).unwrap();
            lane.flush_staged(true);
            lane.stage(frame(2), &mut None).unwrap();
            assert_eq!(batch.queued_len(), 2);
            assert_eq!(batch.try_recv().unwrap().to_value()["n"], 1);
            assert_eq!(batch.queued_len(), 1);
            lane.flush_staged(true);
            assert_eq!(batch.try_recv().unwrap().to_value()["n"], 2);
            assert!(batch.try_recv().is_none());
            assert_eq!(batch.queued_len(), 0);
            assert_eq!(lane.bytes_queued.load(Ordering::Acquire), 0);
        });
    }

    #[test]
    fn session_ring_producer_demotion_drains_deferred_to_ring() {
        with_ring_handoff(|| {
            let (lane, mut rx) = WireQueueLane::pair(8, DEFAULT_TOPIC_HOLD_BYTES);
            lane.set_session_ring_producer(true);
            lane.stage(frame(1), &mut None).unwrap();
            lane.flush_staged(true);
            assert_eq!(lane.deferred_handoff_frames(), 1);
            lane.set_session_ring_producer(false);
            assert!(rx.try_recv().is_ok());
            assert_eq!(lane.deferred_handoff_frames(), 0);
        });
    }

    #[test]
    fn shared_range_lease_clone_balanced_drop() {
        use crate::frame::SubscriptionWireIdentity;
        use crate::shared_ordered_fanout::{test_fanout_block, SharedChangeEntry};
        let block = test_fanout_block(vec![SharedChangeEntry {
            offset: 9,
            upsert: true,
            delta: false,
            body: Arc::from("{\"n\":1}"),
            key: Arc::from("k"),
        }]);
        let wire = SubscriptionWireIdentity::intern(&Arc::from("\"s\""), &Arc::from("\"d\""), 1);
        let a = SharedFanoutRangeItem::new(block.clone(), 0, 1, 1, 1, wire.clone());
        assert_eq!(block.outstanding_leases(), 1);
        let b = a.clone();
        assert_eq!(block.outstanding_leases(), 2);
        drop(b);
        assert_eq!(block.outstanding_leases(), 1);
        drop(a);
        assert_eq!(block.outstanding_leases(), 0);
    }

    #[test]
    fn legacy_shared_range_partial_stage_reconciles_prefix() {
        let (lane, rx) = WireQueueLane::pair(1, DEFAULT_TOPIC_HOLD_BYTES);
        lane.fence_legacy_only();
        use crate::frame::SubscriptionWireIdentity;
        use crate::shared_ordered_fanout::{test_fanout_block, SharedChangeEntry};
        let block = test_fanout_block(vec![
            SharedChangeEntry {
                offset: 1,
                upsert: true,
                delta: false,
                body: Arc::from("{\"n\":1}"),
                key: Arc::from("k0"),
            },
            SharedChangeEntry {
                offset: 2,
                upsert: true,
                delta: false,
                body: Arc::from("{\"n\":2}"),
                key: Arc::from("k1"),
            },
        ]);
        let wire = SubscriptionWireIdentity::intern(&Arc::from("\"s\""), &Arc::from("\"d\""), 1);
        let item = SharedFanoutRangeItem::new(block, 0, 2, 10, 1, wire);
        let remainder = match lane.admit_shared_range(item, &mut None) {
            Ok(()) => panic!("expected partial refusal"),
            Err(rest) => rest,
        };
        assert_eq!(remainder.start, 1);
        lane.flush_staged(true);
        let mut batch = WireQueueBatchRx {
            rx: Some(rx),
            lane: Some(lane.clone()),
            pending: VecDeque::new(),
            pending_shared: None,
            shared_cursor: 0,
        };
        let first = batch.try_recv().expect("prefix frame committed");
        assert_eq!(first.offset(), 1);
        assert_eq!(lane.logical_depth(), 0);
        lane.admit_shared_range(remainder, &mut None).unwrap();
        lane.flush_staged(true);
        let second = batch.try_recv().expect("retry must not duplicate prefix");
        assert_eq!(second.offset(), 2);
    }
}
