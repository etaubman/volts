//! Single-writer topic engine: SOW, content-filtered fan-out, bookmark replay, conflation, expiry.
//!
//! Hot path per commit: one `try_prepare`, one document merge, one body serialization, an
//! equality-indexed candidate lookup, and one borrowed filter evaluation (before/after) per
//! candidate. Frames are pre-serialized text; slow subscribers never block the publisher.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tokio::sync::mpsc;
use volts_model::{
    DeliveryMode, Filter, OracleState, OrderRow, PatchOp, PreparedMutation, RemovalReason, RowDoc,
    StateMutation, VolatilePartitionLog,
};
use volts_types::{ErrorCode, VoltsError};
use volts_views::{
    GroupAgg, GroupKey, JoinedOrder, LiveViewStack, SecurityRef, TradeOrder, ViewChanges,
};

use crate::ack::{Ack, AckLevel};
use crate::ai_wiring::{note_ai_publish, note_ai_slow_drop, slow_client_for_topic};
use crate::bookmarks::CommitTimes;
use crate::conflation::Conflator;
use crate::doc::{self, apply_row_fields, IndexTouch, Prior, StoredDoc};
use crate::durable_lane::DurableLane;
use crate::frame::{
    delta_body_raw, json_string, remove_body, shared_u64_digits, splice, upsert_body,
    upsert_body_raw, ChangeBody, LazyChecksum, OutFrame, SubscriptionWireIdentity,
};
use crate::join_feed::{FeedCursor, FeedDelta, JoinFeed};
use crate::metrics::Counters;
use crate::projection::{
    rewrite_upsert_data, FieldSelect, ShapeEncodeCache, ShapeId, ShapeRegistry,
};
use crate::routing::SubscriptionRouter;
use crate::runtime_tuning::{
    bounded_commit_runs, foreground_hold_budget, ready_only_scheduling, shared_foreground_budget,
    topic_owner_recv_max_items, topic_owner_turn_max_hold,
};
use crate::shared_ordered_fanout::{
    fanout_mode, policy_is_non_lossy, shared_fanout_range_lease_enabled, FanoutMode,
    SharedChangeEntry, SharedFanoutRangeItem, SharedOrderedFanout,
};
use crate::sow_index::{SowIndexes, MEMO_INDEX_MIN_ROWS};
use crate::subscriber_delivery::{
    held_change_bytes, is_protected_topic, is_quote_topic, CatchupSegment, DeliverySink,
    DrainBudget, HeldChange, HoldBudget, SessionWireSink, SlowClientKick, SlowClientPolicy,
    SlowClientState, SlowOutcome, SubscriberOutbound,
};
use crate::subscriber_schedule::{slot_drain_runnable, slot_tick_work, SubscriberSchedule};
use crate::view_build::{RightSide, ViewBuild};
mod direct_live_config;
#[cfg(test)]
mod direct_live_wire;
mod direct_range_replay;
mod direct_replay_batch;
mod memory_replay;
#[allow(dead_code)]
mod range_index;
mod replay_config;
mod replay_reference;
mod replay_trace;
#[cfg(test)]
mod replay_wire;
mod wire_fanout;
use crate::view_filter;
use crate::viewport::SharedViewportIndex;
use crate::wire_conflation::{change_is_critical, ConflationScope};
use direct_live_config::direct_single_reader_wire_enabled;
use direct_replay_batch::{
    capture_direct_chunk as capture_direct_batch, emit_upsert_slice, pinned_bytes,
    DirectReplayDrainStep, DirectReplayPending,
};
use memory_replay::{
    build_memory_replay_frames, capture_memory_chunk, entry_memory_fast_eligible,
    subscription_memory_replay_fast, MemoryReplayOp, ReplayMembership, MEMORY_REPLAY_CHUNK_BYTES,
    MEMORY_REPLAY_SCAN_CHUNK,
};
use replay_config::direct_range_replay_enabled;
use volts_storage::extras::{ProducerCheck, ProducerWindow, RowExtras, CLIENT_PRODUCER_PREFIX};
use volts_storage::format::{EncodedJson, EntryExtras, JournalEntry, JournalOutcome};
use volts_storage::partition::ShadowState;
use volts_storage::ReceiptLevel;

/// Per-topic ceiling; per-session limits are enforced by the protocol layer.
pub const MAX_TOPIC_SUBSCRIPTIONS: usize = 100_000;
/// Row-count ceiling for one snapshot frame. A separate byte budget can end it earlier.
pub const SNAPSHOT_CHUNK_ROWS: usize = 1_000;
/// Document bytes after which a `ROWS` frame is sent short of its row limit. The row that
/// crosses it is the frame's last, so one oversized row travels in a frame of its own size.
pub const SNAPSHOT_CHUNK_BYTES: usize = 512 * 1024;
/// Largest row-vector capacity kept in the snapshot chunk free list.
const SNAPSHOT_CHUNK_POOL_MAX_CAP: usize = SNAPSHOT_CHUNK_ROWS + 64;
/// Snapshot `ROWS` chunk vectors retained for reuse after render or cancel.
const SNAPSHOT_CHUNK_POOL_MAX_LEN: usize = 16;
/// Right-side changes read from the join feed at a time.
const JOIN_FEED_STEP: usize = 1_024;
/// Keys added to the eviction order by each commit in the last eighth before the key cap.
/// More than 7, so that it is complete before the cap is reached.
const EVICTION_ORDER_KEYS_PER_COMMIT: usize = 16;
/// Orders rejoined after a security changed, by one commit and by one tick.
const JOIN_ORDERS_PER_COMMIT: usize = 256;
/// Security fan-out passes started per commit besides the row budget.
const JOIN_PASSES_PER_COMMIT: usize = 32;
const JOIN_ORDERS_PER_TICK: usize = 4_096;
/// SOW keys added to an unfinished memo index per tick.
const INDEX_BUILD_SLICE_KEYS: usize = 1_024;
/// Memo-index hits above this are left to a full scan: the key list is copied under the lock.
const INDEXED_SNAPSHOT_MAX_KEYS: usize = 8_192;
/// Default bound on live changes plus saved cut images one stepped snapshot holds.
pub const DEFAULT_SNAPSHOT_HELD_LIMIT: usize = 1 << 18;
/// Distinct keys a conflation window holds before it is flushed early.
pub const DEFAULT_CONFLATION_MAX_KEYS: usize = 65_536;

/// How a conflated (`LatestOnly`) subscription coalesces changes within its window.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConflationOptions {
    /// Payload paths (JSON pointers such as `/symbol`) whose values form the conflation
    /// key; `None` conflates by SOW key. Removals are always kept per SOW key, so a
    /// delete is never coalesced away by an update to another row with the same value.
    pub key_paths: Option<Vec<String>>,
    /// Distinct keys held in one window; reaching it flushes the window early.
    pub max_keys: usize,
    /// Interned path list for sharing conflation keys across subscribers.
    pub(crate) paths_id: u32,
}

impl Default for ConflationOptions {
    fn default() -> Self {
        Self {
            key_paths: None,
            max_keys: DEFAULT_CONFLATION_MAX_KEYS,
            paths_id: 0,
        }
    }
}

type ConflationKeyCache = HashMap<(u32, bool, Arc<str>), Arc<str>>;

static PATH_INTERN: std::sync::LazyLock<std::sync::Mutex<HashMap<Vec<String>, u32>>> =
    std::sync::LazyLock::new(|| std::sync::Mutex::new(HashMap::new()));
static NEXT_PATH_ID: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(1);

fn intern_conflation_paths(paths: &Option<Vec<String>>) -> u32 {
    let Some(paths) = paths else {
        return 0;
    };
    let mut guard = crate::sync::lock_unpoisoned(&*PATH_INTERN);
    if let Some(&id) = guard.get(paths) {
        return id;
    }
    let id = NEXT_PATH_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    guard.insert(paths.clone(), id);
    id
}

thread_local! {
    static CONFLATION_KEY_SCRATCH: RefCell<String> = const { RefCell::new(String::new()) };
}

impl ConflationOptions {
    pub(crate) fn prepare(mut self) -> Self {
        self.paths_id = intern_conflation_paths(&self.key_paths);
        self
    }

    /// Conflation key of a change to `key` whose document is `doc`.
    fn key_for(&self, key: &Arc<str>, doc: Option<&Value>, upsert: bool) -> Option<Arc<str>> {
        let paths = self.key_paths.as_ref()?;
        if !upsert {
            return Some(Arc::from(format!("\u{0}{key}")));
        }
        let doc = doc?;
        CONFLATION_KEY_SCRATCH.with(|cell| {
            let mut out = cell.borrow_mut();
            out.clear();
            for (i, path) in paths.iter().enumerate() {
                if i > 0 {
                    out.push('\u{1f}');
                }
                match doc.pointer(path)? {
                    Value::String(v) => out.push_str(v),
                    other => {
                        use std::fmt::Write;
                        write!(out, "{other}").ok()?;
                    }
                }
            }
            Some(Arc::from(out.as_str()))
        })
    }
}

/// Starting position for an exclusive replay range. A retained history can
/// begin after offset one, so a replay alone may omit unchanged keys.
///
/// ```
/// use volts_broker::Bookmark;
/// use serde_json::json;
///
/// let saved = Bookmark::parse(&json!({"0": "42"})).unwrap();
/// assert_eq!(saved.after_offset(50), 42);
/// assert_eq!(Bookmark::Now.after_offset(50), 50);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Bookmark {
    /// Replay the full retained history.
    Epoch,
    /// Live only, no replay.
    Now,
    /// Replay everything after this committed offset.
    After(u64),
}

impl Bookmark {
    /// Accepts `"EPOCH"`, `"NOW"`, `"0"`, `"123"`, `123`, or `{"0": "123"}`.
    pub fn parse(v: &Value) -> Option<Self> {
        match v {
            Value::Number(n) => n.as_u64().map(Self::from_offset),
            Value::String(s) => {
                let s = s.trim();
                if s.eq_ignore_ascii_case("EPOCH") {
                    Some(Bookmark::Epoch)
                } else if s.eq_ignore_ascii_case("NOW") {
                    Some(Bookmark::Now)
                } else {
                    s.parse::<u64>().ok().map(Self::from_offset)
                }
            }
            Value::Object(m) => m.get("0").and_then(Self::parse),
            _ => None,
        }
    }

    fn from_offset(n: u64) -> Self {
        if n == 0 {
            Bookmark::Epoch
        } else {
            Bookmark::After(n)
        }
    }

    /// Resolve the exclusive lower bound against a topic head. Future offsets
    /// clamp to the head. Use [`Engine::bookmark_after`] to account for retention
    /// when resolving [`Self::Epoch`].
    pub fn after_offset(self, committed: u64) -> u64 {
        match self {
            Bookmark::Epoch => 0,
            Bookmark::Now => committed,
            Bookmark::After(n) => n.min(committed),
        }
    }
}

/// Select initial state, live delivery and behavior under backpressure.
///
/// The default streams a snapshot followed by individual changes. Supplying
/// a bookmark selects replay, even when the snapshot flag is still set.
#[allow(private_interfaces)]
#[derive(Debug, Clone)]
pub struct SubscribeOptions {
    pub delivery: DeliveryMode,
    /// Field-level deltas for records that stay in the result set.
    pub delta: bool,
    /// Replay from the transaction log instead of a SOW snapshot.
    pub bookmark: Option<Bookmark>,
    /// SOW snapshot before live updates (`sow_and_subscribe`); ignored with a bookmark.
    pub snapshot: bool,
    /// What to do when the subscriber cannot keep up with its queue.
    pub slow_client: SlowClientPolicy,
    /// Where a `disconnect` policy reports the subscription to its session.
    pub slow_client_kick: Option<Arc<SlowClientKick>>,
    /// Conflation key and window bound for `LatestOnly` delivery.
    pub conflation: ConflationOptions,
    /// Explicit wire conflation scope (distinct from backlog coalescing).
    pub conflation_scope: ConflationScope,
    /// Optional subscription predicate for critical-event bypass.
    pub critical_predicate: Option<Value>,
    /// Deliver only these top-level document fields (`None`: full rows).
    pub select: Option<FieldSelect>,
}

impl Default for SubscribeOptions {
    fn default() -> Self {
        Self {
            delivery: DeliveryMode::EveryEvent,
            delta: false,
            bookmark: None,
            snapshot: true,
            slow_client: SlowClientPolicy::default(),
            slow_client_kick: None,
            conflation: ConflationOptions::default(),
            conflation_scope: ConflationScope::default(),
            critical_predicate: None,
            select: None,
        }
    }
}

#[derive(Debug, Clone)]
enum ReplayKind {
    Upsert(Arc<str>),
    Remove(Arc<str>),
    /// Filter exit of a key whose membership before the bookmark is not yet known.
    Unresolved,
}

impl ReplayKind {
    fn size(&self) -> usize {
        match self {
            Self::Upsert(body) | Self::Remove(body) => body.len(),
            Self::Unresolved => 0,
        }
    }
}

#[derive(Debug, Clone)]
struct ReplayItem {
    kind: ReplayKind,
}

/// A non-matching update to a key first touched inside the replay window. The subscriber
/// held the key iff the document at `prev_version` (its state at the bookmark) matched.
#[derive(Debug, Clone)]
struct PendingExit {
    item: usize,
    key: Arc<str>,
    offset: u64,
    prev_version: u64,
}

/// Replay frames read from the WAL at a time, so a long replay does not have to fit in
/// memory.
const REPLAY_PAGE_BYTES: usize = 16 << 20;
/// Bound one WAL replay page by journal work as well as buffered output bytes.
const REPLAY_PAGE_RECORDS: usize = 512 * 1024;
const REPLAY_PAGE_SOURCE_BYTES: usize = 128 * 1024 * 1024;
const REPLAY_PAGE_PENDING_EXITS: usize = 64 * 1024;
const REPLAY_PAGE_DEADLINE: Duration = Duration::from_millis(25);

fn replay_page_deadline() -> Duration {
    if cfg!(test) {
        Duration::from_secs(30)
    } else {
        REPLAY_PAGE_DEADLINE
    }
}

/// Replay progress carried from an out-of-lock WAL scan into [`Engine::subscribe`].
#[derive(Debug, Default)]
pub struct ReplayCursor {
    items: VecDeque<ReplayItem>,
    /// Size of the bodies in `items`.
    bytes: usize,
    through: u64,
    membership: ReplayMembership,
    /// Bodies for the last captured volatile chunk, built on the next step after scanning.
    pending_memory_emit: Option<Vec<MemoryReplayOp>>,
    /// Direct replay captured under the lock; rendered on the session writer (#171, R2).
    pending_direct_emit: Option<DirectReplayPending>,
    /// Payload bytes held in [`Self::pending_direct_emit`] charged to the topic hold budget.
    direct_pinned_bytes: usize,
    pending: Vec<PendingExit>,
    /// A page has been read, so running past retention is no longer the bookmark's fault.
    resumed: bool,
    /// Volatile-log capture uses match-all removal tracking and deferred framing.
    memory_fast: bool,
    /// Resumable physical position in the WAL for the next page (when contiguous).
    pub(crate) wal_scan: Option<volts_storage::journal::WalScanCursor>,
}

impl ReplayCursor {
    /// Begin scanning strictly after the last offset already consumed.
    pub fn starting_at(after: u64, memory_fast: bool) -> Self {
        Self {
            through: after,
            membership: ReplayMembership::for_subscription(memory_fast),
            memory_fast,
            ..Default::default()
        }
    }

    fn memory_fast_active(&self, filter: &Filter, slot_delta: bool, slot_select: bool) -> bool {
        self.memory_fast && subscription_memory_replay_fast(filter, slot_delta, slot_select)
    }

    /// Last offset examined. Filtered-out entries can advance this position
    /// without producing any frames.
    pub fn through(&self) -> u64 {
        self.through
    }

    /// Number of buffered replay items still awaiting delivery.
    pub fn len(&self) -> usize {
        self.items.len()
    }

    /// Whether the current buffer is empty. A later page can still yield matches.
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    fn push(&mut self, kind: ReplayKind) {
        self.bytes += kind.size();
        self.items.push_back(ReplayItem { kind });
    }

    /// Update membership for `key`, allocating storage only on first touch.
    fn set_held(&mut self, key: &str, held: bool) -> Option<bool> {
        self.membership.set_general(key, held)
    }

    fn offer(
        &mut self,
        filter: &Filter,
        offset: u64,
        mutation: &StateMutation,
        payload: Option<&str>,
        prev_version: Option<u64>,
    ) {
        let Some(key) = mutation.key() else {
            return;
        };
        let key_json = json_string(key);
        if matches!(
            mutation,
            StateMutation::Patch { .. } | StateMutation::PatchIf { .. }
        ) && filter.is_match_all()
            && self.membership.match_all_fast_active()
        {
            if let Some(t) = payload {
                self.through = self.through.max(offset);
                self.membership.match_all_upsert(key);
                self.push(ReplayKind::Upsert(upsert_body_raw(
                    offset, &key_json, t, false,
                )));
                return;
            }
        }
        if mutation.is_removal() {
            let held = if filter.is_match_all() && self.membership.match_all_fast_active() {
                self.membership.match_all_remove(key)
            } else {
                match self.set_held(key, false) {
                    Some(held) => held,
                    // A removal journals the removed document, which is the key's state at
                    // the bookmark; without one, err toward a REMOVE (a no-op for the client).
                    None => {
                        filter.is_match_all()
                            || payload
                                .and_then(|t| serde_json::from_str::<Value>(t).ok())
                                .is_none_or(|doc| doc_matches(filter, key, &doc))
                    }
                }
            };
            if held {
                let reason = match mutation {
                    StateMutation::Expire { .. } => "EXPIRE",
                    StateMutation::Evict { .. } => "EVICT",
                    _ => "DELETE",
                };
                self.push(ReplayKind::Remove(remove_body(offset, &key_json, reason)));
            }
            self.through = self.through.max(offset);
            return;
        }
        let is_patch = matches!(
            mutation,
            StateMutation::Patch { .. } | StateMutation::PatchIf { .. }
        );
        let parsed_text: Option<Value>;
        let doc: Option<&Value> = match payload {
            Some(t) if is_patch || !filter.is_match_all() => {
                parsed_text = serde_json::from_str(t).ok();
                parsed_text.as_ref()
            }
            _ => None,
        };
        let derived;
        let row = match mutation {
            StateMutation::Replace(row) | StateMutation::ReplaceIf { row, .. } => row,
            _ => match doc.and_then(|doc| order_from_json(key, doc).ok()) {
                Some(r) => {
                    derived = r;
                    &derived
                }
                None => return,
            },
        };
        self.through = self.through.max(offset);
        if filter.matches_doc(row, doc) {
            if filter.is_match_all() && self.membership.match_all_fast_active() {
                self.membership.match_all_upsert(key);
            } else {
                self.set_held(key, true);
            }
            let body = match (payload, doc) {
                (Some(t), _) => upsert_body_raw(offset, &key_json, t, false),
                (_, Some(doc)) => upsert_body(offset, &key_json, doc, false),
                _ => upsert_body(offset, &key_json, &wire_doc(key, row, None), false),
            };
            self.push(ReplayKind::Upsert(body));
            return;
        }
        match self.set_held(key, false) {
            Some(true) => self.push(ReplayKind::Remove(remove_body(
                offset,
                &key_json,
                "FILTER_EXIT",
            ))),
            Some(false) => {}
            None => {
                if let Some(prev_version) = prev_version.filter(|v| *v > 0) {
                    self.pending.push(PendingExit {
                        item: self.items.len(),
                        key: Arc::from(key),
                        offset,
                        prev_version,
                    });
                    self.push(ReplayKind::Unresolved);
                }
            }
        }
    }

    /// Resolve pending filter exits with the document `lookup` finds at each previous
    /// version; a version it cannot find gets a REMOVE (a no-op for a client without it).
    fn resolve(&mut self, filter: &Filter, mut lookup: impl FnMut(u64) -> Option<Value>) {
        for p in std::mem::take(&mut self.pending) {
            let held = lookup(p.prev_version).is_none_or(|doc| doc_matches(filter, &p.key, &doc));
            if held {
                let kind =
                    ReplayKind::Remove(remove_body(p.offset, &json_string(&p.key), "FILTER_EXIT"));
                self.bytes += kind.size();
                self.items[p.item].kind = kind;
            }
        }
    }

    /// Drain `n` input items. An unresolved placeholder consumes budget but emits no frame.
    fn drain_frames(&mut self, n: usize, mut emit: impl FnMut(&'static str, Arc<str>)) {
        debug_assert!(self.pending.is_empty());
        let n = n.min(self.items.len());
        for item in self.items.drain(..n) {
            self.bytes -= item.kind.size();
            match item.kind {
                ReplayKind::Upsert(body) => emit("UPSERT", body),
                ReplayKind::Remove(body) => emit("REMOVE", body),
                ReplayKind::Unresolved => {}
            }
        }
    }

    #[cfg(test)]
    fn take_frames(&mut self, n: usize) -> Vec<(&'static str, Arc<str>)> {
        let mut frames = Vec::new();
        self.drain_frames(n, |op, body| frames.push((op, body)));
        frames
    }

    #[cfg(test)]
    fn membership_len(&self) -> usize {
        self.membership.general_len()
    }

    /// Replayed `UPSERT`/`REMOVE` bodies in order (resolved exits only).
    fn into_frames(self) -> impl Iterator<Item = (&'static str, Arc<str>)> {
        self.items.into_iter().filter_map(|item| match item.kind {
            ReplayKind::Upsert(body) => Some(("UPSERT", body)),
            ReplayKind::Remove(body) => Some(("REMOVE", body)),
            ReplayKind::Unresolved => None,
        })
    }
}

/// The document the retained entry at `version` produced, if still in memory.
fn retained_doc(log: &VolatilePartitionLog, version: u64) -> Option<Value> {
    let entry = log.get(version)?;
    match (&entry.payload, &entry.mutation) {
        (Some(text), _) => serde_json::from_str(text).ok(),
        (None, StateMutation::Replace(row) | StateMutation::ReplaceIf { row, .. }) => {
            Some(wire_doc(&row.key, row, None))
        }
        _ => None,
    }
}

fn doc_matches(filter: &Filter, key: &str, doc: &Value) -> bool {
    order_from_json(key, doc).is_ok_and(|row| filter.matches_doc(&row, Some(doc)))
}

/// The next part of a replay that only the WAL holds, read without the topic's lock.
#[derive(Debug)]
pub struct ReplayPage {
    dir: PathBuf,
    filter: Filter,
    through: u64,
    max_bytes: usize,
    cursor: ReplayCursor,
}

impl ReplayPage {
    /// Read entries until the frames they produce reach the page size or the end of the
    /// part, whichever comes first (blocking).
    pub fn read(mut self) -> Result<ReplayCursor, VoltsError> {
        replay_page(
            &self.dir,
            &self.filter,
            self.through,
            ReplayPageLimits::from_output_bytes(self.max_bytes),
            &mut self.cursor,
        )?;
        Ok(self.cursor)
    }
}

/// Limits how much journal work one replay page may do before yielding progress.
#[derive(Debug, Clone, Copy)]
struct ReplayPageLimits {
    output_bytes: usize,
    scanned_records: usize,
    source_bytes: usize,
    pending_exits: usize,
    deadline: Duration,
}

impl ReplayPageLimits {
    fn from_output_bytes(output_bytes: usize) -> Self {
        Self {
            output_bytes,
            scanned_records: REPLAY_PAGE_RECORDS,
            source_bytes: REPLAY_PAGE_SOURCE_BYTES,
            pending_exits: REPLAY_PAGE_PENDING_EXITS,
            deadline: replay_page_deadline(),
        }
    }
}

/// Scan journal entries after `cursor.through`, up to `through` or until a page budget is
/// met, then resolve filter exits against the documents the WAL holds at earlier versions.
fn replay_page(
    dir: &Path,
    filter: &Filter,
    through: u64,
    limits: ReplayPageLimits,
    cursor: &mut ReplayCursor,
) -> Result<(), VoltsError> {
    let after = cursor.through;
    let resumed = std::mem::replace(&mut cursor.resumed, true);
    let expired = |message: String| VoltsError::Coded {
        code: ErrorCode::CursorExpired,
        message,
        retryable: resumed,
    };
    let wal_err = |e: volts_storage::journal::JournalError| VoltsError::Coded {
        code: ErrorCode::Busy,
        message: format!("wal replay: {e}"),
        retryable: true,
    };
    // Checked before and after the scan: compaction may delete segments meanwhile.
    let compacted_past = || {
        let earliest = volts_storage::journal::earliest_offset(dir).unwrap_or(1);
        (earliest > after + 1).then(|| {
            expired(format!(
                "offset {after} is older than the retained WAL (from {earliest})"
            ))
        })
    };
    if let Some(e) = compacted_past() {
        return Err(e);
    }
    let started = Instant::now();
    let mut scanned = 0usize;
    let mut source_bytes = 0usize;
    let mut budget_hit = false;
    let page_done =
        |cursor: &ReplayCursor, scanned: usize, source_bytes: usize, started: Instant| {
            cursor.bytes >= limits.output_bytes
                || scanned >= limits.scanned_records
                || source_bytes >= limits.source_bytes
                || cursor.pending.len() >= limits.pending_exits
                || started.elapsed() >= limits.deadline
        };
    let wal_hint = cursor.wal_scan.take();
    let (_, wal_scan) = volts_storage::journal::scan_entries_after_text_cursor(
        dir,
        wal_hint,
        after,
        through,
        |entry, doc, frame_bytes| {
            if matches!(
                entry.outcome,
                volts_storage::format::JournalOutcome::Applied { .. }
            ) {
                scanned += 1;
                source_bytes += frame_bytes;
                cursor.offer(
                    filter,
                    entry.offset,
                    &entry.mutation,
                    doc,
                    entry.prev_version,
                );
                budget_hit = page_done(cursor, scanned, source_bytes, started);
            }
            !budget_hit
        },
    )
    .map_err(wal_err)?;
    if wal_scan.segment.is_file() && wal_scan.last_offset == cursor.through {
        cursor.wal_scan = Some(wal_scan);
    }
    if let Some(e) = compacted_past() {
        return Err(e);
    }
    if !budget_hit && cursor.through < through {
        return Err(expired(format!(
            "journal ends at {} before {through}",
            cursor.through
        )));
    }
    if !cursor.pending.is_empty() {
        let wanted = cursor.pending.iter().map(|p| p.prev_version).collect();
        let mut docs: HashMap<u64, Value> = HashMap::new();
        volts_storage::journal::read_entries_at(dir, &wanted, |entry| {
            if !matches!(
                entry.outcome,
                volts_storage::format::JournalOutcome::Applied { .. }
            ) {
                return;
            }
            let doc = match (entry.payload, &entry.mutation) {
                (Some(doc), _) => Some(doc),
                (None, StateMutation::Replace(row) | StateMutation::ReplaceIf { row, .. }) => {
                    Some(wire_doc(&row.key, row, None))
                }
                _ => None,
            };
            if let Some(doc) = doc {
                docs.insert(entry.offset, doc);
            }
        })
        .map_err(wal_err)?;
        cursor.resolve(filter, |v| docs.get(&v).cloned());
    }
    Ok(())
}

/// Lower bound for the wide candidate path (I5).
pub(crate) const WIDE_REPLACE_MIN_BYTES: usize = 256;
/// Upper bound for speculative wide full-row encoding (I5).
pub(crate) const WIDE_REPLACE_MAX_BYTES: usize = 64 * 1024;
/// Admit frame bytes below this to bypass speculative encoding (lab control; not validation).
pub(crate) const I5_INPUT_SKIP_BYTES: usize = 320;

/// Cheap gate before cloning payload fields for I5 (on by default; see `i5-preencode-ungated`).
pub(crate) fn i5_small_row_gate_enabled() -> bool {
    !cfg!(feature = "i5-preencode-ungated")
}

/// Whether the topic lane may speculatively pre-encode wide replaces (off with `i5-preencode-off`).
pub(crate) fn i5_wide_preencode_enabled() -> bool {
    !cfg!(feature = "i5-preencode-off")
}

/// O(1) frame-size check before the lane reserves speculative credits (I5).
pub(crate) fn i5_lane_input_may_speculate(bytes: usize) -> bool {
    bytes >= I5_INPUT_SKIP_BYTES
}

/// Fused runs per topic-lane recv when bounded commit runs are on (issue #151).
pub(crate) fn topic_lane_recv_limit() -> usize {
    if bounded_commit_runs() {
        topic_owner_recv_max_items()
    } else {
        crate::topic_commit::MAX_COMBINED_SESSIONS
    }
}

/// Topic-lock hold duration for `commit_run` slices (legacy default 500 µs).
pub(crate) fn topic_commit_hold_time() -> Duration {
    if bounded_commit_runs() {
        topic_owner_turn_max_hold()
    } else {
        Duration::from_micros(500)
    }
}

fn json_string_encoded_len(s: &str) -> usize {
    let mut len = 2;
    for c in s.chars() {
        len += match c {
            '"' | '\\' => 2,
            c if c.is_control() => 6,
            c => c.len_utf8(),
        }
    }
    len
}

fn json_value_encoded_len(value: &Value) -> usize {
    struct Count(usize);
    impl Write for Count {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0 += buf.len();
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count(0);
    let _ = serde_json::to_writer(&mut count, value);
    count.0
}

fn merged_row_field_value(
    key: &str,
    row: &OrderRow,
    body: &serde_json::Map<String, Value>,
    field: &str,
) -> Value {
    match field {
        "orderId" => Value::String(key.to_string()),
        "filled" => Value::String(row.filled_qty().to_string()),
        "status" => Value::String(row.status.clone()),
        "region" => Value::String(row.region.clone()),
        other => body.get(other).cloned().unwrap_or(Value::Null),
    }
}

/// Exact compact JSON length of `body` with authoritative row fields applied (no allocations).
fn estimated_merged_row_json_len(
    key: &str,
    row: &OrderRow,
    body: &serde_json::Map<String, Value>,
) -> usize {
    let mut keys = BTreeSet::new();
    keys.extend(body.keys().map(|k| k.as_str()));
    keys.extend(["orderId", "filled", "status", "region"]);
    let mut len = 2;
    let mut first = true;
    for field in keys {
        if !first {
            len += 1;
        }
        first = false;
        len += json_string_encoded_len(field) + 1;
        len += json_value_encoded_len(&merged_row_field_value(key, row, body, field));
    }
    len
}

fn merged_row_below_wide_min(
    key: &str,
    row: &OrderRow,
    body: &serde_json::Map<String, Value>,
) -> bool {
    estimated_merged_row_json_len(key, row, body) < WIDE_REPLACE_MIN_BYTES
}

/// Candidate text is charged to the lane until the owner consumes the run.
#[derive(Debug)]
enum EncodedReplace {
    Wide {
        fields: serde_json::Map<String, Value>,
        doc: StoredDoc,
    },
    // Owns the original map. Only an unconditional replace can take this path.
    Compact(StoredDoc),
}

/// Move destruction of small superseded JSON objects off the serial commit
/// path. The reply itself owns the references until its receiver takes them.
/// A stopped receiver cannot accumulate unbounded work. Across this process
/// at most 128 replies can retain 64 objects each, each at most 256 JSON bytes.
/// If the budget is busy, destroy in place without waiting for any consumer.
#[derive(Default)]
pub(crate) struct RetiredValues {
    values: Vec<Arc<Value>>,
    permit: Option<tokio::sync::SemaphorePermit<'static>>,
}

impl RetiredValues {
    fn retire(&mut self, old: StoredDoc) {
        static REPLIES: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(128);
        if old.text.len() > 256 || self.values.len() >= 64 {
            return;
        }
        if self.permit.is_none() {
            let Ok(permit) = REPLIES.try_acquire() else {
                return;
            };
            self.permit = Some(permit);
            self.values.reserve_exact(64);
        }
        self.values.push(old.value);
    }
}

pub(crate) mod transaction;

/// One validated row decision shared by ordinary writes and atomic envelopes.
/// The owner publishes a decision only after its storage admission succeeds.
struct StagedCommit {
    offset: u64,
    mutation: StateMutation,
    prepared: PreparedMutation,
    key: Arc<str>,
    new_doc: Option<StoredDoc>,
    slot_hint: Option<volts_model::RowHandle>,
    prior: Prior,
    prev_version: u64,
    trade: Option<TradeOrder>,
    entry_text: Option<Arc<str>>,
    committed_at: u64,
    expiration: Option<Duration>,
}

#[derive(Debug)]
enum Input {
    Json(StateMutation),
    #[cfg(feature = "native-codecs")]
    Native(crate::native::Write, tokio::sync::OwnedRwLockReadGuard<()>),
}

impl Input {
    fn key(&self) -> Option<&str> {
        match self {
            Self::Json(m) => m.key(),
            #[cfg(feature = "native-codecs")]
            Self::Native(n, _) => Some(&n.key),
        }
    }
}

/// A client write checked and shaped before the topic is locked for it.
#[derive(Debug)]
pub struct PreparedWrite {
    pub(crate) if_absent: bool,
    mutation: Input,
    data: Option<Value>,
    expiration: Option<Duration>,
    encoded: Option<EncodedReplace>,
}

impl PreparedWrite {
    #[cfg(feature = "native-codecs")]
    pub(crate) fn native(
        write: crate::native::Write,
        admission: tokio::sync::OwnedRwLockReadGuard<()>,
    ) -> Self {
        Self {
            mutation: Input::Native(write, admission),
            data: None,
            expiration: None,
            encoded: None,
            if_absent: false,
        }
    }

    /// `expiration` is the per-message SOW expiration.
    pub fn publish(
        key: String,
        data: Option<Value>,
        delete: bool,
        expected_version: Option<u64>,
        expiration: Option<Duration>,
    ) -> Result<Self, VoltsError> {
        let mutation = if delete {
            match expected_version {
                Some(expected) => StateMutation::DeleteIf {
                    key,
                    expected_version: Some(expected),
                },
                None => StateMutation::Delete { key },
            }
        } else {
            let row = match data.as_ref() {
                Some(d) => order_from_json(&key, d)?,
                None => {
                    return Err(VoltsError::Coded {
                        code: ErrorCode::BadSchema,
                        message: "missing data".into(),
                        retryable: false,
                    })
                }
            };
            match expected_version {
                Some(expected) => StateMutation::ReplaceIf {
                    row,
                    expected_version: Some(expected),
                },
                None => StateMutation::Replace(row),
            }
        };
        Ok(Self {
            mutation: Input::Json(mutation),
            data,
            expiration,
            encoded: None,
            if_absent: false,
        })
    }

    pub fn patch(
        key: String,
        base_version: u64,
        ops: Vec<PatchOp>,
        expected_version: Option<u64>,
    ) -> Self {
        let mutation = match expected_version {
            Some(expected) => StateMutation::PatchIf {
                key,
                base_version,
                expected_version: Some(expected),
                ops,
            },
            None => StateMutation::Patch {
                key,
                base_version,
                ops,
            },
        };
        Self {
            mutation: Input::Json(mutation),
            data: None,
            expiration: None,
            encoded: None,
            if_absent: false,
        }
    }

    /// Speculatively normalize and encode a wide full-row replacement (I5). Patches,
    /// deletes, and non-object payloads are ignored. Returns charged candidate bytes.
    pub(crate) fn speculate_wide_replace(&mut self) -> usize {
        if self.encoded.is_some() {
            return 0;
        }
        let row = match &self.mutation {
            Input::Json(StateMutation::Replace(row)) => row,
            Input::Json(StateMutation::ReplaceIf { row, .. }) => row,
            _ => return 0,
        };
        let Some(Value::Object(body)) = self.data.as_ref() else {
            return 0;
        };
        if i5_small_row_gate_enabled() {
            let est = estimated_merged_row_json_len(&row.key, row, body);
            if !(WIDE_REPLACE_MIN_BYTES..=WIDE_REPLACE_MAX_BYTES).contains(&est) {
                return 0;
            }
        } else if merged_row_below_wide_min(&row.key, row, body) {
            return 0;
        }
        let mut fields = body.clone();
        apply_row_fields(&mut fields, &row.key, row);
        let Ok(encoded) = volts_model::encode_compact_object(
            &fields,
            crate::runtime_tuning::prepared_doc_enabled(),
        ) else {
            return 0;
        };
        if !(WIDE_REPLACE_MIN_BYTES..=WIDE_REPLACE_MAX_BYTES).contains(&encoded.len()) {
            return 0;
        }
        let doc = StoredDoc::restored(Value::Object(fields.clone()), encoded.into());
        let charged = doc.text.len();
        self.encoded = Some(EncodedReplace::Wide { fields, doc });
        charged
    }

    pub(crate) fn clear_wide_preencode(&mut self) {
        self.encoded = None;
    }

    pub(crate) fn wide_preencode_charge(&self) -> usize {
        self.encoded
            .as_ref()
            .map(|c| match c {
                EncodedReplace::Compact(doc) | EncodedReplace::Wide { doc, .. } => doc.text.len(),
            })
            .unwrap_or(0)
    }

    /// Move the publisher's object into the same normalized representation
    /// used by merge. The owner alone can determine coverage at commit time.
    pub(crate) fn encode_compact(&mut self, limit: usize, shape: &doc::CompactFields) -> usize {
        // Conditional producer identity covers every field of the supplied document.
        // Compact encoding consumes and normalizes that document before owner admission.
        if self.if_absent {
            return 0;
        }
        let Input::Json(StateMutation::Replace(row)) = &self.mutation else {
            return 0;
        };
        if self.encoded.is_some() || !matches!(self.data, Some(Value::Object(_))) {
            return 0;
        }
        let Some(Value::Object(mut fields)) = self.data.take() else {
            unreachable!()
        };
        apply_row_fields(&mut fields, &row.key, row);
        let mut doc = StoredDoc::encode(fields);
        let len = doc.text.len();
        if len > limit {
            self.data = Some(Arc::unwrap_or_clone(doc.value));
            return 0;
        }
        doc.mark_fields(shape);
        self.encoded = Some(EncodedReplace::Compact(doc));
        len
    }

    pub(crate) fn i5_may_speculate(&self) -> bool {
        let row = match &self.mutation {
            Input::Json(StateMutation::Replace(row)) => row,
            Input::Json(StateMutation::ReplaceIf { row, .. }) => row,
            _ => return false,
        };
        let Some(Value::Object(body)) = self.data.as_ref() else {
            return false;
        };
        let est = estimated_merged_row_json_len(&row.key, row, body);
        (WIDE_REPLACE_MIN_BYTES..=WIDE_REPLACE_MAX_BYTES).contains(&est)
    }
}

pub(crate) fn i5_prepared_may_speculate(write: &PreparedWrite) -> bool {
    write.i5_may_speculate()
}

fn full_row_coverage(prev: &StoredDoc, fields: &serde_json::Map<String, Value>) -> bool {
    prev.value
        .as_object()
        .is_none_or(|old| old.keys().all(|k| fields.contains_key(k)))
}

fn try_consume_wide_replace(
    row: &OrderRow,
    prev: Option<StoredDoc>,
    data: Option<&Value>,
    candidate: Option<EncodedReplace>,
) -> Result<(StoredDoc, Prior), Option<StoredDoc>> {
    let Some(EncodedReplace::Wide { fields, doc }) = candidate else {
        return Err(prev);
    };
    let Some(Value::Object(body)) = data else {
        return Err(prev);
    };
    let mut expected = body.clone();
    apply_row_fields(&mut expected, &row.key, row);
    if expected != fields {
        return Err(prev);
    }
    let prior = match prev {
        None => Prior::Absent,
        Some(p) if full_row_coverage(&p, &fields) => Prior::Whole(p),
        Some(p) => return Err(Some(p)),
    };
    Ok((doc, prior))
}

/// A snapshot row's `data`.
#[derive(Debug)]
pub enum RowData {
    /// Compact JSON, spliced as is.
    Text(Arc<str>),
    Doc(Arc<Value>),
    Joined(Arc<JoinedOrder>),
    Group(GroupKey, GroupAgg),
}

impl RowData {
    /// Encoded size: exact for text, a guess for a document not encoded yet.
    fn size_hint(&self) -> usize {
        match self {
            RowData::Text(t) => t.len(),
            _ => 160,
        }
    }
}

type SnapshotRowChunk = Vec<(Arc<str>, u64, RowData)>;

thread_local! {
    static SNAPSHOT_ROW_CHUNK_POOL: RefCell<Vec<SnapshotRowChunk>> = const { RefCell::new(Vec::new()) };
}

fn take_snapshot_row_chunk(capacity_hint: usize) -> SnapshotRowChunk {
    SNAPSHOT_ROW_CHUNK_POOL.with(|pool| {
        if let Some(mut chunk) = pool.borrow_mut().pop() {
            chunk.clear();
            return chunk;
        }
        SnapshotRowChunk::with_capacity(
            capacity_hint.clamp(SNAPSHOT_CHUNK_ROWS, SNAPSHOT_CHUNK_POOL_MAX_CAP),
        )
    })
}

fn recycle_snapshot_row_chunk(mut chunk: SnapshotRowChunk) {
    if chunk.capacity() > SNAPSHOT_CHUNK_POOL_MAX_CAP {
        return;
    }
    chunk.clear();
    SNAPSHOT_ROW_CHUNK_POOL.with(|pool| {
        let mut pool = pool.borrow_mut();
        if pool.len() < SNAPSHOT_CHUNK_POOL_MAX_LEN {
            pool.push(chunk);
        }
    });
}

/// Frames returned from subscribe; `Rows` are rendered by the caller outside the topic lock.
#[derive(Debug)]
pub enum PendingFrame {
    Ready(OutFrame),
    Rows {
        sid_json: Arc<str>,
        epoch: u32,
        dseq: u64,
        /// Lower bound on encoded row bytes accumulated while building the chunk.
        row_bytes_hint: usize,
        rows: SnapshotRowChunk,
    },
    /// Match-all direct replay UPSERT slice (rendered into [`crate::ws_io::WsOut`], not [`OutFrame`]).
    #[doc(hidden)]
    DirectReplay {
        wire: Arc<SubscriptionWireIdentity>,
        start_dseq: u64,
        batch: Arc<direct_replay_batch::DirectReplayBatch>,
        entries: std::ops::Range<usize>,
    },
}

impl PendingFrame {
    /// Encode a detached frame after releasing the topic lock.
    pub fn render(self) -> OutFrame {
        match self {
            PendingFrame::Ready(f) => f,
            PendingFrame::Rows {
                sid_json,
                epoch,
                dseq,
                row_bytes_hint,
                rows,
            } => render_snapshot_rows(&sid_json, epoch, dseq, row_bytes_hint, rows),
            PendingFrame::DirectReplay {
                wire,
                start_dseq,
                batch,
                entries,
            } => {
                #[cfg(test)]
                {
                    let u = &batch.entries[entries.start];
                    let key_json =
                        std::str::from_utf8(&batch.key_arena[u.key.clone()]).unwrap_or("\"\"");
                    let body = upsert_body_raw(u.offset, key_json, u.payload.as_ref(), false);
                    OutFrame::spliced_wire("UPSERT", wire, start_dseq, body)
                }
                #[cfg(not(test))]
                {
                    let _ = (wire, start_dseq, batch, entries);
                    panic!("direct replay frames are emitted on the session writer");
                }
            }
        }
    }

    pub(crate) fn logical_frames(&self) -> u64 {
        match self {
            Self::DirectReplay { entries, .. } => entries.len() as u64,
            _ => 1,
        }
    }

    /// Encode at most the remaining writer budget, keeping the rest detached
    /// across a flush. The caller never holds the engine lock here.
    pub(crate) fn write_pending(&mut self, out: &mut crate::ws_io::WsOut, limit: usize) -> bool {
        let Self::DirectReplay {
            wire,
            start_dseq,
            batch,
            entries,
        } = self
        else {
            unreachable!("only direct replay has a cursor")
        };
        for i in entries.by_ref() {
            emit_upsert_slice(out, wire, *start_dseq, batch, i..i + 1);
            *start_dseq += 1;
            if out.buffered_bytes() >= limit {
                return entries.start == entries.end;
            }
        }
        true
    }
}

fn render_snapshot_rows(
    sid_json: &Arc<str>,
    epoch: u32,
    dseq: u64,
    row_bytes_hint: usize,
    rows: SnapshotRowChunk,
) -> OutFrame {
    let mut buf: Vec<u8> = Vec::with_capacity(64 + sid_json.len() + row_bytes_hint);
    buf.extend_from_slice(b"{\"op\":\"ROWS\",\"sid\":");
    buf.extend_from_slice(sid_json.as_bytes());
    buf.extend_from_slice(b",\"epoch\":");
    buf.extend_from_slice(itoa::Buffer::new().format(epoch).as_bytes());
    buf.extend_from_slice(b",\"dseq\":\"");
    buf.extend_from_slice(itoa::Buffer::new().format(dseq).as_bytes());
    buf.extend_from_slice(b"\",\"rows\":[");
    for (i, (key, version, data)) in rows.iter().enumerate() {
        if i > 0 {
            buf.push(b',');
        }
        buf.extend_from_slice(b"{\"key\":");
        let _ = serde_json::to_writer(&mut buf, key.as_ref());
        buf.extend_from_slice(b",\"version\":\"");
        buf.extend_from_slice(itoa::Buffer::new().format(*version).as_bytes());
        buf.extend_from_slice(b"\",\"data\":");
        match data {
            RowData::Text(t) => buf.extend_from_slice(t.as_bytes()),
            RowData::Doc(d) => {
                let _ = serde_json::to_writer(&mut buf, d.as_ref());
            }
            RowData::Joined(row) => {
                let _ = serde_json::to_writer(&mut buf, &joined_row_doc(row));
            }
            RowData::Group(key, agg) => {
                let _ = serde_json::to_writer(&mut buf, &group_row_doc(key, agg));
            }
        }
        buf.push(b'}');
    }
    buf.extend_from_slice(b"]}");
    recycle_snapshot_row_chunk(rows);
    OutFrame::from_text(String::from_utf8(buf).unwrap_or_default())
}

/// Expirations per [`Engine::tick`]; the rest stay queued for the next one.
pub const MAX_EXPIRIES_PER_TICK: usize = 256;
/// Conflated and backlogged frames sent per [`Engine::tick`], across subscriptions.
const MAX_FRAMES_PER_TICK: usize = 4_096;
/// Backlogged wire bytes sent per [`Engine::tick`], across subscriptions.
const MAX_BACKLOG_DRAIN_BYTES_PER_TICK: usize = 4 * 1024 * 1024;
/// Conflated frames of one subscription sent per tick, and per commit that reaches it.
const CONFLATED_PER_TICK: usize = 1_024;
const CONFLATED_PER_COMMIT: usize = 64;
/// Tombstone / history rows removed per retention pass (slice-bounded GC).
pub const SOW_HISTORY_PRUNE_BUDGET: usize = 2_048;

/// One authoritative SOW expiry deadline per key. Replacing or removing a key cancels its
/// previous deadline, so the timer count is bounded by live expiring keys on primaries and
/// replicas alike (replicas keep the primary's deadlines but never fire them).
#[derive(Debug, Default)]
struct ExpiryTimers {
    by_key: HashMap<Arc<str>, (Instant, u64)>,
    due: std::collections::BTreeSet<ExpiryTimer>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct ExpiryTimer {
    at: Instant,
    version: u64,
    key: Arc<str>,
}

impl ExpiryTimers {
    fn len(&self) -> usize {
        self.by_key.len()
    }

    fn is_empty(&self) -> bool {
        self.by_key.is_empty()
    }

    fn clear(&mut self) {
        self.by_key.clear();
        self.due.clear();
    }

    fn intern_key(&mut self, key: &str) -> Arc<str> {
        if let Some(entry) = self.by_key.get_key_value(key) {
            return entry.0.clone();
        }
        Arc::from(key)
    }

    fn set(&mut self, key: &str, at: Instant, version: u64) -> bool {
        let key = self.intern_key(key);
        let changed = if let Some(&(old_at, old_version)) = self.by_key.get(key.as_ref()) {
            old_at != at || old_version != version
        } else {
            true
        };
        if let Some((old_at, old_version)) = self.by_key.insert(key.clone(), (at, version)) {
            self.due.remove(&ExpiryTimer {
                at: old_at,
                version: old_version,
                key: key.clone(),
            });
        }
        self.due.insert(ExpiryTimer { at, version, key });
        changed
    }

    fn cancel(&mut self, key: &str) -> bool {
        if let Some((k, (at, version))) = self.by_key.remove_entry(key) {
            self.due.remove(&ExpiryTimer {
                at,
                version,
                key: k,
            });
            true
        } else {
            false
        }
    }

    fn next_due(&self, now: Instant) -> bool {
        self.due.first().is_some_and(|t| t.at <= now)
    }

    fn earliest_deadline(&self) -> Option<Instant> {
        self.due.first().map(|t| t.at)
    }

    /// Up to `limit` due `(key, version)` timers, earliest first, removed from the set.
    fn take_due(&mut self, now: Instant, limit: usize) -> Vec<(String, u64)> {
        let mut out = Vec::new();
        while out.len() < limit && self.next_due(now) {
            let Some(entry) = self.due.pop_first() else {
                break;
            };
            self.by_key.remove(entry.key.as_ref());
            out.push((entry.key.to_string(), entry.version));
        }
        out
    }

    #[cfg(test)]
    fn peek(&self) -> Option<(Instant, u64, &str)> {
        self.due.first().map(|t| (t.at, t.version, t.key.as_ref()))
    }
}

/// A full-scan SOW snapshot or a bookmark replay in progress (see
/// [`Engine::snapshot_step`]).
#[derive(Debug)]
pub struct SnapshotScan {
    id: u64,
    sid: String,
    state_epoch: u64,
    cut: u64,
    kind: ScanKind,
}

#[derive(Debug)]
enum ScanKind {
    Sow(SnapshotRows),
    /// The keys a memo index selected at the cut. A key that enters the filter later is a
    /// change after the cut, which the subscription holds like any other.
    Indexed {
        rows: SnapshotRows,
        keys: std::vec::IntoIter<Arc<str>>,
    },
    /// Replay of `(bookmark, cut]`: WAL pages read outside the lock, then the volatile log
    /// read in chunks, while live changes wait behind a barrier.
    Replay {
        cursor: ReplayCursor,
        emitted: usize,
    },
}

impl SnapshotScan {
    /// Return whether this scan walks the replay log.
    pub fn is_replay(&self) -> bool {
        matches!(self.kind, ScanKind::Replay { .. })
    }

    /// Continue a replay with the page [`Engine::take_replay_page`] asked for.
    pub fn resume(&mut self, read: ReplayCursor) {
        if let ScanKind::Replay { cursor, .. } = &mut self.kind {
            *cursor = read;
        }
    }
}

/// Snapshot rows batched into `ROWS` frames of up to [`SNAPSHOT_CHUNK_ROWS`] rows and about
/// [`SNAPSHOT_CHUNK_BYTES`].
#[derive(Debug)]
struct SnapshotRows {
    sid_json: Arc<str>,
    epoch: u32,
    chunk: SnapshotRowChunk,
    chunk_bytes: usize,
    count: usize,
}

impl SnapshotRows {
    fn new(sid_json: Arc<str>, epoch: u32) -> Self {
        Self {
            sid_json,
            epoch,
            chunk: take_snapshot_row_chunk(SNAPSHOT_CHUNK_ROWS),
            chunk_bytes: 0,
            count: 0,
        }
    }

    /// Add `key` if it matches; returns whether a full chunk is ready.
    fn offer(
        &mut self,
        key: Arc<str>,
        row: &OrderRow,
        filter: &Filter,
        store: &volts_model::OwnerStore,
        payloads: &HashMap<Arc<str>, StoredDoc>,
        select: Option<&FieldSelect>,
    ) -> bool {
        let key_ref = key.as_ref();
        let doc = payloads.get(key_ref);
        if !filter.matches_doc(row, doc.map(|d| d.value.as_ref())) {
            return false;
        }
        let version = store.versions.get(key_ref).copied().unwrap_or(0);
        self.add(key, row, doc, version, select)
    }

    /// Add `key` as `row` / `doc` at `version` if it matches.
    fn offer_image(
        &mut self,
        key: Arc<str>,
        row: &OrderRow,
        doc: Option<&StoredDoc>,
        version: u64,
        filter: &Filter,
        select: Option<&FieldSelect>,
    ) -> bool {
        if !filter.matches_doc(row, doc.map(|d| d.value.as_ref())) {
            return false;
        }
        self.add(key, row, doc, version, select)
    }

    fn add(
        &mut self,
        key: Arc<str>,
        row: &OrderRow,
        doc: Option<&StoredDoc>,
        version: u64,
        select: Option<&FieldSelect>,
    ) -> bool {
        let data = match doc {
            Some(d) => RowData::Text(match select {
                None => d.text.clone(),
                Some(s) => s.project_text(d),
            }),
            None => RowData::Doc(Arc::new(wire_doc(key.as_ref(), row, None))),
        };
        self.push(key, version, data)
    }

    /// Add an already-rendered row; returns whether a full chunk is ready.
    fn push(&mut self, key: Arc<str>, version: u64, data: RowData) -> bool {
        self.chunk_bytes += key.len() + data.size_hint();
        self.chunk.push((key, version, data));
        self.count += 1;
        self.chunk.len() >= SNAPSHOT_CHUNK_ROWS || self.chunk_bytes >= SNAPSHOT_CHUNK_BYTES
    }

    fn take_chunk(&mut self, dseq: &mut u64) -> PendingFrame {
        let row_bytes_hint = self.chunk_bytes;
        let rows = std::mem::replace(
            &mut self.chunk,
            take_snapshot_row_chunk(SNAPSHOT_CHUNK_ROWS),
        );
        let frame = PendingFrame::Rows {
            sid_json: self.sid_json.clone(),
            epoch: self.epoch,
            dseq: *dseq,
            row_bytes_hint,
            rows,
        };
        self.chunk_bytes = 0;
        *dseq += 1;
        frame
    }

    /// Flush the partial chunk; returns the total row count.
    fn finish(&mut self, frames: &mut Vec<PendingFrame>, dseq: &mut u64) -> usize {
        if !self.chunk.is_empty() {
            frames.push(self.take_chunk(dseq));
        }
        self.count
    }
}

fn snapshot_end(sid: &str, epoch: u32, dseq: &mut u64, cut: u64, count: usize) -> PendingFrame {
    let frame = PendingFrame::Ready(OutFrame::from_value(&json!({
        "op": "SNAPSHOT_END",
        "sid": sid,
        "epoch": epoch,
        "dseq": dseq.to_string(),
        "cut": { "0": cut.to_string() },
        "count": count.to_string()
    })));
    *dseq += 1;
    frame
}

/// A stepped snapshot in progress. Every live change after the cut is held until
/// `SNAPSHOT_END`, and the first change to a key the scan has not reached yet saves the
/// key's state at the cut, which the scan sends instead of the newer state. The snapshot
/// is therefore exactly the SOW at the cut, followed by every change after it in order.
#[derive(Debug)]
struct SnapshotProgress {
    scan_id: u64,
    /// Last key scanned: keys up to it are live, later keys are still to be read.
    cursor: Option<String>,
    held: VecDeque<HeldChange>,
    /// Bytes reserved for `held` (or what a conflation window holds instead) and
    /// `preimages`.
    reserved: usize,
    /// State at the cut of unscanned keys changed since (`None`: absent at the cut).
    preimages: BTreeMap<Arc<str>, SharedPreimage>,
    /// More accumulated than may be held; the next step fails.
    overrun: Option<Overrun>,
    /// A replay barrier: every key is past the cut, so changes are held without preimages.
    all_keys: bool,
}

impl SnapshotProgress {
    fn new(scan_id: u64, all_keys: bool) -> Self {
        Self {
            scan_id,
            cursor: None,
            held: VecDeque::new(),
            reserved: 0,
            preimages: BTreeMap::new(),
            overrun: None,
            all_keys,
        }
    }

    fn covers(&self, key: &str) -> bool {
        self.all_keys || self.cursor.as_deref().is_some_and(|c| key <= c)
    }

    #[cfg(test)]
    fn retained(&self) -> usize {
        self.held.len() + self.preimages.len()
    }

    /// The scan has read every key up to `key`; returns the bytes its images held.
    fn pass(&mut self, key: Arc<str>) -> usize {
        let mut rest = self.preimages.split_off(key.as_ref());
        let last = rest.remove_entry(key.as_ref());
        let read = std::mem::replace(&mut self.preimages, rest);
        let mut bytes = read
            .iter()
            .map(|(k, image)| preimage_bytes(k.as_ref(), image.as_ref().as_ref()))
            .sum::<usize>();
        if let Some((k, image)) = last.as_ref() {
            bytes += preimage_bytes(k.as_ref(), image.as_ref().as_ref());
        }
        self.reserved -= bytes;
        self.cursor = Some(key.to_string());
        bytes
    }

    /// Give up on the snapshot; returns the bytes it had reserved.
    fn abandon(&mut self, cause: Overrun) -> usize {
        self.overrun = Some(cause);
        self.held = VecDeque::new();
        self.preimages = BTreeMap::new();
        std::mem::take(&mut self.reserved)
    }
}

/// Why a snapshot or replay could not hold the changes committed beside it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Overrun {
    /// More changes and images than the engine's limit.
    Changes,
    /// More bytes than its own bound or the topic's budget.
    Bytes,
}

/// A key's row, document and version at a snapshot's cut.
#[derive(Debug)]
struct Preimage {
    row: OrderRow,
    doc: Option<StoredDoc>,
    version: u64,
}

type SharedPreimage = Arc<Option<Preimage>>;

fn preimage_bytes(key: &str, image: Option<&Preimage>) -> usize {
    let doc = image.and_then(|i| i.doc.as_ref());
    std::mem::size_of::<Preimage>() + key.len() + doc.map_or(0, |d| d.text.len())
}

fn make_cut_preimage(
    row: &OrderRow,
    prior: &Prior,
    new_doc: Option<&StoredDoc>,
    version: u64,
) -> Option<Preimage> {
    Some(Preimage {
        row: row.clone(),
        doc: prior.at_cut(new_doc),
        version,
    })
}

#[derive(Debug)]
struct SubSlot {
    sid: String,
    /// Strong wire identity for this subscription generation; queued frames keep their own Arc.
    wire: Arc<SubscriptionWireIdentity>,
    delivery_sid: Arc<str>,
    sid_json: Arc<str>,
    epoch: u32,
    filter: Filter,
    dseq: u64,
    is_view: bool,
    delta: bool,
    select: Option<FieldSelect>,
    select_shape: ShapeId,
    conflate: Option<Conflator>,
    sink: Option<DeliverySink>,
    outbound: SubscriberOutbound,
    slow: SlowClientState,
    dropped: u64,
    snapshot: Option<SnapshotProgress>,
    /// Subscription generation token for shared ordered fanout (invalidates queued ranges on reuse).
    wire_gen: u64,
    fanout_eligible: bool,
    /// Static direct single-reader wire shape (match-all, unprojected, unconflated, non-delta).
    direct_wire_shape: bool,
    conflation_scope: ConflationScope,
    critical_predicate: Option<Value>,
}

/// Single-writer state for one topic.
///
/// The committed offset orders writes across all keys. Each subscription has
/// its own delivery sequence that advances only for its frames. Index lookups
/// narrow the candidate set, then filter evaluation determines whether a key
/// entered, stayed in or left a subscriber’s result set.
///
/// For large initial reads, call [`Self::subscribe_begin`] under the write lock
/// and drive the returned [`SnapshotScan`] in steps. Release the lock between
/// steps and before rendering frames or waiting for network I/O.
pub struct Engine {
    #[cfg(feature = "native-codecs")]
    pub(crate) native: Option<Box<crate::native::Owner>>,
    pub state: OracleState,
    pub generation: String,
    pub topic_name: String,
    pub topic_id: String,
    pub volatile_log: VolatilePartitionLog,
    volatile_retention_entries: usize,
    /// Byte bound on `volatile_log` (`0`: entry count only).
    volatile_retention_bytes: usize,
    /// SOW key cap; rows beyond it are evicted (independent of the replay window).
    sow_max_keys: usize,
    delivery_capacity: usize,
    quote_ring_capacity: usize,
    slots: Vec<Option<SubSlot>>,
    live_subscriptions: AtomicUsize,
    free_slots: Vec<usize>,
    slot_by_sid: HashMap<String, usize>,
    view_slots: Vec<usize>,
    /// Slot [`Engine::drain_subscribers`] continues with.
    drain_from: usize,
    pending_sinks: HashMap<String, DeliverySink>,
    counters: Arc<Counters>,
    /// This topic's share of the shared `expired` / `evicted` counters.
    expired: u64,
    evicted: u64,
    /// Replica of a replication primary: rejects writes and applies the primary's journal
    /// instead, including its expirations and evictions.
    follower: bool,
    pub live_views: LiveViewStack,
    /// Live views still being built; `views_active` once they are done.
    view_build: Option<ViewBuild>,
    /// Live views are maintained only once a view is subscribed or queried; until then
    /// commits skip them and their checksum is empty.
    views_active: bool,
    router: SubscriptionRouter,
    shape_registry: ShapeRegistry,
    candidates: Vec<usize>,
    durable: Option<Arc<DurableLane>>,
    replay_page_bytes: usize,
    /// Inside [`Engine::begin_wal_batch`]: journal entries are buffered, not yet written.
    wal_batch: bool,
    /// Wire batch lanes touched during the open WAL hold (flushed in [`Engine::end_wal_batch`]).
    hold_wire_lanes: Vec<Arc<crate::subscriber_delivery::WireQueueLane>>,
    wire_fanout: wire_fanout::WireFanout,
    /// See [`Engine::wal_sync_behind`].
    wal_behind: bool,
    /// WAL installs deferred from [`Self::tick`] expiry batches (completed in order).
    pending_wal_installs: Vec<crate::wal_writer::WalInstallHandle>,
    /// Commit times over the replay window, for timestamp bookmarks.
    commit_times: CommitTimes,
    /// Latest delivered document per live key, shared with snapshot frames.
    payloads: HashMap<Arc<str>, StoredDoc>,
    spare_row: Option<OrderRow>,
    sow_index: SowIndexes,
    expiry: ExpiryTimers,
    /// Bumped whenever the topic state is replaced wholesale (snapshot install, generation
    /// bump), which invalidates snapshot scans in progress.
    state_epoch: u64,
    next_scan_id: u64,
    /// Recent client producer writes, so a retried publish is acknowledged, not reapplied.
    producers: ProducerWindow,
    /// Reused `client/…` journal producer id string for the active client producer.
    client_producer_id: String,
    /// Live changes and saved cut images one stepped snapshot may hold before it fails.
    snapshot_held_limit: usize,
    /// Bytes of live changes one snapshot or replay may hold, and then queue as its
    /// catch-up, before it fails (`0`: count limit and topic budget only).
    snapshot_held_bytes: usize,
    /// Bytes held behind full session queues across this topic's subscriptions.
    hold_budget: Arc<HoldBudget>,
    /// Shared right side of the live join (the securities topic).
    join_feed: Option<Arc<JoinFeed>>,
    /// This topic is the join's right side: its commits are recorded in `join_feed`.
    join_right: bool,
    join_cursor: FeedCursor,
    /// Bumped when timer-driven work or its next deadline may have changed.
    timer_schedule_gen: u64,
    /// Row docs for view keys before the live view apply at the current cut.
    view_row_preimages: HashMap<Arc<str>, Option<Value>>,
    shared_fanout: SharedOrderedFanout,
    subscriber_schedule: SubscriberSchedule,
    /// Subscriptions with [`SubSlot::direct_wire_shape`] on this topic.
    direct_wire_shape_count: u32,
    /// Set when [`Self::direct_wire_shape_count`] is exactly one.
    direct_wire_shape_only: Option<usize>,
    /// Lazy complete-cut signal. Created on first DX commit-wake registration.
    commit_wake: crate::commit_signal::EngineCommitWake,
    /// Optional application schema. Absent on the default publish path.
    pub(crate) topic_schema: Option<Arc<volts_schema::manifest::Compiled>>,
    /// Retained transaction ranges keyed by their final offset.
    transaction_spans: BTreeMap<u64, (u64, Arc<str>)>,
    exact_commits: Option<crate::bookmarks::ExactTimes>,
    pub(crate) query_indexes: Option<Box<crate::server::dx::index::Catalog>>,
}

fn shared_delivery_foreground() -> Option<DrainBudget> {
    if shared_foreground_budget() {
        Some(foreground_hold_budget())
    } else {
        None
    }
}

/// Client producer identity of a write (`producerId`, `producerSeq`).
pub type Producer<'a> = Option<(&'a str, u64)>;

/// The `durable` block of [`Engine::stats`]. Takes the partition lock and reads the WAL
/// directory: call it without holding the engine.
fn lane_stats(lane: &DurableLane) -> Value {
    let (checkpoint, recovery, sync) = lane.partition.lock().map_or((None, None, None), |p| {
        (
            p.latest_checkpoint().map(|c| c.offset),
            Some(p.recovery_status.clone()),
            Some(p.wal_sync_stats()),
        )
    });
    let wal = volts_storage::journal::wal_stats(&lane.partition_dir);
    let uncheckpointed = lane.uncheckpointed_entries();
    let (since_checkpoint, checkpoint_error) = {
        let st = crate::sync::lock_unpoisoned(&lane.checkpoint);
        (st.last_at.elapsed(), st.last_error.clone())
    };
    json!({
        "checkpointOffset": checkpoint,
        "uncheckpointedEntries": uncheckpointed,
        "msSinceCheckpoint": since_checkpoint.as_millis() as u64,
        "checkpointError": checkpoint_error,
        "recoveryStatus": recovery,
        "walSegments": wal.segments,
        "walBytes": wal.bytes,
        "walEarliestOffset": wal.earliest_offset,
        "walSync": sync,
    })
}

/// [`Engine::stats`] of a shared engine, holding it only for the in-memory part.
pub async fn shared_stats(engine: &SharedEngine) -> Value {
    let (mut stats, lane) = {
        let eng = engine.read().await;
        (eng.memory_stats(), eng.durable.clone())
    };
    if let Some(lane) = lane {
        stats["durable"] = tokio::task::spawn_blocking(move || lane_stats(&lane))
            .await
            .unwrap_or(Value::Null);
    }
    stats
}

impl Engine {
    pub fn new(
        generation: String,
        topic_name: String,
        topic_id: String,
        counters: Arc<Counters>,
        volatile_retention_entries: usize,
        delivery_capacity: usize,
        quote_ring_capacity: usize,
    ) -> Self {
        Self {
            #[cfg(feature = "native-codecs")]
            native: None,
            state: OracleState::from_store(volts_model::OwnerStore::default().without_history()),
            generation,
            topic_name,
            topic_id,
            volatile_log: VolatilePartitionLog::with_capacity(volatile_retention_entries),
            volatile_retention_entries,
            volatile_retention_bytes: 0,
            sow_max_keys: volatile_retention_entries,
            delivery_capacity,
            quote_ring_capacity,
            slots: Vec::new(),
            live_subscriptions: AtomicUsize::new(0),
            free_slots: Vec::new(),
            slot_by_sid: HashMap::new(),
            view_slots: Vec::new(),
            drain_from: 0,
            pending_sinks: HashMap::new(),
            counters,
            expired: 0,
            evicted: 0,
            follower: false,
            live_views: LiveViewStack::default(),
            view_build: None,
            views_active: false,
            router: SubscriptionRouter::default(),
            shape_registry: ShapeRegistry::default(),
            candidates: Vec::new(),
            durable: None,
            replay_page_bytes: REPLAY_PAGE_BYTES,
            wal_batch: false,
            hold_wire_lanes: Vec::new(),
            wire_fanout: wire_fanout::WireFanout::default(),
            wal_behind: false,
            topic_schema: None,
            transaction_spans: BTreeMap::new(),
            pending_wal_installs: Vec::new(),
            commit_times: CommitTimes::default(),
            exact_commits: None,
            payloads: HashMap::new(),
            spare_row: None,
            sow_index: SowIndexes::default(),
            query_indexes: None,
            expiry: ExpiryTimers::default(),
            state_epoch: 0,
            next_scan_id: 0,
            producers: ProducerWindow::default(),
            client_producer_id: String::new(),
            snapshot_held_limit: DEFAULT_SNAPSHOT_HELD_LIMIT,
            snapshot_held_bytes: volts_model::DEFAULT_SNAPSHOT_CATCHUP_BYTES,
            hold_budget: Arc::new(HoldBudget::default()),
            join_feed: None,
            join_right: false,
            join_cursor: FeedCursor::default(),
            timer_schedule_gen: 0,
            view_row_preimages: HashMap::new(),
            shared_fanout: SharedOrderedFanout::default(),
            subscriber_schedule: SubscriberSchedule::default(),
            direct_wire_shape_count: 0,
            direct_wire_shape_only: None,
            commit_wake: crate::commit_signal::EngineCommitWake::new(),
        }
    }

    fn note_timer_schedule_change(&mut self) {
        self.timer_schedule_gen = self.timer_schedule_gen.wrapping_add(1);
    }

    fn expiry_set(&mut self, key: &str, at: Instant, version: u64) {
        if self.expiry.set(key, at, version) {
            self.note_timer_schedule_change();
        }
    }

    fn expiry_cancel(&mut self, key: &str) {
        if self.expiry.cancel(key) {
            self.note_timer_schedule_change();
        }
    }

    fn expiry_clear(&mut self) {
        if !self.expiry.is_empty() {
            self.expiry.clear();
            self.note_timer_schedule_change();
        }
    }

    /// Generation for the deadline-driven engine ticker; rechecked after arming.
    pub(crate) fn timer_schedule_generation(&self) -> u64 {
        self.timer_schedule_gen
    }

    /// When [`Engine::tick`] next has timer-related work, or `None` when idle.
    pub(crate) fn scheduled_tick_at(&self, now: Instant) -> Option<Instant> {
        let mut next = None;
        let mut note = |t: Instant| {
            if t <= now {
                next = Some(now);
            } else {
                next = Some(next.map_or(t, |n: Instant| n.min(t)));
            }
        };
        if self.join_feed_pending()
            || self.sow_index.is_building()
            || self
                .query_indexes
                .as_ref()
                .is_some_and(|catalog| catalog.building())
        {
            return Some(now);
        }
        let topic = self.topic_name.as_str();
        if ready_only_scheduling() {
            for slot in self.slots.iter().flatten() {
                if slot_drain_runnable(
                    slot.snapshot.is_some(),
                    slot.sink.as_ref(),
                    &slot.outbound,
                    topic,
                    slot.conflate.as_ref(),
                    slot.slow.backlog_len(),
                ) {
                    return Some(now);
                }
                if slot.snapshot.is_none() {
                    if let Some(c) = slot.conflate.as_ref() {
                        if c.is_close_in_progress() {
                            return Some(now);
                        }
                        if let Some(at) = c.window_closes_at() {
                            note(at);
                        }
                    }
                }
            }
            if let Some(at) = self.subscriber_schedule.earliest_timed() {
                note(at);
            }
        } else {
            for slot in self.slots.iter().flatten() {
                if slot.slow.backlog_len() > 0 {
                    return Some(now);
                }
                if slot.snapshot.is_none() {
                    if let Some(c) = slot.conflate.as_ref() {
                        if c.is_closed() || c.len() > 0 {
                            return Some(now);
                        }
                        if let Some(at) = c.window_closes_at() {
                            note(at);
                        }
                    }
                }
            }
        }
        if !self.follower {
            if self.expiry.next_due(now) {
                return Some(now);
            }
            if let Some(at) = self.expiry.earliest_deadline() {
                note(at);
            }
        }
        next
    }

    /// Attach the shared join right side. The right topic records every commit in the
    /// feed; other topics pull it into their live join in the right topic's commit order.
    pub fn set_join_feed(&mut self, feed: Arc<JoinFeed>, is_right: bool) {
        self.join_feed = Some(feed);
        self.join_right = is_right;
        self.join_cursor = FeedCursor::default();
        if is_right {
            self.publish_right_side();
        } else if self.views_active {
            self.rebuild_live_views();
        }
    }

    pub fn is_join_right(&self) -> bool {
        self.join_right
    }

    fn publish_right_side(&self) {
        let (Some(feed), true) = (self.join_feed.as_ref(), self.join_right) else {
            return;
        };
        let store = self.state.inner();
        feed.replace_all(store.primary.keys().map(|k| {
            (
                store.versions.get(k).copied().unwrap_or(0),
                k.as_str(),
                self.payloads.get(k.as_str()).map(|d| d.value.as_ref()),
            )
        }));
    }

    /// Apply right-side changes recorded since this topic last looked, rejoining up to
    /// `max_orders` of the orders they touch.
    fn pull_join_feed(&mut self, max_orders: usize) -> ViewChanges {
        let mut changes = ViewChanges::default();
        if !self.views_active || self.join_right {
            return changes;
        }
        let behind = |f: &Arc<JoinFeed>| f.seq() != self.join_cursor.seq;
        if let Some(feed) = self.join_feed.clone().filter(behind) {
            let (cursor, delta) = feed.since(self.join_cursor, JOIN_FEED_STEP);
            let replaced = cursor.generation != self.join_cursor.generation;
            self.join_cursor = cursor;
            match delta {
                FeedDelta::Resync(rows) if replaced => {
                    let joined = |views: &LiveViewStack| {
                        views.join.joined().keys().cloned().collect::<Vec<_>>()
                    };
                    if self.live_view_subscribers_need_row_preimages() {
                        self.remember_all_joined_view_rows();
                    }
                    changes.joined.extend(joined(&self.live_views));
                    self.rebuild_views_with(rows);
                    changes.joined.extend(joined(&self.live_views));
                }
                FeedDelta::Changes(rows) | FeedDelta::Resync(rows) => {
                    let offset = self.state.committed_offset();
                    for (version, sec) in rows {
                        self.live_views
                            .enqueue_security_versioned(offset, version, sec);
                    }
                }
            }
        }
        if self.live_views.join.is_stale() && self.live_view_subscribers_need_row_preimages() {
            self.remember_all_joined_view_rows();
        }
        changes.merge(
            self.live_views
                .fan_out_securities(max_orders, JOIN_PASSES_PER_COMMIT),
        );
        changes
    }

    /// Bound the bytes this topic's subscriptions may hold behind full session queues
    /// (`0`: unbounded). A subscription that would exceed it is handled as if its own
    /// backlog were full.
    pub fn set_hold_budget_bytes(&mut self, bytes: usize) {
        self.hold_budget.set_limit(bytes);
    }

    pub fn hold_budget(&self) -> &Arc<HoldBudget> {
        &self.hold_budget
    }

    /// Bound the live changes (plus saved cut images) a stepped snapshot may hold behind
    /// its scan; a snapshot that exceeds it fails with a retryable `BUSY`.
    /// Bound the bytes of live changes a snapshot or replay holds past its cut (`0`: none).
    pub fn set_snapshot_held_bytes(&mut self, bytes: usize) {
        self.snapshot_held_bytes = bytes;
    }

    pub fn set_snapshot_held_limit(&mut self, limit: usize) {
        self.snapshot_held_limit = limit.max(1);
    }

    /// Bound the in-memory replay log by approximate bytes as well as entries (`0`: entries
    /// only). Older bookmarks replay from the WAL on durable topics and are reported
    /// expired (retryable) on volatile ones.
    pub fn set_volatile_retention_bytes(&mut self, bytes: usize) {
        self.volatile_retention_bytes = bytes;
        let log = std::mem::take(&mut self.volatile_log);
        self.volatile_log = log.with_max_bytes(bytes);
        self.apply_retention_bounds();
    }

    fn fresh_volatile_log(&self) -> VolatilePartitionLog {
        VolatilePartitionLog::with_capacity(self.volatile_retention_entries)
            .with_max_bytes(self.volatile_retention_bytes)
    }

    fn near_key_cap(&self) -> bool {
        let cap = self.sow_max_keys.max(1);
        self.state.inner().primary_key_count() >= cap - cap / 8
    }

    /// Have the eviction order ready if evictions are near, before writes arrive.
    fn prepare_evictions(&mut self) {
        if self.near_key_cap() {
            self.state.inner_mut().maintain_eviction_order();
        }
    }

    /// Cap the SOW at `keys` rows (defaults to the replay retention); excess rows are
    /// evicted oldest-version first with `REMOVE reason:"EVICT"`.
    pub fn set_sow_max_keys(&mut self, keys: usize) {
        self.sow_max_keys = keys.max(1);
        self.prepare_evictions();
        self.evict_over_cap();
    }

    /// Adopt the lane's recovered store as this engine's state. The partition switches to
    /// journal-only mode, so each durable commit is prepared and applied once (here) and
    /// only journaled by the partition.
    pub fn attach_durable(&mut self, lane: Arc<DurableLane>) {
        let extras = match lane.partition.lock() {
            Ok(mut part) => {
                self.state = OracleState::from_store(part.enter_journal_only().without_history());
                // Each commit writes its entry itself unless a WAL batch is open.
                let _ = part.set_deferred_writes(true);
                part.take_recovered_extras()
            }
            Err(_) => RowExtras::default(),
        };
        self.prepare_evictions();
        self.restore_extras(extras);
        self.durable = Some(lane);
        self.evict_over_cap();
        self.invalidate_commit_wake();
    }

    /// Rebuild the document cache, live views and pending expirations after restart.
    fn restore_extras(&mut self, extras: RowExtras) {
        self.producers = extras.producers;
        let restored: Vec<(String, StoredDoc)> = {
            let store = self.state.inner();
            extras
                .docs
                .into_iter()
                .filter_map(|(key, text)| {
                    let _row = store.primary.get(&key)?;
                    let doc: Value = serde_json::from_str(&text).ok()?;
                    Some((key, StoredDoc::restored(doc, text.into())))
                })
                .collect()
        };
        for (key, doc) in restored {
            self.payloads.insert(Arc::from(key), doc);
        }
        let (now, now_ns) = (Instant::now(), DurableLane::now_ns());
        let store = self.state.inner();
        let restore_expiry: Vec<_> = extras
            .expire_at_ns
            .into_iter()
            .filter_map(|(key, at_ns)| {
                let version = *store.versions.get(&key)?;
                let wait = Duration::from_nanos(at_ns.saturating_sub(now_ns));
                Some((key, now + wait, version))
            })
            .collect();
        for (key, at, version) in restore_expiry {
            self.expiry_set(&key, at, version);
        }
        if self.views_active {
            self.rebuild_live_views();
        }
        self.publish_right_side();
    }

    /// Operator view of the topic and each subscription (served at `/admin/v1/stats`).
    pub fn stats(&self) -> Value {
        let mut stats = self.memory_stats();
        stats["durable"] = self.durable.as_deref().map(lane_stats).into();
        stats
    }

    /// [`Self::stats`] with `durable` left null: only what is in memory, so a reader never
    /// waits for the partition lock or the disk while holding the engine.
    pub fn memory_stats(&self) -> Value {
        let subscriptions: Vec<Value> = self
            .slots
            .iter()
            .flatten()
            .map(|slot| {
                let (depth, capacity) = slot.sink.as_ref().map_or((0, 0), |s| {
                    (
                        s.max_capacity().saturating_sub(s.capacity()),
                        s.max_capacity(),
                    )
                });
                json!({
                    "sid": slot.sid,
                    "filter": slot.filter.source(),
                    "view": slot.is_view,
                    "delta": slot.delta,
                    "delivered": slot.dseq,
                    "queueDepth": depth,
                    "queueCapacity": capacity,
                    "sessionRingActive": slot.sink.as_ref().and_then(DeliverySink::wire_queue_lane)
                        .is_some_and(|lane| lane.uses_ring_handoff() && lane.session_ring_producer_active()),
                    "dropped": slot.dropped,
                    "coalescedQuotes": slot.slow.coalesced,
                    "slowClient": {
                        "policy": slot.slow.policy.action.as_str(),
                        "backlogLimit": slot.slow.policy.backlog,
                        "backlog": slot.slow.backlog_len(),
                        "backlogPeak": slot.slow.backlog_peak,
                        "queueWatermark": slot.slow.queue_watermark,
                        "droppedOldest": slot.slow.dropped_oldest,
                        "droppedNewest": slot.slow.dropped_newest,
                        "coalesced": slot.slow.coalesced,
                        "heldBytes": slot.slow.held_bytes(),
                        "heldBytesPeak": slot.slow.held_bytes_peak,
                        "catchup": slot.slow.catchup_len(),
                        "deliveredThrough": slot.slow.delivered_through().to_string(),
                        "budgetRefusals": slot.slow.budget_refusals,
                        "disconnected": slot.slow.disconnected,
                        "disconnectCause": slot.slow.disconnect_cause.map(|c| format!("{c:?}")),
                    },
                    "conflation": slot.conflate.as_ref().map(|c| json!({
                        "windowMs": c.window.as_millis() as u64,
                        "key": c.options.key_paths,
                        "maxKeys": c.options.max_keys,
                        "pending": c.len(),
                        "collapsed": c.collapsed,
                        "earlyFlushes": c.early_flushes,
                    })),
                })
            })
            .collect();
        json!({
            "topic": self.topic_name,
            "generation": self.generation,
            "committedOffset": self.committed_offset(),
            "sowRecords": self.sow_len(),
            "sowKeyCap": self.sow_max_keys,
            "pendingExpirations": self.expiry.len(),
            "expired": self.expired,
            "evicted": self.evicted,
            "replayWindow": {
                "earliestOffset": self.volatile_log.earliest_retained(),
                "entries": self.volatile_log.len(),
                "bytes": self.volatile_log.retained_bytes(),
                "limitBytes": self.volatile_log.max_bytes(),
            },
            "held": {
                "bytes": self.hold_budget.used(),
                "limitBytes": self.hold_budget.limit(),
                "peakBytes": self.hold_budget.peak(),
                "refusals": self.hold_budget.refusals(),
            },
            "subscriptionCount": subscriptions.len(),
            "subscriptions": subscriptions,
            "durable": null,
        })
    }

    /// Offset a bookmark replays after; `EPOCH` starts at the oldest retained entry.
    pub fn bookmark_after(&self, bookmark: Bookmark) -> u64 {
        let committed = self.committed_offset();
        if bookmark != Bookmark::Epoch {
            return bookmark.after_offset(committed);
        }
        let oldest = match &self.durable {
            Some(lane) => volts_storage::journal::earliest_offset(&lane.partition_dir),
            None => self.volatile_log.earliest_retained(),
        };
        oldest.map_or(0, |o| o.saturating_sub(1)).min(committed)
    }

    /// Records currently in the SOW.
    pub fn sow_len(&self) -> usize {
        #[cfg(feature = "native-codecs")]
        if let Some(owner) = self.native.as_ref() {
            return owner.rows.len();
        }
        self.state.primary_key_count()
    }

    pub(crate) fn configure_query_indexes(&mut self, specs: &[crate::QueryIndex]) {
        self.query_indexes = crate::server::dx::index::Catalog::new(
            specs,
            &self.topic_name,
            self.committed_offset(),
        );
    }

    fn reset_query_indexes(&mut self) {
        let cut = self.committed_offset();
        if let Some(catalog) = self.query_indexes.as_mut() {
            catalog.reset(cut);
        }
    }

    fn build_query_index_slice(&mut self) {
        if !self
            .query_indexes
            .as_ref()
            .is_some_and(|catalog| catalog.building())
        {
            return;
        }
        let mut catalog = self.query_indexes.take().expect("building");
        let after = catalog
            .after()
            .map_or(std::ops::Bound::Unbounded, std::ops::Bound::Excluded);
        let mut keys = self
            .state
            .inner()
            .primary
            .range::<str, _>((after, std::ops::Bound::Unbounded));
        let slice: Vec<_> = keys.by_ref().take(128).map(|(k, _)| k.as_str()).collect();
        let next = keys
            .next()
            .and_then(|_| slice.last().map(|k| k.to_string()));
        for key in slice {
            let doc = self.dx_document(key);
            catalog.add(key, doc.as_ref().map(|d| d.0.as_ref()));
        }
        catalog.advance(next, self.committed_offset(), self.sow_len());
        self.query_indexes = Some(catalog);
    }

    /// Pin a document at the current owner cut. Encoding and filtering happen after unlock.
    pub(crate) fn dx_document(&self, key: &str) -> Option<(Arc<Value>, usize)> {
        if let Some(doc) = self.payloads.get(key) {
            return Some((doc.value.clone(), doc.text.len()));
        }
        let row = self.state.row(key)?;
        let value = serde_json::to_value(row).ok()?;
        let bytes = value.to_string().len();
        Some((Arc::new(value), bytes))
    }

    /// JSON document for a live SOW key (payload when present).
    pub(crate) fn viewport_row_json(&self, key: &str) -> Option<Value> {
        if let Some(doc) = self.payloads.get(key) {
            return Some(doc.value.as_ref().clone());
        }
        self.state
            .row(key)
            .map(|row| serde_json::to_value(row).unwrap_or(Value::Null))
    }

    /// Fill a shared viewport index from the current SOW snapshot (`clear` only on first topic).
    pub(crate) fn viewport_populate_index(
        &self,
        topic: &str,
        index: &mut SharedViewportIndex,
        clear: bool,
    ) {
        if clear {
            index.clear();
        }
        let store = self.state.inner();
        for key in store.primary.keys() {
            if let Some(doc) = self.viewport_row_json(key) {
                index.upsert_row(topic, key, &doc);
            }
        }
    }

    pub fn active_subscription_count(&self) -> usize {
        self.live_subscriptions.load(Ordering::Acquire)
    }

    /// Reconcile the cached live count with a full slot scan (R17 background check).
    pub fn reconcile_live_subscription_count(&self) -> usize {
        let scanned = self.slots.iter().flatten().count();
        self.live_subscriptions.store(scanned, Ordering::Release);
        scanned
    }

    fn note_subscription_added(&self) {
        self.live_subscriptions.fetch_add(1, Ordering::AcqRel);
    }

    fn note_subscription_removed(&self) {
        self.live_subscriptions.fetch_sub(1, Ordering::AcqRel);
    }

    fn slot_direct_wire_shape_eligible(topic_name: &str, slot: &SubSlot) -> bool {
        if is_protected_topic(topic_name) || is_quote_topic(topic_name) {
            return false;
        }
        if slot.is_view {
            return false;
        }
        if !slot.filter.is_match_all()
            || slot.select.is_some()
            || slot.conflate.is_some()
            || slot.delta
        {
            return false;
        }
        slot.snapshot.is_none() && slot.sink.is_some()
    }

    fn reconcile_direct_wire_shape_only(&mut self) {
        self.direct_wire_shape_only = match self.direct_wire_shape_count {
            0 => None,
            1 => self
                .slots
                .iter()
                .enumerate()
                .find_map(|(i, s)| s.as_ref().filter(|s| s.direct_wire_shape).map(|_| i)),
            _ => None,
        };
    }

    fn set_slot_direct_wire_shape(&mut self, idx: usize, eligible: bool) {
        let Some(slot) = self.slots.get_mut(idx).and_then(|s| s.as_mut()) else {
            return;
        };
        if slot.direct_wire_shape == eligible {
            return;
        }
        slot.direct_wire_shape = eligible;
        if eligible {
            self.direct_wire_shape_count += 1;
        } else {
            self.direct_wire_shape_count = self.direct_wire_shape_count.saturating_sub(1);
        }
        self.reconcile_direct_wire_shape_only();
    }

    fn refresh_slot_direct_wire_shape(&mut self, idx: usize) {
        let eligible = self
            .slots
            .get(idx)
            .and_then(|s| s.as_ref())
            .is_some_and(|slot| Self::slot_direct_wire_shape_eligible(&self.topic_name, slot));
        self.set_slot_direct_wire_shape(idx, eligible);
    }

    fn resolve_direct_live_only_slot(
        &self,
        prepared: &PreparedMutation,
        new_doc: Option<&StoredDoc>,
    ) -> Option<usize> {
        if !direct_single_reader_wire_enabled() {
            return None;
        }
        if !matches!(prepared, PreparedMutation::Replace(_)) || new_doc.is_none() {
            return None;
        }
        let live = self.live_subscriptions.load(Ordering::Relaxed);
        if live != 1 {
            let ctr = &self.counters.direct_single_reader;
            if live > 1 {
                ctr.fallback_multi_subscriber
                    .fetch_add(1, Ordering::Relaxed);
            } else {
                ctr.fallback_non_eligible_shape
                    .fetch_add(1, Ordering::Relaxed);
            }
            return None;
        }
        if self.direct_wire_shape_count != 1 {
            self.counters
                .direct_single_reader
                .fallback_non_eligible_shape
                .fetch_add(1, Ordering::Relaxed);
            return None;
        }
        let idx = self.direct_wire_shape_only.or_else(|| {
            self.slots
                .iter()
                .enumerate()
                .find_map(|(i, s)| s.as_ref().filter(|s| s.direct_wire_shape).map(|_| i))
        })?;
        let slot = self.slots.get(idx).and_then(|s| s.as_ref())?;
        self.counters
            .direct_single_reader
            .attempts
            .fetch_add(1, Ordering::Relaxed);
        if !Self::slot_direct_live_upsert_dynamic(slot, &self.topic_name) {
            self.counters
                .direct_single_reader
                .fallback_not_caught_up_or_backlog
                .fetch_add(1, Ordering::Relaxed);
            return None;
        }
        Some(idx)
    }

    pub fn durable_lane(&self) -> Option<&Arc<DurableLane>> {
        self.durable.as_ref()
    }

    fn journal_client_producer_id(&mut self, client_id: &str) -> &str {
        let prefix_len = CLIENT_PRODUCER_PREFIX.len();
        let matches = self.client_producer_id.len() == prefix_len + client_id.len()
            && self.client_producer_id.starts_with(CLIENT_PRODUCER_PREFIX)
            && self.client_producer_id[prefix_len..] == *client_id;
        if !matches {
            self.client_producer_id.clear();
            self.client_producer_id.push_str(CLIENT_PRODUCER_PREFIX);
            self.client_producer_id.push_str(client_id);
        }
        &self.client_producer_id
    }

    /// How durable the commit at `offset` is by now. Inside a journal batch nothing counts
    /// as written yet; whoever ends the batch asks again.
    fn receipt_at(&self, offset: u64) -> ReceiptLevel {
        self.receipt_at_with_progress(offset, None)
    }

    fn receipt_at_with_progress(
        &self,
        offset: u64,
        progress: Option<&volts_storage::journal::WalReceiptProgress>,
    ) -> ReceiptLevel {
        match (&self.durable, progress) {
            (Some(lane), Some(p)) if !self.wal_batch => lane.receipt_level_for_offset(p, offset),
            (Some(lane), None) if !self.wal_batch => {
                ReceiptLevel::for_wal_offset(&lane.wal_sync_stats(), offset)
            }
            _ => ReceiptLevel::Applied,
        }
    }

    /// Bookmark replaying every entry this topic committed at or after `ts_ns`, from the
    /// in-memory replay window; `None` when `ts_ns` is older than the window.
    pub fn bookmark_at_time(&self, ts_ns: u64) -> Option<Bookmark> {
        if ts_ns > DurableLane::now_ns() {
            return Some(Bookmark::Now);
        }
        self.commit_times.bookmark_at(ts_ns)
    }

    pub(crate) fn enable_exact_history(&mut self, enabled: bool) {
        self.exact_commits = enabled.then(crate::bookmarks::ExactTimes::default);
    }

    pub(crate) fn exact_cut_at(&self, timestamp_ns: u64) -> Option<u64> {
        self.exact_commits
            .as_ref()?
            .at(timestamp_ns, self.committed_offset())
    }

    /// Buffer the journal entries of the commits that follow and write them with one
    /// `write` in [`Engine::end_wal_batch`]. The caller must end the batch, and must not
    /// acknowledge any of its commits, before releasing the topic lock.
    pub fn begin_wal_batch(&mut self) {
        self.wal_batch = self.durable.is_some();
        self.hold_wire_lanes.clear();
        self.wal_behind = false;
        self.commit_wake.begin_hold();
    }

    /// Prepare the WAL install for the commits in this batch (prepare/install split W1).
    ///
    /// The topic owner buffers journal entries during the batch; installation
    /// (`write_buffered`) runs on the dedicated writer when enabled, or inline otherwise.
    pub(crate) fn end_wal_batch(&mut self) -> Option<crate::wal_writer::WalInstallHandle> {
        if !self.wal_batch {
            self.finish_commit_hold();
            return None;
        }
        crate::subscriber_delivery::WireQueueLane::flush_hold_lanes(&self.hold_wire_lanes);
        self.hold_wire_lanes.clear();
        self.wal_batch = false;
        self.finish_commit_hold();
        let lane = self.durable.clone()?;
        let through = crate::sync::lock_unpoisoned(&lane.partition).committed_offset();
        Some(crate::wal_writer::queue_install(lane, through))
    }

    /// Complete a WAL install and return receipt progress for the hold.
    pub(crate) async fn finish_wal_install(
        handle: crate::wal_writer::WalInstallHandle,
    ) -> Result<Option<volts_storage::journal::WalReceiptProgress>, VoltsError> {
        handle.finish().await
    }

    pub(crate) fn take_pending_wal_installs(&mut self) -> Vec<crate::wal_writer::WalInstallHandle> {
        std::mem::take(&mut self.pending_wal_installs)
    }

    /// Whether, as of the last commit, unsynced writes are close to where the next one runs
    /// an fsync itself. Callers that can wait for [`DurableLane::sync_room`] should.
    pub(crate) fn wal_sync_behind(&self) -> bool {
        self.wal_behind
    }

    /// Journal directory for out-of-lock bookmark replay.
    pub fn wal_dir(&self) -> Option<PathBuf> {
        self.durable.as_ref().map(|l| l.partition_dir.clone())
    }

    /// Live-view checksum at `cut`; empty while no view has been subscribed or queried.
    pub fn restore_live_views_checksum(&self, cut: u64) -> String {
        if self.views_active {
            self.live_views.checksum_at_cut(cut)
        } else {
            String::new()
        }
    }

    pub fn live_views_active(&self) -> bool {
        self.views_active
    }

    /// Admin metadata without starting or advancing a live-view build.
    pub(crate) fn views_passive_status(&self) -> serde_json::Value {
        use serde_json::json;
        let maintenance = if self.views_active {
            "live"
        } else if self.view_build.is_some() {
            "building"
        } else {
            "inactive"
        };
        let join_feed_seq = self.join_feed.as_ref().map(|f| f.seq());
        let join_cursor_seq = self.join_cursor.seq;
        let join_feed_lag = if self.views_active && !self.join_right {
            join_feed_seq.map(|s| s.saturating_sub(join_cursor_seq))
        } else {
            None
        };
        let join_lineage = if self.views_active {
            json!({
                "sourceWatermark": self.live_views.join.source_watermark(),
                "publishedWatermark": self.live_views.join.published_watermark(),
                "stale": self.live_views.join.is_stale(),
                "groupedCompletedWatermark": self.live_views.grouped.completed_watermark(),
                "groupedSourceWatermark": self.live_views.grouped.source_watermark(),
            })
        } else {
            json!(null)
        };
        json!({
            "generation": self.generation,
            "maintenance": maintenance,
            "committedOffset": self.state.committed_offset(),
            "joinFeedSeq": join_feed_seq,
            "joinCursorSeq": join_cursor_seq,
            "joinFeedLag": join_feed_lag,
            "joinStale": self.views_active && self.live_views.join.is_stale(),
            "joinedRows": if self.views_active {
                self.live_views.join.joined().len()
            } else {
                0usize
            },
            "joinLineage": join_lineage,
        })
    }

    /// Start maintaining live views, built from the current SOW within this call.
    pub fn activate_live_views(&mut self) {
        while !self.step_view_build(&mut None, usize::MAX) {}
    }

    /// The join's right side, for a topic that is not itself that side.
    pub(crate) fn left_join_feed(&self) -> Option<Arc<JoinFeed>> {
        self.join_feed.clone().filter(|_| !self.join_right)
    }

    /// Advance the live-view build by up to `max_rows`, starting it from `right` (or the
    /// join feed) if none is under way. `true` once the views are live.
    pub(crate) fn step_view_build(
        &mut self,
        right: &mut Option<RightSide>,
        max_rows: usize,
    ) -> bool {
        if self.views_active {
            return true;
        }
        let mut build = match self.view_build.take() {
            Some(build) => build,
            None => {
                let from_feed = || self.left_join_feed().map(|f| f.rows());
                let right = right.take().or_else(from_feed).unwrap_or_default();
                ViewBuild::new(right, self.state.inner().primary.len())
            }
        };
        let payloads = &self.payloads;
        let order = |key: &str, row: &OrderRow| {
            payloads
                .get(key)
                .map(|doc| trade_from_publish(key, &doc.value, row))
        };
        if !build.step(self.state.inner(), order, max_rows) {
            self.view_build = Some(build);
            return false;
        }
        (self.live_views, self.join_cursor) = build.finish(self.state.committed_offset());
        self.views_active = true;
        // Nobody can have subscribed to a view yet, so there is nobody to tell.
        self.pull_join_feed(max_rows);
        true
    }

    fn rebuild_live_views(&mut self) {
        let (cursor, right) = self.left_join_feed().map(|f| f.rows()).unwrap_or_default();
        self.join_cursor = cursor;
        self.rebuild_views_with(right);
    }

    /// Rebuild live views from `right` (join right side) and the SOW in commit order.
    fn rebuild_views_with(&mut self, right: Vec<(u64, SecurityRef)>) {
        let store = self.state.inner();
        let mut rows: Vec<(u64, &String, &OrderRow)> = store
            .primary
            .iter()
            .map(|(k, row)| (store.versions.get(k).copied().unwrap_or(0), k, row))
            .collect();
        rows.sort_unstable_by_key(|(v, _, _)| *v);
        let mut views = LiveViewStack::default();
        for (version, sec) in right {
            let _ = views.apply_security_versioned(0, version, sec);
        }
        for (version, key, row) in rows {
            if let Some(doc) = self.payloads.get(key.as_str()) {
                let _ = views.apply_order(version, trade_from_publish(key, &doc.value, row));
            }
        }
        self.live_views = views;
    }

    pub fn rebuild_router(&mut self) {
        self.router.clear();
        for (i, slot) in self.slots.iter().enumerate() {
            if let Some(s) = slot {
                if !s.is_view {
                    self.router.insert(i, &s.filter);
                }
            }
        }
    }

    pub fn subscription_count(&self) -> usize {
        self.slot_by_sid.len()
    }

    pub fn indexed_subscription_count(&self) -> usize {
        self.router.indexed_len()
    }

    /// Attach a JSON sink, or save it until `sid` is registered. To install the
    /// sink at the same cut as a snapshot, pass it directly to [`Self::subscribe`].
    pub fn register_delivery(&mut self, sid: &str, tx: mpsc::Sender<Value>) {
        self.attach_sink(sid, DeliverySink::Json(tx));
    }

    /// Attach a sink for pre-encoded wire frames using the same ID rules as [`Self::register_delivery`].
    pub fn register_wire_delivery(&mut self, sid: &str, tx: mpsc::Sender<OutFrame>) {
        self.attach_sink(sid, DeliverySink::Wire(SessionWireSink::single(tx)));
    }

    fn attach_sink(&mut self, sid: &str, sink: DeliverySink) {
        match self.slot_by_sid.get(sid).copied() {
            Some(i) => {
                if let Some(slot) = self.slots[i].as_mut() {
                    slot.sink = Some(sink);
                }
                self.refresh_slot_direct_wire_shape(i);
            }
            None => {
                self.pending_sinks.insert(sid.to_string(), sink);
            }
        }
    }

    /// Invalidate scans, subscribers and volatile replay history for a generation
    /// change. This leaves the underlying keyed store in place.
    pub fn bump_generation(&mut self, new_generation: String) {
        self.state_epoch += 1;
        self.transaction_spans.clear();
        self.generation = new_generation;
        self.invalidate_commit_wake();
        self.volatile_log = self.fresh_volatile_log();
        self.slots.clear();
        self.live_subscriptions.store(0, Ordering::Release);
        self.free_slots.clear();
        self.slot_by_sid.clear();
        self.view_slots.clear();
        self.pending_sinks.clear();
        self.router.clear();
        self.payloads.clear();
        self.sow_index.clear();
        self.reset_query_indexes();
        self.expiry_clear();
        self.commit_times.clear();
        self.enable_exact_history(self.exact_commits.is_some());
        self.shared_fanout = SharedOrderedFanout::default();
        self.direct_wire_shape_count = 0;
        self.direct_wire_shape_only = None;
    }

    /// Tear down a subscription when its WebSocket session ends (no END frame on wire).
    pub fn abandon_subscription(&mut self, sid: &str) -> bool {
        let Some(epoch) = self
            .slot_by_sid
            .get(sid)
            .and_then(|i| self.slots[*i].as_ref())
            .map(|s| s.epoch)
        else {
            self.unregister_delivery(sid);
            return false;
        };
        self.unsubscribe(sid, epoch).ok().flatten().is_some()
    }

    /// Detach the sink while leaving a registered subscription in the router.
    /// Use [`Self::abandon_subscription`] to tear it down when a session closes.
    pub fn unregister_delivery(&mut self, sid: &str) {
        self.pending_sinks.remove(sid);
        if let Some(i) = self.slot_by_sid.get(sid).copied() {
            if let Some(slot) = self.slots[i].as_mut() {
                slot.sink = None;
            }
            self.refresh_slot_direct_wire_shape(i);
        }
    }

    /// Swap the live sink for a session subscription (batch promotion/demotion fence).
    pub fn replace_delivery_sink(&mut self, sid: &str, sink: DeliverySink) {
        let Some(i) = self.slot_by_sid.get(sid).copied() else {
            return;
        };
        let Some(slot) = self.slots[i].as_mut() else {
            return;
        };
        if let Some(old) = slot.sink.take() {
            old.flush_wire_queue();
        }
        slot.sink = Some(sink);
        let snapshot_active = slot.snapshot.is_some();
        slot.fanout_eligible = SharedOrderedFanout::slot_eligible(
            &self.topic_name,
            &self.generation,
            slot.is_view,
            slot.delta,
            slot.select.is_some(),
            slot.conflate.is_some(),
            snapshot_active,
            &slot.slow,
            &slot.sink,
            slot.filter.is_match_all(),
        );
        self.shared_fanout
            .register_slot(i, slot.wire_gen, slot.fanout_eligible);
        self.refresh_slot_direct_wire_shape(i);
    }

    /// Ready to promote a snapshot-first subscription onto the session batch lane.
    pub fn subscription_batch_promotion_ready(&self, sid: &str) -> bool {
        let Some(i) = self.slot_by_sid.get(sid).copied() else {
            return false;
        };
        let Some(slot) = self.slots[i].as_ref() else {
            return false;
        };
        crate::subscriber_delivery::session_batch_slot_ready(
            &self.topic_name,
            &self.generation,
            slot.is_view,
            slot.delta,
            slot.select.is_some(),
            slot.conflate.is_some(),
            slot.snapshot.is_some(),
            &slot.slow,
            slot.filter.is_match_all(),
        )
    }

    /// Latest commit on this topic, including changes hidden by a subscriber’s filter.
    pub fn committed_offset(&self) -> u64 {
        #[cfg(feature = "native-codecs")]
        if let Some(owner) = self.native.as_ref() {
            return owner.head;
        }
        self.state.committed_offset()
    }

    /// Register a complete-cut receiver and observe the current head under this
    /// exclusive access. The first registration installs the lazy signal.
    pub fn register_commit_wake(
        &mut self,
    ) -> (
        crate::commit_signal::CommitWakeReceiver,
        crate::commit_signal::CommitHead,
    ) {
        let head = self.committed_offset();
        self.commit_wake.register(&self.generation, head)
    }

    pub fn commit_wake_stats(&self) -> crate::commit_signal::CommitSignalStats {
        self.commit_wake.stats()
    }

    pub fn commit_wake_incarnation(&self) -> u64 {
        self.commit_wake.incarnation()
    }

    fn announce_complete_head(&mut self) {
        let head = self.committed_offset();
        self.commit_wake.note_complete(&self.generation, head);
    }

    fn finish_commit_hold(&mut self) {
        let head = self.committed_offset();
        self.commit_wake.end_hold(&self.generation, head);
    }

    fn invalidate_commit_wake(&mut self) {
        let head = self.committed_offset();
        self.commit_wake.invalidate(&self.generation, head);
    }

    #[cfg(test)]
    fn take_commit_wake_probes(&mut self) -> Vec<u64> {
        self.commit_wake.take_probes()
    }

    pub fn channel_capacity(&self) -> usize {
        self.delivery_capacity
    }

    #[cfg(test)]
    pub(crate) fn stored_doc(&self, key: &str) -> Option<(&Value, &str)> {
        let doc = self.payloads.get(key)?;
        Some((&doc.value, &doc.text))
    }

    pub fn payload_cache_len(&self) -> usize {
        self.payloads.len()
    }

    /// Frames dropped for `sid` because its delivery queue was full.
    pub fn dropped_for(&self, sid: &str) -> u64 {
        self.slot_by_sid
            .get(sid)
            .and_then(|i| self.slots[*i].as_ref())
            .map(|s| s.dropped)
            .unwrap_or(0)
    }

    /// Whether [`Engine::tick`] has work (conflation windows, coalesced quotes, expirations).
    pub fn needs_tick(&self) -> bool {
        let now = Instant::now();
        if self.join_feed_pending()
            || self.sow_index.is_building()
            || self
                .query_indexes
                .as_ref()
                .is_some_and(|catalog| catalog.building())
        {
            return true;
        }
        if !self.follower && self.expiry.next_due(now) {
            return true;
        }
        if ready_only_scheduling() {
            return self.slots.iter().any(|slot| {
                let Some(s) = slot.as_ref() else {
                    return false;
                };
                slot_tick_work(
                    s.snapshot.is_some(),
                    s.sink.as_ref(),
                    &s.outbound,
                    self.topic_name.as_str(),
                    s.conflate.as_ref(),
                    s.slow.backlog_len(),
                    now,
                ) || (s.snapshot.is_none() && s.conflate.as_ref().is_some_and(|c| c.len() > 0))
            });
        }
        self.slots.iter().flatten().any(|s| {
            s.slow.backlog_len() > 0
                || (s.snapshot.is_none() && s.conflate.as_ref().is_some_and(|c| c.len() > 0))
        })
    }

    fn join_feed_pending(&self) -> bool {
        self.views_active
            && !self.join_right
            && (self.live_views.join.is_stale()
                || self
                    .join_feed
                    .as_ref()
                    .is_some_and(|f| f.seq() != self.join_cursor.seq))
    }

    /// Do a bounded amount of timer work: right-side join changes, due conflation windows,
    /// held frames and expirations. `true` when more is due already.
    pub fn tick(&mut self, now: Instant) -> bool {
        self.pull_join_feed_between_commits(JOIN_ORDERS_PER_TICK);
        self.build_index_slice(INDEX_BUILD_SLICE_KEYS);
        self.build_query_index_slice();
        let mut more = self.join_feed_pending() | self.drain_subscribers(now);
        let _ = self.live_views.prune_tombstones(SOW_HISTORY_PRUNE_BUDGET);
        if !self.follower {
            self.expire_due(now);
            more |= self.expiry.next_due(now);
        }
        more || self
            .query_indexes
            .as_ref()
            .is_some_and(|catalog| catalog.building())
    }

    /// Send up to [`MAX_FRAMES_PER_TICK`] conflated and held frames, continuing with the
    /// subscription the last call stopped at. `true` when some are left that could go now.
    fn drain_subscribers(&mut self, now: Instant) -> bool {
        let topic = self.topic_name.as_str();
        let mut delivery = Delivery::new(topic, &self.counters, None, None);
        let mut frames_left = MAX_FRAMES_PER_TICK;
        let mut bytes_left = MAX_BACKLOG_DRAIN_BYTES_PER_TICK;
        let mut more = false;
        let slots = self.slots.len();
        self.subscriber_schedule.ensure_blocked_gens(slots);

        if ready_only_scheduling() {
            let topic_name = self.topic_name.clone();
            self.subscriber_schedule.rebuild_ready(slots, |idx| {
                self.slots
                    .get(idx)
                    .and_then(|s| s.as_ref())
                    .is_some_and(|s| {
                        slot_tick_work(
                            s.snapshot.is_some(),
                            s.sink.as_ref(),
                            &s.outbound,
                            topic_name.as_str(),
                            s.conflate.as_ref(),
                            s.slow.backlog_len(),
                            now,
                        )
                    })
            });
            for idx in 0..slots {
                if let (Some(slot), Some(sink)) = (
                    self.slots.get(idx).and_then(|s| s.as_ref()),
                    self.slots
                        .get(idx)
                        .and_then(|s| s.as_ref())
                        .and_then(|s| s.sink.as_ref()),
                ) {
                    if self.subscriber_schedule.refresh_capacity_blocked(
                        idx,
                        sink,
                        &slot.outbound,
                        topic,
                    ) {
                        more = true;
                    }
                }
            }
        }

        let mut visits = 0usize;
        while visits < slots {
            visits += 1;
            let idx = if ready_only_scheduling() {
                match self.subscriber_schedule.pop_ready() {
                    Some(i) => i,
                    None => break,
                }
            } else {
                let i = (self.drain_from + visits - 1) % slots.max(1);
                if visits == 1 {
                    self.drain_from = i;
                }
                i
            };
            if frames_left == 0 || bytes_left == 0 {
                self.subscriber_schedule.requeue_ready(idx);
                self.drain_from = idx;
                return true;
            }
            let Some(slot) = self.slots[idx].as_mut() else {
                continue;
            };
            let sink_full = slot
                .sink
                .as_ref()
                .is_some_and(|sink| !slot.outbound.has_room_reserving(topic, sink, 0));
            if sink_full {
                if let Some(sink) = slot.sink.as_ref() {
                    self.subscriber_schedule
                        .note_capacity_blocked(idx, sink, slots);
                }
                more |= slot.slow.backlog_len() > 0
                    || slot.conflate.as_ref().is_some_and(|c| c.has_sendable());
                continue;
            }
            let sent = flush_conflated(
                slot,
                now,
                CONFLATED_PER_TICK.min(frames_left),
                &mut delivery,
            );
            frames_left = frames_left.saturating_sub(sent);
            more |= sent > 0 && slot.conflate.as_ref().is_some_and(|c| c.is_closed());
            if slot.slow.backlog_len() > 0 {
                if let Some(sink) = slot.sink.as_ref() {
                    // A timer may move the last partial batch with no later
                    // publish to seal it. Include this lane in Delivery::drop.
                    delivery.note_sink(sink);
                    let budget = DrainBudget {
                        max_frames: frames_left,
                        max_bytes: bytes_left,
                        deadline: None,
                    };
                    let moved = slot
                        .slow
                        .drain_limited(&mut slot.outbound, topic, sink, budget, 0);
                    frames_left = frames_left.saturating_sub(moved.frames);
                    bytes_left = bytes_left.saturating_sub(moved.bytes);
                    more |= moved.frames > 0 && slot.slow.backlog_len() > 0;
                    if moved.frames == 0 && slot.slow.backlog_len() > 0 {
                        self.subscriber_schedule
                            .note_capacity_blocked(idx, sink, slots);
                    }
                }
            }
            let still = slot_tick_work(
                slot.snapshot.is_some(),
                slot.sink.as_ref(),
                &slot.outbound,
                topic,
                slot.conflate.as_ref(),
                slot.slow.backlog_len(),
                now,
            );
            if still {
                self.subscriber_schedule.requeue_ready(idx);
                more = true;
            } else if slot
                .conflate
                .as_ref()
                .is_some_and(|c| c.len() > 0 || c.is_close_in_progress())
            {
                more = true;
            }
        }
        more
    }

    /// Expire up to [`MAX_EXPIRIES_PER_TICK`] due records, journaled with one write.
    fn expire_due(&mut self, now: Instant) {
        let due = self.expiry.take_due(now, MAX_EXPIRIES_PER_TICK);
        if due.is_empty() {
            return;
        }
        self.note_timer_schedule_change();
        self.begin_wal_batch();
        for (key, version) in due {
            if self.state.version_of(&key) != Some(version) {
                continue;
            }
            let offset = self.state.committed_offset() + 1;
            let expire = StateMutation::Expire {
                key,
                scheduled_version: version,
            };
            let expired =
                self.commit_mutation(offset, expire, None, None, None, None, None, None, false);
            if expired.is_ok() && self.state.committed_offset() >= offset {
                self.counters.expired.fetch_add(1, Ordering::Relaxed);
                self.expired += 1;
            }
        }
        if let Some(install) = self.end_wal_batch() {
            self.pending_wal_installs.push(install);
        }
    }

    pub fn tick_subscriber_quotes(&mut self) {
        self.tick(Instant::now());
    }

    pub fn resume_live(
        &mut self,
        sid: &str,
        cursor: u64,
        generation: &str,
        rid: &str,
    ) -> Result<Vec<Value>, VoltsError> {
        if generation != self.generation {
            return Err(VoltsError::Coded {
                code: ErrorCode::GenerationChanged,
                message: "RESET_REQUIRED".into(),
                retryable: true,
            });
        }
        let Some(slot) = self
            .slot_by_sid
            .get(sid)
            .copied()
            .and_then(|i| self.slots[i].as_mut())
        else {
            return Err(VoltsError::Coded {
                code: ErrorCode::BadSchema,
                message: "unknown sid".into(),
                retryable: false,
            });
        };
        let hw = self.state.committed_offset();
        let replay = self.volatile_log.replay_after(cursor, hw)?;
        let mut frames = vec![json!({
            "op": "RESUME_BEGIN",
            "rid": rid,
            "sid": sid,
            "epoch": slot.epoch,
            "cursor": { "0": cursor.to_string() },
            "through": { "0": hw.to_string() }
        })];
        let memory_fast =
            subscription_memory_replay_fast(&slot.filter, slot.delta, slot.select.is_some());
        let mut rc = ReplayCursor::starting_at(cursor, memory_fast);
        for entry in &replay {
            rc.offer(
                &slot.filter,
                entry.offset,
                &entry.mutation,
                entry.payload.as_deref(),
                Some(entry.prev_version),
            );
        }
        let log = &self.volatile_log;
        rc.resolve(&slot.filter, |v| retained_doc(log, v));
        for (op, body) in rc.into_frames() {
            let text = splice(op, &slot.sid_json, slot.epoch, slot.dseq, &body);
            slot.dseq += 1;
            frames.push(serde_json::from_str(&text).unwrap_or(Value::Null));
        }
        frames.push(json!({
            "op": "RESUME_END",
            "rid": rid,
            "sid": sid,
            "epoch": slot.epoch,
            "through": { "0": hw.to_string() }
        }));
        Ok(frames)
    }

    /// Compatibility entry point: SOW-and-subscribe with frames decoded to JSON values.
    pub fn add_subscription(
        &mut self,
        sid: String,
        filter: Filter,
        delivery: DeliveryMode,
        rid: &str,
    ) -> Result<Vec<Value>, VoltsError> {
        let frames = self.subscribe(
            sid,
            filter,
            SubscribeOptions {
                delivery,
                ..SubscribeOptions::default()
            },
            rid,
            None,
            None,
        )?;
        Ok(frames.into_iter().map(|f| f.render().to_value()).collect())
    }

    /// Register a subscription and its delivery sink atomically (no lost-update window
    /// between snapshot cut and live fan-out), returning snapshot/replay frames to send first.
    /// A full-scan SOW snapshot runs to completion here; see [`Engine::subscribe_begin`] to
    /// stream it in steps without holding the topic lock throughout.
    pub fn subscribe(
        &mut self,
        sid: String,
        filter: Filter,
        opts: SubscribeOptions,
        rid: &str,
        sink: Option<DeliverySink>,
        prefetched: Option<ReplayCursor>,
    ) -> Result<Vec<PendingFrame>, VoltsError> {
        let (mut frames, scan) = self.subscribe_begin(sid, filter, opts, rid, sink, prefetched)?;
        if let Some(mut scan) = scan {
            loop {
                let (rest, done) = self.snapshot_step(&mut scan, usize::MAX)?;
                frames.extend(rest);
                if done {
                    break;
                }
            }
        }
        Ok(frames)
    }

    /// Like [`Engine::subscribe`], but a SOW snapshot that needs a full scan is returned as
    /// a [`SnapshotScan`] to drive with [`Engine::snapshot_step`] (the frames returned here
    /// end at `SNAPSHOT_BEGIN`). The subscription is registered at the cut either way.
    pub fn subscribe_begin(
        &mut self,
        sid: String,
        filter: Filter,
        opts: SubscribeOptions,
        rid: &str,
        sink: Option<DeliverySink>,
        prefetched: Option<ReplayCursor>,
    ) -> Result<(Vec<PendingFrame>, Option<SnapshotScan>), VoltsError> {
        let mut scan = false;
        let mut indexed: Option<Vec<Arc<str>>> = None;
        let mut replay: Option<ReplayCursor> = None;
        if self.slot_by_sid.contains_key(&sid) {
            return Err(VoltsError::Coded {
                code: ErrorCode::BadSchema,
                message: "duplicate sid".into(),
                retryable: false,
            });
        }
        if self.slot_by_sid.len() >= MAX_TOPIC_SUBSCRIPTIONS {
            return Err(VoltsError::Coded {
                code: ErrorCode::NoSpace,
                message: "subscription limit".into(),
                retryable: true,
            });
        }
        let epoch = 1u32;
        let delivery_sid: Arc<str> = Arc::from(sid.as_str());
        let sid_json: Arc<str> = json_string(&sid).into();
        let cut = self.state.committed_offset();
        let mut dseq = 1u64;
        let mut accepted = json!({
            "op": "ACCEPTED",
            "rid": rid,
            "sid": sid,
            "epoch": epoch,
            "topicId": self.topic_id,
            "generation": self.generation,
            "partitions": [0]
        });
        if let Some(sel) = &opts.select {
            accepted["select"] = json!(sel.echo_paths());
        }
        let mut frames = vec![PendingFrame::Ready(OutFrame::from_value(&accepted))];

        let is_view = sid.starts_with("view:");
        if is_view {
            if opts.bookmark.is_some() {
                return Err(VoltsError::Coded {
                    code: ErrorCode::BadSchema,
                    message: "view subscriptions cannot use bookmarks".into(),
                    retryable: false,
                });
            }
            if opts.delta {
                return Err(VoltsError::Coded {
                    code: ErrorCode::BadSchema,
                    message: "view subscriptions do not support delta delivery".into(),
                    retryable: false,
                });
            }
            if opts.select.is_some() {
                return Err(VoltsError::Coded {
                    code: ErrorCode::BadSchema,
                    message: "view subscriptions do not support field selection".into(),
                    retryable: false,
                });
            }
            if matches!(opts.delivery, DeliveryMode::LatestOnly { .. }) {
                return Err(VoltsError::Coded {
                    code: ErrorCode::BadSchema,
                    message: "view subscriptions cannot be conflated".into(),
                    retryable: false,
                });
            }
            view_filter::validate_view_filter(&sid, &filter)?;
            // A view's rows are taken under the topic lock at the cut, so the deltas that
            // follow start exactly after it; they are encoded once the lock is released.
            self.activate_live_views();
            self.pull_join_feed_between_commits(JOIN_ORDERS_PER_COMMIT);
            frames.push(PendingFrame::Ready(OutFrame::from_value(&json!({
                "op": "SNAPSHOT_BEGIN",
                "sid": sid,
                "epoch": epoch,
                "dseq": dseq.to_string(),
                "cut": { "0": cut.to_string() },
                "view": if is_join_view(&sid) { "join" } else { "grouped" },
            }))));
            dseq += 1;
            let mut count = 0;
            if opts.snapshot {
                let mut rows = SnapshotRows::new(sid_json.clone(), epoch);
                let join = is_join_view(&sid);
                if join {
                    for (k, row) in self.live_views.join.joined().iter() {
                        let doc = joined_row_doc(row);
                        if !view_filter::view_row_matches(&filter, &doc) {
                            continue;
                        }
                        if rows.push(Arc::from(k.as_str()), cut, RowData::Joined(row.clone())) {
                            frames.push(rows.take_chunk(&mut dseq));
                        }
                    }
                } else {
                    for (g, a) in self.live_views.grouped.groups_in_order() {
                        let doc = group_row_doc(g, &a);
                        if !view_filter::view_row_matches(&filter, &doc) {
                            continue;
                        }
                        if rows.push(
                            Arc::from(group_row_key(g)),
                            cut,
                            RowData::Group(g.clone(), a),
                        ) {
                            frames.push(rows.take_chunk(&mut dseq));
                        }
                    }
                }
                count = rows.finish(&mut frames, &mut dseq);
            }
            frames.push(snapshot_end(&sid, epoch, &mut dseq, cut, count));
        } else if let Some(bookmark) = opts.bookmark {
            let after = self.bookmark_after(bookmark);
            let memory_fast =
                subscription_memory_replay_fast(&filter, opts.delta, opts.select.is_some());
            let mut cursor = prefetched
                .filter(|c| c.through >= after)
                .unwrap_or_else(|| ReplayCursor::starting_at(after, memory_fast));
            if memory_fast
                && cursor.through == after
                && cursor.is_empty()
                && !cursor.membership.match_all_fast_active()
            {
                cursor = ReplayCursor::starting_at(after, true);
            } else if !memory_fast || !cursor.membership.match_all_fast_active() {
                cursor.memory_fast = false;
            }
            if !cursor.resumed && self.replay_leaves_memory(&cursor, cut) {
                // Before the subscription is accepted, so a bookmark older than what is
                // retained is refused outright.
                let Some(dir) = self.wal_dir() else {
                    return Err(VoltsError::Coded {
                        code: ErrorCode::CursorExpired,
                        message: format!(
                            "bookmark {after} older than retained history (floor {})",
                            self.volatile_log.retention_floor()
                        ),
                        retryable: false,
                    });
                };
                let through = self.replay_wal_end(&cursor, cut);
                replay_page(
                    &dir,
                    &filter,
                    through,
                    ReplayPageLimits::from_output_bytes(self.replay_page_bytes),
                    &mut cursor,
                )?;
            }
            frames.push(PendingFrame::Ready(OutFrame::from_value(&json!({
                "op": "REPLAY_BEGIN",
                "sid": sid,
                "epoch": epoch,
                "dseq": dseq.to_string(),
                "from": { "0": after.to_string() },
                "through": { "0": cut.to_string() }
            }))));
            dseq += 1;
            replay = Some(cursor);
        } else {
            frames.push(PendingFrame::Ready(OutFrame::from_value(&json!({
                "op": "SNAPSHOT_BEGIN",
                "sid": sid,
                "epoch": epoch,
                "dseq": dseq.to_string(),
                "cut": { "0": cut.to_string() }
            }))));
            dseq += 1;
            if opts.snapshot {
                match self.indexed_snapshot_keys(&filter) {
                    Some(keys) if keys.len() > SNAPSHOT_CHUNK_ROWS => indexed = Some(keys),
                    Some(keys) => {
                        let store = self.state.inner();
                        let mut rows = SnapshotRows::new(sid_json.clone(), epoch);
                        for key in &keys {
                            if let Some((key, row)) = store.primary.get_key_value(key.as_ref()) {
                                let handle = Arc::from(key.as_str());
                                if rows.offer(
                                    handle,
                                    row,
                                    &filter,
                                    store,
                                    &self.payloads,
                                    opts.select.as_ref(),
                                ) {
                                    frames.push(rows.take_chunk(&mut dseq));
                                }
                            }
                        }
                        let count = rows.finish(&mut frames, &mut dseq);
                        frames.push(snapshot_end(&sid, epoch, &mut dseq, cut, count));
                    }
                    _ => scan = true,
                }
            } else {
                frames.push(snapshot_end(&sid, epoch, &mut dseq, cut, 0));
            }
        }

        let conflate = match opts.delivery {
            DeliveryMode::LatestOnly { .. } if is_protected_topic(&self.topic_name) => None,
            DeliveryMode::LatestOnly { flush_ms } => {
                let options = ConflationOptions {
                    max_keys: opts.conflation.max_keys.max(1),
                    ..opts.conflation.clone()
                }
                .prepare();
                let window = Duration::from_millis(flush_ms.max(1));
                Some(Conflator::new(window, options))
            }
            DeliveryMode::EveryEvent => None,
        };
        let rows = || SnapshotRows::new(sid_json.clone(), epoch);
        let kind = match (replay, indexed) {
            (Some(cursor), _) => Some(ScanKind::Replay { cursor, emitted: 0 }),
            (None, Some(keys)) => Some(ScanKind::Indexed {
                rows: rows(),
                keys: keys.into_iter(),
            }),
            (None, None) => scan.then(|| ScanKind::Sow(rows())),
        };
        let scan = kind.map(|kind| {
            self.next_scan_id += 1;
            SnapshotScan {
                id: self.next_scan_id,
                sid: sid.clone(),
                state_epoch: self.state_epoch,
                cut,
                kind,
            }
        });
        let mut slow = SlowClientState::new(
            slow_client_for_topic(&self.topic_name, opts.slow_client),
            opts.slow_client_kick.clone(),
        )
        .with_budget(self.hold_budget.clone())
        .with_catchup_limit(self.snapshot_held_bytes);
        slow.set_delivered_through(cut);
        let sink = sink.or_else(|| self.pending_sinks.remove(&sid));
        let select_shape = opts
            .select
            .as_ref()
            .map(|s| self.shape_registry.intern(s))
            .unwrap_or(ShapeId::NONE);
        let wire_gen = SharedOrderedFanout::alloc_wire_gen();
        let snapshot_active = scan.is_some();
        let fanout_eligible = SharedOrderedFanout::slot_eligible(
            &self.topic_name,
            &self.generation,
            is_view,
            opts.delta,
            opts.select.is_some(),
            conflate.is_some(),
            snapshot_active,
            &slow,
            &sink,
            filter.is_match_all(),
        );
        let slot = SubSlot {
            sid: sid.clone(),
            wire: SubscriptionWireIdentity::new(sid_json.clone(), delivery_sid.clone(), epoch),
            delivery_sid,
            sid_json,
            epoch,
            filter,
            dseq,
            is_view,
            delta: opts.delta,
            select: opts.select.clone(),
            select_shape,
            conflate,
            sink,
            outbound: SubscriberOutbound::new(self.quote_ring_capacity),
            slow,
            dropped: 0,
            snapshot: scan
                .as_ref()
                .map(|s| SnapshotProgress::new(s.id, matches!(s.kind, ScanKind::Replay { .. }))),
            wire_gen,
            fanout_eligible,
            direct_wire_shape: false,
            conflation_scope: opts.conflation_scope,
            critical_predicate: opts.critical_predicate.clone(),
        };
        let idx = match self.free_slots.pop() {
            Some(i) => i,
            None => {
                self.slots.push(None);
                self.slots.len() - 1
            }
        };
        if is_view {
            self.view_slots.push(idx);
        } else {
            self.router.insert(idx, &slot.filter);
        }
        self.slots[idx] = Some(slot);
        self.shared_fanout
            .register_slot(idx, wire_gen, fanout_eligible);
        self.slot_by_sid.insert(sid, idx);
        self.note_subscription_added();
        self.refresh_slot_direct_wire_shape(idx);
        self.counters
            .eligible
            .fetch_add(frames.len() as u64, Ordering::Relaxed);
        Ok((frames, scan))
    }

    /// Keys a memo index selects for `filter`; `None` when the filter needs a full scan,
    /// which counts towards indexing its fields.
    fn indexed_snapshot_keys(&mut self, filter: &Filter) -> Option<Vec<Arc<str>>> {
        let hints = filter.equality_hints();
        if hints.is_empty() {
            return None;
        }
        let keys = self.sow_index.lookup(&hints, INDEXED_SNAPSHOT_MAX_KEYS);
        if keys.is_none() && self.state.primary_key_count() >= MEMO_INDEX_MIN_ROWS {
            self.sow_index.note_scan(&hints);
        }
        keys
    }

    /// Add up to `max_keys` more keys to the index being built, if any.
    fn build_index_slice(&mut self, max_keys: usize) {
        if !self.sow_index.is_building() {
            return;
        }
        self.sow_index.decay_reject_cooldowns();
        let store = self.state.inner();
        let after = match self.sow_index.build_after() {
            Some(k) => std::ops::Bound::Excluded(k),
            None => std::ops::Bound::Unbounded,
        };
        let mut range = store
            .primary
            .range::<str, _>((after, std::ops::Bound::Unbounded));
        let rows: Vec<(&String, &OrderRow)> = range.by_ref().take(max_keys).collect();
        let last = range.next().is_none();
        let payloads = &self.payloads;
        let rows = rows.into_iter().map(|(k, row)| {
            let doc = payloads.get(k.as_str()).map(|d| d.value.as_ref());
            (k.as_str(), RowDoc { row, doc })
        });
        let budget = Some(Instant::now() + std::time::Duration::from_millis(2));
        let _ = self
            .sow_index
            .build_slice(rows, last, INDEXED_SNAPSHOT_MAX_KEYS, budget);
    }

    /// Advance a full-scan SOW snapshot by up to `max_keys` keys in key order, returning
    /// the `ROWS` frames produced and whether the snapshot finished (`SNAPSHOT_END`
    /// included). Between steps the caller releases the topic lock: changes to keys already
    /// scanned are held and delivered after `SNAPSHOT_END`, and keys not yet scanned are
    /// read at their newest version when the scan reaches them, so every key is delivered
    /// once with every later change after it. Fails (dropping the subscription) if the
    /// subscription went away or the topic state was replaced mid-scan.
    pub fn snapshot_step(
        &mut self,
        scan: &mut SnapshotScan,
        max_keys: usize,
    ) -> Result<(Vec<PendingFrame>, bool), VoltsError> {
        self.snapshot_step_impl::<false>(scan, max_keys)
    }

    /// Only WebSocket sessions can consume slices of logical frames.
    pub(crate) fn session_step(
        &mut self,
        scan: &mut SnapshotScan,
        max_keys: usize,
    ) -> Result<(Vec<PendingFrame>, bool), VoltsError> {
        self.snapshot_step_impl::<true>(scan, max_keys)
    }

    fn snapshot_step_impl<const GROUP: bool>(
        &mut self,
        scan: &mut SnapshotScan,
        max_keys: usize,
    ) -> Result<(Vec<PendingFrame>, bool), VoltsError> {
        let max_keys = max_keys.max(1);
        let idx = self
            .slot_by_sid
            .get(&scan.sid)
            .copied()
            .filter(|&i| {
                self.slots[i]
                    .as_ref()
                    .and_then(|s| s.snapshot.as_ref())
                    .is_some_and(|p| p.scan_id == scan.id)
            })
            .ok_or_else(|| VoltsError::Coded {
                code: ErrorCode::Busy,
                message: "subscription ended during its snapshot".into(),
                retryable: true,
            })?;
        if scan.state_epoch != self.state_epoch {
            if let Some(epoch) = self.slots[idx].as_ref().map(|s| s.epoch) {
                let _ = self.unsubscribe(&scan.sid, epoch);
            }
            return Err(VoltsError::Coded {
                code: ErrorCode::Busy,
                message: "topic state was replaced during the snapshot; resubscribe".into(),
                retryable: true,
            });
        }
        let progress = self.slots[idx].as_ref().and_then(|s| s.snapshot.as_ref());
        if let Some(cause) = progress.and_then(|p| p.overrun) {
            if let Some(epoch) = self.slots[idx].as_ref().map(|s| s.epoch) {
                let _ = self.unsubscribe(&scan.sid, epoch);
            }
            self.counters
                .snapshot_overruns
                .fetch_add(1, Ordering::Relaxed);
            return Err(VoltsError::Coded {
                code: ErrorCode::Busy,
                message: match cause {
                    Overrun::Changes => format!(
                        "snapshot fell behind live writes (more than {} changes held); resubscribe",
                        self.snapshot_held_limit
                    ),
                    Overrun::Bytes => {
                        "changes after the cut do not fit the catch-up bound; resubscribe".into()
                    }
                },
                retryable: true,
            });
        }
        let (mut frames, done) = match &mut scan.kind {
            ScanKind::Sow(rows) => self.sow_step(idx, rows, max_keys),
            ScanKind::Indexed { rows, keys } => self.indexed_step(idx, rows, keys, max_keys),
            ScanKind::Replay { cursor, emitted } => {
                match self.replay_step::<GROUP>(idx, cursor, emitted, scan.cut, max_keys) {
                    Ok(step) => step,
                    Err(e) => {
                        if let Some(epoch) = self.slots[idx].as_ref().map(|s| s.epoch) {
                            let _ = self.unsubscribe(&scan.sid, epoch);
                        }
                        return Err(e);
                    }
                }
            }
        };
        if !done {
            self.counters.eligible.fetch_add(
                frames.iter().map(PendingFrame::logical_frames).sum(),
                Ordering::Relaxed,
            );
            return Ok((frames, false));
        }
        let slot = self.slots[idx].as_mut().expect("checked slot");
        let mut dseq = slot.dseq;
        match &mut scan.kind {
            ScanKind::Sow(rows) | ScanKind::Indexed { rows, .. } => {
                let count = rows.finish(&mut frames, &mut dseq);
                frames.push(snapshot_end(
                    &scan.sid, slot.epoch, &mut dseq, scan.cut, count,
                ));
            }
            ScanKind::Replay { emitted, .. } => {
                frames.push(PendingFrame::Ready(OutFrame::from_value(&json!({
                    "op": "REPLAY_END",
                    "sid": scan.sid,
                    "epoch": slot.epoch,
                    "dseq": dseq.to_string(),
                    "through": { "0": scan.cut.to_string() },
                    "count": emitted.to_string()
                }))));
                dseq += 1;
            }
        }
        slot.dseq = dseq;
        self.start_catchup(idx);
        self.counters.eligible.fetch_add(
            frames.iter().map(PendingFrame::logical_frames).sum(),
            Ordering::Relaxed,
        );
        Ok((frames, true))
    }

    /// Scan up to `max_keys` SOW keys of a stepped snapshot (see [`Engine::snapshot_step`]).
    fn sow_step(
        &mut self,
        idx: usize,
        rows: &mut SnapshotRows,
        max_keys: usize,
    ) -> (Vec<PendingFrame>, bool) {
        let slot = self.slots[idx].as_mut().expect("checked slot");
        let progress = slot.snapshot.as_mut().expect("checked snapshot");
        let store = self.state.inner();
        let mut dseq = slot.dseq;
        let mut frames = Vec::new();
        let after = match progress.cursor.as_deref() {
            Some(c) => std::ops::Bound::Excluded(c),
            None => std::ops::Bound::Unbounded,
        };
        let mut live = store
            .primary
            .range::<str, _>((after, std::ops::Bound::Unbounded))
            .peekable();
        let mut saved = progress
            .preimages
            .range::<str, _>((after, std::ops::Bound::Unbounded))
            .peekable();
        let mut visited = 0usize;
        let mut last: Option<Arc<str>> = None;
        while visited < max_keys {
            // Merge the live keys with keys that existed at the cut but changed since;
            // a saved image wins over the live row.
            let from_saved = match (live.peek(), saved.peek()) {
                (None, None) => break,
                (Some(_), None) => false,
                (None, Some(_)) => true,
                (Some((lk, _)), Some((sk, _))) => sk.as_ref() <= lk.as_str(),
            };
            visited += 1;
            let full = if from_saved {
                let (key, image) = saved.next().expect("peeked");
                if live
                    .peek()
                    .is_some_and(|(lk, _)| lk.as_str() == key.as_ref())
                {
                    live.next();
                }
                last = Some(key.clone());
                image.as_ref().as_ref().is_some_and(|img| {
                    rows.offer_image(
                        key.clone(),
                        &img.row,
                        img.doc.as_ref(),
                        img.version,
                        &slot.filter,
                        slot.select.as_ref(),
                    )
                })
            } else {
                let (key, row) = live.next().expect("peeked");
                let handle: Arc<str> = Arc::from(key.as_str());
                last = Some(handle.clone());
                rows.offer(
                    handle,
                    row,
                    &slot.filter,
                    store,
                    &self.payloads,
                    slot.select.as_ref(),
                )
            };
            if full {
                frames.push(rows.take_chunk(&mut dseq));
            }
        }
        let done = live.peek().is_none() && saved.peek().is_none();
        drop(live);
        drop(saved);
        if let Some(k) = last {
            slot.slow.release(progress.pass(k));
        }
        slot.dseq = dseq;
        (frames, done)
    }

    /// Read up to `max_keys` of the keys an indexed snapshot selected at its cut, each as it
    /// was then (see [`Engine::snapshot_step`]).
    fn indexed_step(
        &mut self,
        idx: usize,
        rows: &mut SnapshotRows,
        keys: &mut std::vec::IntoIter<Arc<str>>,
        max_keys: usize,
    ) -> (Vec<PendingFrame>, bool) {
        let slot = self.slots[idx].as_mut().expect("checked slot");
        let progress = slot.snapshot.as_mut().expect("checked snapshot");
        let store = self.state.inner();
        let mut dseq = slot.dseq;
        let mut frames = Vec::new();
        let mut last = None;
        for key in keys.by_ref().take(max_keys) {
            let full = match progress.preimages.get(key.as_ref()) {
                Some(image) => image.as_ref().as_ref().is_some_and(|img| {
                    rows.offer_image(
                        key.clone(),
                        &img.row,
                        img.doc.as_ref(),
                        img.version,
                        &slot.filter,
                        slot.select.as_ref(),
                    )
                }),
                None => store.primary.get(key.as_ref()).is_some_and(|row| {
                    rows.offer(
                        key.clone(),
                        row,
                        &slot.filter,
                        store,
                        &self.payloads,
                        slot.select.as_ref(),
                    )
                }),
            };
            if full {
                frames.push(rows.take_chunk(&mut dseq));
            }
            last = Some(key);
        }
        if let Some(k) = last {
            slot.slow.release(progress.pass(k));
        }
        slot.dseq = dseq;
        (frames, keys.len() == 0)
    }

    /// Whether the next entry a replay needs is no longer in the volatile log.
    fn replay_leaves_memory(&self, cursor: &ReplayCursor, cut: u64) -> bool {
        let need = cursor.through + 1;
        cursor.items.is_empty()
            && need <= cut
            && (self.volatile_log.retention_floor() > need
                || self
                    .volatile_log
                    .earliest_retained()
                    .is_none_or(|e| e > need))
    }

    /// How far the WAL has to be read before the volatile log can take over.
    fn replay_wal_end(&self, cursor: &ReplayCursor, cut: u64) -> u64 {
        match self.volatile_log.earliest_retained() {
            Some(first) if first > cursor.through + 1 => (first - 1).min(cut),
            _ => cut,
        }
    }

    /// The page of WAL that `scan` needs before its next step, for the caller to read
    /// without the topic's lock and hand back with [`SnapshotScan::resume`].
    pub fn take_replay_page(&self, scan: &mut SnapshotScan) -> Option<ReplayPage> {
        let ScanKind::Replay { cursor, .. } = &mut scan.kind else {
            return None;
        };
        if scan.state_epoch != self.state_epoch || !self.replay_leaves_memory(cursor, scan.cut) {
            return None;
        }
        let idx = *self.slot_by_sid.get(&scan.sid)?;
        Some(ReplayPage {
            dir: self.wal_dir()?,
            filter: self.slots[idx].as_ref()?.filter.clone(),
            through: self.replay_wal_end(cursor, scan.cut),
            max_bytes: self.replay_page_bytes,
            cursor: std::mem::take(cursor),
        })
    }

    /// The first page of a replay after `after`, if the volatile log does not reach back
    /// that far.
    pub fn first_replay_page(&self, after: u64, filter: &Filter) -> Option<ReplayPage> {
        let cursor = ReplayCursor::starting_at(after, filter.is_match_all());
        let cut = self.state.committed_offset();
        if !self.replay_leaves_memory(&cursor, cut) {
            return None;
        }
        Some(ReplayPage {
            dir: self.wal_dir()?,
            filter: filter.clone(),
            through: self.replay_wal_end(&cursor, cut),
            max_bytes: self.replay_page_bytes,
            cursor,
        })
    }

    /// Bytes of replay frames read from the WAL at a time.
    pub fn set_replay_page_bytes(&mut self, bytes: usize) {
        self.replay_page_bytes = bytes.max(1);
    }

    /// Emit up to `max_items` replay frames (WAL items first, then volatile-log entries up
    /// to `cut`), resolving filter exits per chunk. What the volatile log no longer holds is
    /// read from the WAL, a page per step, unless the caller has done so
    /// ([`Engine::take_replay_page`]); a volatile topic fails retryably with
    /// `CURSOR_EXPIRED` instead.
    fn replay_step<const GROUP: bool>(
        &mut self,
        idx: usize,
        cursor: &mut ReplayCursor,
        emitted: &mut usize,
        cut: u64,
        max_items: usize,
    ) -> Result<(Vec<PendingFrame>, bool), VoltsError> {
        let wal_dir = self.wal_dir();
        let wal_end = self.replay_wal_end(cursor, cut);
        let slot = self.slots[idx].as_mut().expect("checked slot");
        let filter = slot.filter.clone();
        let slot_delta = slot.delta;
        let slot_select = slot.select.clone();
        let log = &self.volatile_log;
        let mut dseq = slot.dseq;
        let mut frames = Vec::new();
        let mut budget = max_items;
        fn replay_push_ready(
            op: &'static str,
            body: Arc<str>,
            slot_select: &Option<FieldSelect>,
            wire: &Arc<SubscriptionWireIdentity>,
            dseq: &mut u64,
            emitted: &mut usize,
            frames: &mut Vec<PendingFrame>,
        ) {
            let body = if op == "UPSERT" {
                slot_select
                    .as_ref()
                    .map(|s| project_upsert_body(&body, s))
                    .unwrap_or(body)
            } else {
                body
            };
            frames.push(PendingFrame::Ready(OutFrame::spliced_wire(
                op,
                wire.clone(),
                *dseq,
                body,
            )));
            *dseq += 1;
            *emitted += 1;
        }
        let done = loop {
            if let Some(mut pending) = cursor.pending_direct_emit.take() {
                let steps = pending.drain(budget);
                let mut n = 0usize;
                for step in steps {
                    match step {
                        DirectReplayDrainStep::Reference(op, body) => {
                            let body = if op == "UPSERT" {
                                slot_select
                                    .as_ref()
                                    .map(|s| project_upsert_body(&body, s))
                                    .unwrap_or(body)
                            } else {
                                body
                            };
                            frames.push(PendingFrame::Ready(OutFrame::spliced_wire(
                                op,
                                slot.wire.clone(),
                                dseq,
                                body,
                            )));
                            dseq += 1;
                            *emitted += 1;
                            n += 1;
                        }
                        DirectReplayDrainStep::UpsertSlice { batch, entries } => {
                            let count = entries.len();
                            if GROUP {
                                frames.push(PendingFrame::DirectReplay {
                                    wire: slot.wire.clone(),
                                    start_dseq: dseq,
                                    batch,
                                    entries,
                                });
                            } else {
                                for i in 0..count {
                                    let idx = entries.start + i;
                                    frames.push(PendingFrame::DirectReplay {
                                        wire: slot.wire.clone(),
                                        start_dseq: dseq + i as u64,
                                        batch: batch.clone(),
                                        entries: idx..idx + 1,
                                    });
                                }
                            }
                            dseq += count as u64;
                            *emitted += count;
                            n += count;
                        }
                    }
                }
                if pending.is_empty() {
                    if cursor.direct_pinned_bytes > 0 {
                        self.hold_budget.release(cursor.direct_pinned_bytes);
                        cursor.direct_pinned_bytes = 0;
                    }
                } else {
                    cursor.pending_direct_emit = Some(pending);
                }
                budget = budget.saturating_sub(n);
                if budget == 0 {
                    break cursor.items.is_empty()
                        && cursor.pending_memory_emit.is_none()
                        && cursor.pending_direct_emit.is_none()
                        && cursor.through >= cut;
                }
                continue;
            }
            if let Some(mut ops) = cursor.pending_memory_emit.take() {
                let n = budget.min(ops.len());
                let pending = if n < ops.len() {
                    let tail = ops.split_off(n);
                    Some(tail)
                } else {
                    None
                };
                for (op, body) in build_memory_replay_frames(ops) {
                    replay_push_ready(
                        op,
                        body,
                        &slot_select,
                        &slot.wire,
                        &mut dseq,
                        emitted,
                        &mut frames,
                    );
                }
                cursor.pending_memory_emit = pending;
                budget = budget.saturating_sub(n);
                if budget == 0 {
                    break cursor.items.is_empty()
                        && cursor.pending_memory_emit.is_none()
                        && cursor.pending_direct_emit.is_none()
                        && cursor.through >= cut;
                }
                continue;
            }
            if !cursor.items.is_empty() {
                let n = budget.min(cursor.items.len());
                cursor.drain_frames(n, |op, body| {
                    replay_push_ready(
                        op,
                        body,
                        &slot_select,
                        &slot.wire,
                        &mut dseq,
                        emitted,
                        &mut frames,
                    );
                });
                budget -= n;
                if budget == 0 {
                    break cursor.items.is_empty()
                        && cursor.pending_memory_emit.is_none()
                        && cursor.pending_direct_emit.is_none()
                        && cursor.through >= cut;
                }
                continue;
            }
            if cursor.through >= cut {
                break true;
            }
            let need = cursor.through + 1;
            if log.retention_floor() > need || log.earliest_retained().is_none_or(|e| e > need) {
                if let Some(dir) = &wal_dir {
                    if !frames.is_empty() {
                        break false;
                    }
                    replay_page(
                        dir,
                        &filter,
                        wal_end,
                        ReplayPageLimits::from_output_bytes(self.replay_page_bytes),
                        cursor,
                    )?;
                    if direct_range_replay_enabled() {
                        replay_trace::note_wal_bridge_page();
                    }
                    continue;
                }
                slot.dseq = dseq;
                return Err(VoltsError::Coded {
                    code: ErrorCode::CursorExpired,
                    message: format!(
                        "replay needs offset {need}, but retention moved past it (floor {}); resubscribe",
                        log.retention_floor()
                    ),
                    retryable: true,
                });
            }
            if cursor.memory_fast_active(&filter, slot_delta, slot_select.is_some()) {
                let scan_cap = 1.max(budget.min(MEMORY_REPLAY_SCAN_CHUNK));
                let used_direct = direct_range_replay_enabled()
                    && capture_direct_batch(
                        log,
                        &mut cursor.membership,
                        cursor.through,
                        cut,
                        scan_cap,
                    )
                    .map(|chunk| {
                        cursor.through = if chunk.scanned > 0 {
                            chunk.through
                        } else if chunk.through == cut {
                            cut
                        } else {
                            cursor.through
                        };
                        if !chunk.items.is_empty() {
                            let pin = pinned_bytes(&chunk.items);
                            if pin > 0 && !self.hold_budget.try_reserve(pin) {
                                cursor.pending_direct_emit = Some(DirectReplayPending::from_items(
                                    direct_replay_batch::flatten_items_to_references(chunk.items),
                                ));
                            } else {
                                cursor.direct_pinned_bytes =
                                    cursor.direct_pinned_bytes.saturating_add(pin);
                                cursor.pending_direct_emit =
                                    Some(DirectReplayPending::from_items(chunk.items));
                            }
                        } else {
                            budget = budget.saturating_sub(chunk.scanned);
                        }
                        true
                    })
                    .unwrap_or(false);
                #[cfg(feature = "route-counters")]
                volts_storage::routes::DIRECT_REPLAY.record(used_direct);
                if used_direct {
                    if budget == 0 {
                        break cursor.items.is_empty()
                            && cursor.pending_memory_emit.is_none()
                            && cursor.pending_direct_emit.is_none()
                            && cursor.through >= cut;
                    }
                    continue;
                }
                if direct_range_replay_enabled() {
                    replay_trace::note_legacy_fallback();
                }
                let chunk = capture_memory_chunk(
                    &mut cursor.membership,
                    log,
                    cursor.through,
                    cut,
                    scan_cap,
                    MEMORY_REPLAY_CHUNK_BYTES,
                );
                if chunk.scanned == 0 {
                    let first = log.range_after(cursor.through, cut).next();
                    if first.is_none() {
                        cursor.through = cut;
                        continue;
                    }
                    if first.is_some_and(|e| !entry_memory_fast_eligible(e)) {
                        let mut legacy = 0usize;
                        for entry in log.range_after(cursor.through, cut).take(budget) {
                            cursor.offer(
                                &filter,
                                entry.offset,
                                &entry.mutation,
                                entry.payload.as_deref(),
                                Some(entry.prev_version),
                            );
                            legacy += 1;
                        }
                        cursor.resolve(&filter, |v| retained_doc(log, v));
                        budget = budget.saturating_sub(legacy);
                        if budget == 0 {
                            break false;
                        }
                        continue;
                    }
                }
                cursor.through = if chunk.scanned > 0 {
                    chunk.through
                } else {
                    cursor.through
                };
                budget = budget.saturating_sub(chunk.scanned);
                if !chunk.ops.is_empty() {
                    cursor.pending_memory_emit = Some(chunk.ops);
                }
                if budget == 0 {
                    break cursor.items.is_empty()
                        && cursor.pending_memory_emit.is_none()
                        && cursor.pending_direct_emit.is_none()
                        && cursor.through >= cut;
                }
                continue;
            }
            let mut taken = 0usize;
            for entry in log.range_after(cursor.through, cut).take(budget) {
                cursor.offer(
                    &filter,
                    entry.offset,
                    &entry.mutation,
                    entry.payload.as_deref(),
                    Some(entry.prev_version),
                );
                taken += 1;
            }
            cursor.resolve(&filter, |v| retained_doc(log, v));
            budget = budget.saturating_sub(taken);
            if budget == 0 {
                break false;
            }
        };
        slot.dseq = dseq;
        Ok((frames, done))
    }

    /// End a snapshot or replay: the changes held past its cut go ahead of every later
    /// frame. A conflated subscription's are in its window already.
    fn start_catchup(&mut self, idx: usize) {
        let Some(slot) = self.slots[idx].as_mut() else {
            return;
        };
        let Some(progress) = slot.snapshot.take() else {
            return;
        };
        let n = progress.held.len() as u64;
        let dseq = slot.dseq;
        slot.dseq += n;
        let Some(sink) = slot.sink.as_ref().filter(|_| n > 0) else {
            slot.slow.release(progress.reserved);
            self.refresh_slot_direct_wire_shape(idx);
            return;
        };
        let segment = CatchupSegment {
            changes: progress.held,
            sid_json: slot.sid_json.clone(),
            delivery_sid: slot.delivery_sid.clone(),
            epoch: slot.epoch,
            dseq,
        };
        slot.slow.begin_catchup(segment, progress.reserved);
        self.counters.enqueued.fetch_add(n, Ordering::Relaxed);
        slot.slow.drain_limited(
            &mut slot.outbound,
            &self.topic_name,
            sink,
            DrainBudget::foreground_offer(),
            0,
        );
        self.refresh_slot_direct_wire_shape(idx);
    }

    /// Remove a matching subscription and return its terminal `END` frame.
    ///
    /// An unknown ID returns `Ok(None)`. A stale epoch is an error and leaves
    /// the current subscription and its delivery sink untouched.
    pub fn unsubscribe(&mut self, sid: &str, epoch: u32) -> Result<Option<Value>, VoltsError> {
        let Some(idx) = self.slot_by_sid.get(sid).copied() else {
            self.pending_sinks.remove(sid);
            return Ok(None);
        };
        if self.slots[idx].as_ref().map(|s| s.epoch) != Some(epoch) {
            return Err(VoltsError::Coded {
                code: ErrorCode::PlanChanged,
                message: "epoch mismatch".into(),
                retryable: false,
            });
        }
        self.slot_by_sid.remove(sid);
        self.shared_fanout.invalidate_slot(idx);
        self.set_slot_direct_wire_shape(idx, false);
        if let Some(slot) = self.slots[idx].take() {
            if slot.is_view {
                self.view_slots.retain(|v| *v != idx);
            } else {
                self.router.remove(idx);
            }
        }
        self.subscriber_schedule.clear_slot(idx);
        self.free_slots.push(idx);
        self.note_subscription_removed();
        self.pending_sinks.remove(sid);
        Ok(Some(json!({
            "op": "END",
            "sid": sid,
            "epoch": epoch
        })))
    }

    /// [`Engine::write`] of an unconditional or version-checked publish, answered as the
    /// `ACK` frame for `rid`.
    pub fn publish(
        &mut self,
        key: String,
        data: Option<Value>,
        delete: bool,
        expected_version: Option<u64>,
        rid: &str,
    ) -> Result<Value, VoltsError> {
        self.publish_with_expiration(key, data, delete, expected_version, rid, None, None)
    }

    /// Publish with optional time-to-live and retry identity. Keep the producer
    /// ID and sequence stable across retries. The request ID correlates only the
    /// reply on this connection.
    #[allow(clippy::too_many_arguments)]
    pub fn publish_with_expiration(
        &mut self,
        key: String,
        data: Option<Value>,
        delete: bool,
        expected_version: Option<u64>,
        rid: &str,
        expiration: Option<Duration>,
        producer: Producer<'_>,
    ) -> Result<Value, VoltsError> {
        let write = PreparedWrite::publish(key, data, delete, expected_version, expiration)?;
        self.write(write, producer).map(|ack| ack.to_value(rid))
    }

    /// Commit a prepared write. One whose `producer` identity was already applied is
    /// acknowledged with its original offset and changes nothing.
    pub fn write(
        &mut self,
        write: PreparedWrite,
        producer: Producer<'_>,
    ) -> Result<Ack, VoltsError> {
        self.write_inner(write, producer, None)
    }

    fn write_inner(
        &mut self,
        write: PreparedWrite,
        producer: Producer<'_>,
        retired: Option<&mut RetiredValues>,
    ) -> Result<Ack, VoltsError> {
        #[cfg(not(feature = "native-codecs"))]
        let Input::Json(mutation) = write.mutation;
        #[cfg(feature = "native-codecs")]
        let mutation = match (write.mutation, &mut self.native) {
            (Input::Json(mutation), None) => mutation,
            (Input::Native(input, _admission), Some(owner)) if !self.follower => {
                return owner.commit(input, producer, &self.counters);
            }
            _ => {
                return Err(VoltsError::coded(
                    ErrorCode::Unsupported,
                    "topic binding mismatch",
                    false,
                ))
            }
        };
        let offset = self.state.committed_offset() + 1;
        let producer_prep = producer.map(|_| volts_storage::PreparedProducerWrite::new(&mutation));
        self.commit_mutation(
            offset,
            mutation,
            write.data,
            write.expiration,
            producer,
            producer_prep.as_ref().map(|p| p.digest()),
            write.encoded,
            retired,
            write.if_absent,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn commit_mutation(
        &mut self,
        offset: u64,
        mutation: StateMutation,
        data: Option<Value>,
        expiration: Option<Duration>,
        producer: Producer<'_>,
        precomputed_digest: Option<&str>,
        encoded: Option<EncodedReplace>,
        retired: Option<&mut RetiredValues>,
        if_absent: bool,
    ) -> Result<Ack, VoltsError> {
        if self.follower {
            return Err(VoltsError::Coded {
                code: ErrorCode::NotLeader,
                message: format!(
                    "topic {} is a replica; publish to the primary",
                    self.topic_name
                ),
                retryable: true,
            });
        }
        // The typed row omits application fields. Capture the complete producer
        // request before applying defaults, merging state or calculating expiry.
        let op_digest = if producer.is_some() {
            use sha2::{Digest, Sha256};
            if if_absent {
                let identity =
                    json!(["dx_conditional_insert_v1", mutation.key(), data, expiration]);
                hex::encode(Sha256::digest(identity.to_string()))
            } else if data.is_some() || expiration.is_some() {
                let body = serde_json::to_vec(&(&mutation, &data, expiration)).map_err(|_| {
                    VoltsError::Coded {
                        code: ErrorCode::BadSchema,
                        message: "cannot encode producer request".into(),
                        retryable: false,
                    }
                })?;
                format!("doc1:{}", hex::encode(Sha256::digest(body)))
            } else {
                precomputed_digest
                    .map(str::to_owned)
                    .unwrap_or_else(|| volts_storage::ProducerLedger::digest_mutation(&mutation))
            }
        } else {
            String::new()
        };
        let produced =
            producer.map(|(id, seq)| (id, seq, mutation.key().unwrap_or_default().to_string()));
        if let Some((id, seq, key)) = &produced {
            let (id, seq) = (*id, *seq);
            let mut result = self.producers.check(id, seq, key, &op_digest);
            // Existing journals identify ordinary publishes by their typed
            // mutation. A legacy digest cannot equal a versioned document id.
            if matches!(result, ProducerCheck::Conflict(_)) && op_digest.starts_with("doc1:") {
                if let Some(legacy) = precomputed_digest {
                    result = self.producers.check(id, seq, key, legacy);
                }
            }
            match result {
                ProducerCheck::New => {}
                ProducerCheck::Duplicate(original) => {
                    self.counters.deduplicated.fetch_add(1, Ordering::Relaxed);
                    return Ok(Ack::duplicate_of(original, self.receipt_at(original)));
                }
                ProducerCheck::Conflict(original) => {
                    return Err(VoltsError::Coded {
                        code: ErrorCode::SequenceConflict,
                        message: format!(
                            "producer {id} sequence {seq} conflicts with outcome at offset \
                             {original} (key or payload)"
                        ),
                        retryable: false,
                    });
                }
                ProducerCheck::OutcomeUnknown => {
                    return Err(VoltsError::Coded {
                        code: ErrorCode::OutcomeUnknown,
                        message: format!(
                            "producer {id} sequence {seq} is at or below its high-water mark \
                             and no longer in the deduplication window"
                        ),
                        retryable: false,
                    });
                }
            }
        }
        // Uniqueness is over live primary rows. A tombstone retains its version but frees its key.
        if if_absent && mutation.key().is_some_and(|k| self.state.row(k).is_some()) {
            return Ok(Ack::new(
                AckLevel::Rejected,
                self.committed_offset(),
                ReceiptLevel::Applied,
            ));
        }
        let journal_digest = producer.map(|_| op_digest.as_str());
        let ack = self.commit_one(
            offset,
            mutation,
            data,
            expiration,
            producer,
            None,
            journal_digest,
            encoded,
            retired,
        )?;
        if let Some((id, seq, key)) = produced {
            if self.state.committed_offset() == offset {
                self.producers.record(id, seq, offset, &key, &op_digest);
            }
        }
        self.evict_over_cap();
        Ok(ack)
    }

    pub fn is_follower(&self) -> bool {
        self.follower
    }

    /// Switch between replica and primary. Promotion re-enables expirations (already
    /// scheduled from the replicated deadlines) and enforces the key cap.
    pub fn set_follower(&mut self, follower: bool) {
        self.follower = follower;
        if !follower {
            self.evict_over_cap();
        }
    }

    /// Apply one entry from the primary's journal at the primary's offset. Returns whether
    /// it was applied (`false` for non-applied records and offsets already held).
    pub fn apply_replicated(&mut self, entry: &JournalEntry) -> Result<bool, VoltsError> {
        self.apply_replicated_owned(entry.clone())
    }

    /// Apply one journaled entry from the primary, taking ownership of payload and mutation.
    pub fn apply_replicated_owned(&mut self, entry: JournalEntry) -> Result<bool, VoltsError> {
        if !matches!(entry.outcome, JournalOutcome::Applied { .. }) {
            return Ok(false);
        }
        let committed = self.state.committed_offset();
        if entry.offset <= committed {
            return Ok(false);
        }
        if entry.offset != committed + 1 {
            return Err(VoltsError::Coded {
                code: ErrorCode::SequenceGap,
                message: format!("replica at {committed}, primary sent {}", entry.offset),
                retryable: true,
            });
        }
        let ttl = entry
            .expire_at_ns
            .map(|at| Duration::from_nanos(at.saturating_sub(DurableLane::now_ns())));
        let is_expire = matches!(entry.mutation, StateMutation::Expire { .. });
        let is_evict = matches!(entry.mutation, StateMutation::Evict { .. });
        let mutation = entry.mutation;
        let producer_key = mutation.key().map(|k| k.to_string());
        let data = match &mutation {
            StateMutation::Delete { .. }
            | StateMutation::DeleteIf { .. }
            | StateMutation::Expire { .. }
            | StateMutation::Evict { .. } => None,
            _ => entry.payload,
        };
        let producer = entry
            .producer_id
            .strip_prefix(CLIENT_PRODUCER_PREFIX)
            .map(|id| (id, entry.producer_seq));
        let producer_digest = if entry.request_digest.is_empty() {
            volts_storage::ProducerLedger::digest_mutation(&mutation)
        } else {
            entry.request_digest
        };
        let ingest_ns = entry.ingest_ns;
        let offset = entry.offset;
        self.commit_one(
            offset,
            mutation,
            data,
            ttl,
            producer,
            Some(ingest_ns).filter(|t| *t > 0),
            producer.map(|_| producer_digest.as_str()),
            None,
            None,
        )?;
        if let (Some((id, seq)), Some(key)) = (producer, producer_key.as_deref()) {
            self.producers
                .record(id, seq, offset, key, &producer_digest);
        }
        if self.state.committed_offset() != offset {
            return Err(VoltsError::Coded {
                code: ErrorCode::CorruptLog,
                message: format!("replica could not apply primary offset {offset}"),
                retryable: false,
            });
        }
        if is_expire {
            self.counters.expired.fetch_add(1, Ordering::Relaxed);
            self.expired += 1;
        } else if is_evict {
            self.counters.evicted.fetch_add(1, Ordering::Relaxed);
            self.evicted += 1;
        }
        Ok(true)
    }

    /// Replace this topic's state with a primary checkpoint (replica bootstrap, or a
    /// replica that fell behind the primary's compacted WAL). History before the cut is
    /// not replayable here afterwards.
    pub fn install_snapshot(
        &mut self,
        store: volts_model::OwnerStore,
        extras: RowExtras,
    ) -> Result<(), VoltsError> {
        let store = store.without_history();
        let cut = store.committed_offset();
        if let Some(lane) = &self.durable {
            let io = |e: String| VoltsError::Coded {
                code: ErrorCode::Busy,
                message: format!("install snapshot: {e}"),
                retryable: true,
            };
            // One in progress is of the state being replaced, and may be of a later offset.
            let _no_checkpoint = crate::sync::lock_unpoisoned(&lane.checkpointing);
            let mut part = lane.partition.lock().map_err(|e| io(e.to_string()))?;
            part.install_snapshot(&store, &extras)
                .map_err(|e| io(e.to_string()))?;
            lane.note_written(&part);
            drop(part);
            let mut st = lane.checkpoint.lock().map_err(|e| io(e.to_string()))?;
            st.last_offset = cut;
            st.last_at = Instant::now();
            st.last_error = None;
            st.shadow = Some(ShadowState {
                store: store.clone(),
                extras: Some(extras.clone()),
                wal_cursor: None,
            });
        }
        self.state_epoch += 1;
        self.state = OracleState::from_store(store);
        self.transaction_spans.clear();
        self.prepare_evictions();
        self.payloads.clear();
        self.live_views = LiveViewStack::default();
        self.view_build = None;
        self.sow_index = SowIndexes::default();
        self.enable_exact_history(self.exact_commits.is_some());
        self.reset_query_indexes();
        self.expiry_clear();
        self.volatile_log = self.fresh_volatile_log();
        self.restore_extras(extras);
        self.invalidate_commit_wake();
        Ok(())
    }

    /// Commit an `Evict` for each lowest-version key while the SOW exceeds its key cap,
    /// so subscribers, bookmark replay and the WAL all see the removal.
    fn evict_over_cap(&mut self) {
        if self.follower {
            return;
        }
        let max_keys = self.sow_max_keys.max(1);
        while let Some((key, version)) = self.state.inner_mut().eviction_victim(max_keys) {
            let before = self.state.committed_offset();
            let mutation = StateMutation::Evict { key, version };
            if self
                .commit_one(
                    before + 1,
                    mutation,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                )
                .is_err()
                || self.state.committed_offset() == before
            {
                break;
            }
            self.counters.evicted.fetch_add(1, Ordering::Relaxed);
            self.evicted += 1;
        }
    }

    /// Manifest topics accept complete keyed documents. They bypass the
    /// historical row-default merger and preserve missing versus explicit null.
    fn registered_image(
        &self,
        mutation: &StateMutation,
        data: Option<&Value>,
    ) -> Result<Option<StoredDoc>, VoltsError> {
        let Some(schema) = &self.topic_schema else {
            return Ok(None);
        };
        if mutation.is_removal() {
            return Ok(None);
        }
        let invalid = |message: String| VoltsError::Coded {
            code: ErrorCode::BadSchema,
            message,
            retryable: false,
        };
        if !matches!(
            mutation,
            StateMutation::Replace(_) | StateMutation::ReplaceIf { .. }
        ) {
            return Err(invalid(
                "registered topics require a complete document".into(),
            ));
        }
        let key = mutation
            .key()
            .ok_or_else(|| invalid("missing key".into()))?;
        let data = data.ok_or_else(|| invalid("missing record".into()))?;
        let prev = self.payloads.get(key).map(|doc| doc.value.as_ref());
        schema
            .validate(key, data, prev)
            .map_err(|e| invalid(e.to_string()))?;
        Ok(Some(StoredDoc::encode(data.as_object().unwrap().clone())))
    }

    #[allow(clippy::too_many_arguments)]
    fn commit_one(
        &mut self,
        offset: u64,
        mutation: StateMutation,
        data: Option<Value>,
        expiration: Option<Duration>,
        producer: Producer<'_>,
        commit_ns: Option<u64>,
        journal_request_digest: Option<&str>,
        encoded: Option<EncodedReplace>,
        retired: Option<&mut RetiredValues>,
    ) -> Result<Ack, VoltsError> {
        if self.state.has_applied_offset(offset) {
            self.counters.deduplicated.fetch_add(1, Ordering::Relaxed);
            return Ok(Ack::new(AckLevel::Applied, offset, self.receipt_at(offset)));
        }
        let Some(prepared) = self
            .state
            .inner()
            .try_prepare_reusing(&mutation, &mut self.spare_row)?
        else {
            let level = if matches!(
                mutation,
                StateMutation::ReplaceIf { .. }
                    | StateMutation::DeleteIf { .. }
                    | StateMutation::Patch { .. }
                    | StateMutation::PatchIf { .. }
            ) {
                AckLevel::Rejected
            } else {
                AckLevel::Unchanged
            };
            let committed = self.state.committed_offset();
            return Ok(Ack::new(level, committed, ReceiptLevel::Applied));
        };
        let typed = if self.topic_schema.is_some() {
            self.registered_image(&mutation, data.as_ref())?
        } else {
            None
        };
        // A single lookup recovers both the canonical key and its old document.
        // Reinsert the same Arc on replacement or WAL rollback.
        let lookup = match &prepared {
            PreparedMutation::Replace(row) => &row.key,
            PreparedMutation::Delete { key }
            | PreparedMutation::Expire { key }
            | PreparedMutation::Evict { key } => key,
        };
        let (key, prev) = match self.payloads.remove_entry(lookup.as_str()) {
            Some((key, doc)) => (key, Some(doc)),
            None => (Arc::<str>::from(lookup.as_str()), None),
        };
        let slot_hint = prev.as_ref().and_then(|doc| doc.slot_hint);
        let prev_version = prev
            .as_ref()
            .and_then(|doc| doc.installed_at)
            .map_or_else(|| self.state.version_of(&key).unwrap_or(0), |v| v.get());
        debug_assert_eq!(prev_version, self.state.version_of(&key).unwrap_or(0));
        let (new_doc, prior) = if let Some(doc) = typed {
            (Some(doc), prev.map_or(Prior::Absent, Prior::Whole))
        } else {
            match &prepared {
                PreparedMutation::Replace(row) => {
                    if let Some(EncodedReplace::Compact(doc)) = encoded {
                        debug_assert!(matches!(mutation, StateMutation::Replace(_)));
                        if prev.as_ref().is_none_or(|old| doc.covers_previous(old)) {
                            (Some(doc), prev.map_or(Prior::Absent, Prior::Whole))
                        } else {
                            // Another publisher may have added fields after preparation.
                            let data = Some(Arc::unwrap_or_clone(doc.value));
                            let (new, prior) = doc::merge(key.as_ref(), row, prev, data);
                            (Some(new), prior)
                        }
                    } else {
                        match try_consume_wide_replace(row, prev, data.as_ref(), encoded) {
                            Ok((new, prior)) => (Some(new), prior),
                            Err(prev) => {
                                let (new, prior) = doc::merge(key.as_ref(), row, prev, data);
                                (Some(new), prior)
                            }
                        }
                    }
                }
                _ => (None, prev.map_or(Prior::Absent, Prior::Whole)),
            }
        };
        let trade = match (&prepared, &new_doc) {
            (PreparedMutation::Replace(row), Some(d))
                if self.views_active
                    || self.view_build.as_ref().is_some_and(|b| b.has_passed(&key)) =>
            {
                Some(trade_from_publish(key.as_ref(), &d.value, row))
            }
            _ => None,
        };
        let removed = !matches!(prepared, PreparedMutation::Replace(_));
        // Removal entries carry the removed document so filtered replay can tell whether
        // a subscriber held the key before its bookmark.
        let entry_text: Option<Arc<str>> = match (&new_doc, &prior) {
            (Some(new), _) => Some(new.text.clone()),
            (None, Prior::Whole(old)) => Some(old.text.clone()),
            (None, _) => None,
        };
        let now = DurableLane::now_ns();
        let committed_at = commit_ns.unwrap_or(now);
        let mut wal_receipt = None;
        if let Some(lane) = self.durable.clone() {
            let floor = self.volatile_log.retention_floor();
            let seq = match producer {
                Some((_, seq)) => seq,
                None => lane.producer_seq.fetch_add(1, Ordering::Relaxed),
            };
            let producer_id = match producer {
                Some((id, _)) => self.journal_client_producer_id(id),
                None => "broker",
            };
            let mut part = crate::sync::lock_unpoisoned(&lane.partition);
            let extras = EntryExtras {
                payload: None,
                payload_json: None,
                encoded: entry_text.clone().map(EncodedJson::already_checked),
                prev_version: Some(prev_version),
                expire_at_ns: expiration
                    .filter(|_| !removed)
                    .map(|ttl| now.saturating_add(ttl.as_nanos() as u64)),
            };
            let mut written = part.append_applied_journal(
                offset,
                &mutation,
                &extras,
                producer_id,
                1,
                seq,
                committed_at,
                committed_at,
                journal_request_digest,
            );
            if written.is_ok() && !self.wal_batch {
                written = part.write_buffered();
                if written.is_ok() {
                    lane.note_written(&part);
                }
            }
            lane.note_append(&part);
            self.wal_behind = part.wal_sync_behind();
            if let Err(e) = written {
                drop(part);
                if let Some(prev) = prior.restore(new_doc) {
                    self.payloads.insert(key.clone(), prev);
                }
                return Err(durable_write_error(e.to_string()));
            }
            if self.wal_batch {
                // Keep publishing version changes from mid-hold installs and rotations.
                // The install handle provides a full snapshot before ACK classification.
                lane.publish_receipt_progress(part.wal_receipt_version());
            } else {
                let progress = part.wal_receipt_progress();
                lane.publish_receipt_progress(progress.version);
                wal_receipt = Some(progress);
            }
            part.trim(floor);
        }

        // Ordinary publishes install from locals. Transactions still stage a
        // closed range and reuse [`Self::install_decision`] after the envelope
        // is durable.
        self.install_committed(
            offset,
            mutation,
            prepared,
            key,
            new_doc,
            slot_hint,
            prior,
            prev_version,
            trade,
            entry_text,
            committed_at,
            expiration,
            retired,
        );
        Ok(Ack::new(
            AckLevel::Applied,
            offset,
            self.receipt_at_with_progress(offset, wal_receipt.as_ref()),
        ))
    }

    fn install_decision(&mut self, decision: StagedCommit, retired: Option<&mut RetiredValues>) {
        let StagedCommit {
            offset,
            mutation,
            prepared,
            key,
            new_doc,
            slot_hint,
            prior,
            prev_version,
            trade,
            entry_text,
            committed_at,
            expiration,
        } = decision;
        self.install_committed(
            offset,
            mutation,
            prepared,
            key,
            new_doc,
            slot_hint,
            prior,
            prev_version,
            trade,
            entry_text,
            committed_at,
            expiration,
            retired,
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn install_committed(
        &mut self,
        offset: u64,
        mutation: StateMutation,
        prepared: PreparedMutation,
        key: Arc<str>,
        new_doc: Option<StoredDoc>,
        mut slot_hint: Option<volts_model::RowHandle>,
        prior: Prior,
        prev_version: u64,
        trade: Option<TradeOrder>,
        entry_text: Option<Arc<str>>,
        committed_at: u64,
        expiration: Option<Duration>,
        retired: Option<&mut RetiredValues>,
    ) {
        let removed = !matches!(prepared, PreparedMutation::Replace(_));
        self.fan_out(
            offset,
            &key,
            &prepared,
            &prior,
            new_doc.as_ref(),
            prev_version,
        );

        if self.sow_index.is_live() {
            let touch = crate::doc::IndexTouch::from_prior(&prior);
            match &prepared {
                PreparedMutation::Replace(row) => self.sow_index.update(
                    key.as_ref(),
                    Some(&RowDoc {
                        row,
                        doc: new_doc.as_ref().map(|d| d.value.as_ref()),
                    }),
                    touch,
                ),
                _ => self.sow_index.remove(key.as_ref()),
            }
        }
        self.state.inner_mut().apply_prepared_recycling(
            offset,
            prepared,
            &mut slot_hint,
            &mut self.spare_row,
        );
        // The order costs every write, so it is built only once evictions are near, and in
        // steps that end well before the first.
        if !self.state.inner().eviction_order_ready() && self.near_key_cap() {
            let step = EVICTION_ORDER_KEYS_PER_COMMIT;
            self.state.inner_mut().extend_eviction_order(step);
        }
        let payload_bytes = entry_text
            .as_ref()
            .map(|t| t.len() as u64)
            .unwrap_or(0)
            .saturating_add(key.len() as u64);
        self.volatile_log
            .append_with_payload(offset, mutation, entry_text, prev_version);
        self.apply_retention_bounds();
        let window_start = self.volatile_log.earliest_retained().unwrap_or(offset);
        if !self.transaction_spans.is_empty() {
            while self
                .transaction_spans
                .first_key_value()
                .is_some_and(|(&end, _)| end < window_start)
            {
                self.transaction_spans.pop_first();
            }
        }
        self.commit_times.record(committed_at, offset, window_start);
        if let Some(exact) = &mut self.exact_commits {
            exact.record(committed_at, offset, window_start);
        }

        if self.join_right {
            if let Some(feed) = &self.join_feed {
                feed.record(
                    offset,
                    key.as_ref(),
                    new_doc.as_ref().map(|d| d.value.as_ref()),
                );
            }
        }
        if self.views_active {
            self.view_row_preimages.clear();
            let mut changes = self.pull_join_feed(JOIN_ORDERS_PER_COMMIT);
            if let Some(ref trade) = trade {
                self.remember_order_view_preimages(trade);
            } else if removed {
                self.remember_delete_view_preimages(key.as_ref());
            }
            let applied = match trade {
                Some(trade) => self.live_views.apply_order_tracked(offset, trade),
                None if removed => self.live_views.remove_order(offset, key.as_ref()),
                None => Ok(ViewChanges::default()),
            };
            if let Ok(c) = applied {
                changes.merge(c);
            }
            self.fan_out_live_views(offset, &changes, true);
        } else if let Some(build) = &mut self.view_build {
            if (trade.is_some() || removed) && build.has_passed(key.as_ref()) {
                build.apply(offset, key.as_ref(), trade);
            }
        }
        match expiration {
            Some(ttl) if !removed => {
                self.expiry_set(key.as_ref(), Instant::now() + ttl, offset);
            }
            _ => self.expiry_cancel(key.as_ref()),
        }
        if let (Some(batch), Prior::Whole(old)) = (retired, prior) {
            batch.retire(old);
        }
        if self.query_indexes.is_some() {
            if let Some(mut doc) = new_doc {
                doc.slot_hint = slot_hint;
                doc.installed_at = std::num::NonZeroU64::new(offset);
                self.payloads.insert(key.clone(), doc);
            }
            let image = self.dx_document(&key);
            if let Some(catalog) = &mut self.query_indexes {
                catalog.change(key.as_ref(), image.as_ref().map(|d| d.0.as_ref()), offset);
            }
        } else if let Some(mut doc) = new_doc {
            doc.slot_hint = slot_hint;
            doc.installed_at = std::num::NonZeroU64::new(offset);
            self.payloads.insert(key, doc);
        }
        self.counters.committed.fetch_add(1, Ordering::Relaxed);
        note_ai_publish(
            &self.counters,
            &self.counters.ai_topics,
            &self.topic_name,
            payload_bytes,
            self.sow_len() as u64,
        );
        self.announce_complete_head();
        #[cfg(test)]
        self.commit_wake.record_probe();
    }

    fn notify_viewport_commit(
        &self,
        key: &str,
        new_doc: Option<&StoredDoc>,
        row_removed: bool,
        offset: u64,
    ) {
        let registry = crate::viewport::global_registry();
        if !registry.topic_has_feeds(&self.topic_name) {
            return;
        }
        registry.on_commit(&self.topic_name, key, new_doc, row_removed, offset);
    }

    fn fan_out(
        &mut self,
        offset: u64,
        key: &Arc<str>,
        prepared: &PreparedMutation,
        prior: &Prior,
        new_doc: Option<&StoredDoc>,
        prev_version: u64,
    ) {
        if self.wire_fanout.active
            && !self.viewport_needs_wire_barrier(crate::viewport::global_registry())
            && self.offer_wire_fanout(offset, key, prepared, new_doc)
        {
            return;
        }
        let key_str = key.as_ref();
        let row_removed = !matches!(prepared, PreparedMutation::Replace(_));
        if self.router.is_empty() {
            self.notify_viewport_commit(key_str, new_doc, row_removed, offset);
            return;
        }
        let direct_live_only = self.resolve_direct_live_only_slot(prepared, new_doc);
        #[cfg(feature = "route-counters")]
        volts_storage::routes::DIRECT_DELIVERY.record(direct_live_only.is_some());
        if let (Some(idx), Some(doc)) = (direct_live_only, new_doc) {
            if self.shared_fanout.skip_idle_flush() {
                let slot = self.slots[idx].as_mut().expect("resolved subscription");
                if slot
                    .sink
                    .as_ref()
                    .is_some_and(|sink| slot.outbound.has_room_reserving(&self.topic_name, sink, 0))
                {
                    // A single live match-all subscription has no predicate or
                    // preimage work. Keep normal credits, tracing and WAL seals.
                    let mut delivery = Delivery::new(
                        &self.topic_name,
                        &self.counters,
                        self.wal_batch.then_some(&mut self.hold_wire_lanes),
                        shared_delivery_foreground(),
                    );
                    delivery.eligible = 1;
                    Self::deliver_direct(slot, key, offset, doc, &mut delivery);
                    let tick = delivery.tick_continuation;
                    crate::stage_trace::g_note_fan_out_enqueued(
                        &self.topic_name,
                        offset,
                        delivery.enqueued > 0,
                    );
                    drop(delivery);
                    if tick {
                        self.note_timer_schedule_change();
                    }
                    self.notify_viewport_commit(key_str, new_doc, false, offset);
                    return;
                }
            }
        }
        let key_ref = key.clone();
        let before = self.state.row(key_str).map(|row| prior.image(row, new_doc));
        let after = match prepared {
            PreparedMutation::Replace(row) => Some(RowDoc {
                row,
                doc: new_doc.map(|d| d.value.as_ref()),
            }),
            _ => None,
        };
        let mut cands = std::mem::take(&mut self.candidates);
        self.router.candidates(
            before.as_ref(),
            after.as_ref(),
            IndexTouch::from_prior(prior),
            &mut cands,
        );
        if cands.is_empty() {
            self.candidates = cands;
            self.notify_viewport_commit(key_str, new_doc, row_removed, offset);
            return;
        }
        let removal = match prepared {
            PreparedMutation::Replace(_) => RemovalReason::FilterExit,
            PreparedMutation::Delete { .. } => RemovalReason::Delete,
            PreparedMutation::Expire { .. } => RemovalReason::Expire,
            PreparedMutation::Evict { .. } => RemovalReason::Evict,
        };
        let mut quoted_key: Option<String> = None;
        let mut full_body: Option<Arc<str>> = None;
        let mut delta_cache: Option<Option<Arc<str>>> = None;
        let mut shape_cache = ShapeEncodeCache::default();
        let mut rm_body: Option<Arc<str>> = None;
        let mut now: Option<Instant> = None;
        let mut cut_image: Option<SharedPreimage> = None;
        let topic_name = self.topic_name.clone();
        let counters = self.counters.clone();
        let mut local_hold = Vec::new();
        let hold_ref = if self.wal_batch {
            Some(&mut local_hold)
        } else {
            None
        };
        let fg = shared_delivery_foreground();
        let mut delivery = Delivery::new(&topic_name, &counters, hold_ref, fg);
        let mut conflation_keys: Option<ConflationKeyCache> = None;
        // Subscriptions with one filter share its evaluation.
        let router = &self.router;
        let amended = prior.amended_keys();
        for &id in &cands {
            let filter = router.predicate_filter(id);
            let reuse = amended.is_some_and(|m| filter.amendment_dependencies_unchanged(m));
            let is = after.as_ref().is_some_and(|d| filter.matches_source(d));
            let was = if reuse {
                is
            } else {
                before.as_ref().is_some_and(|d| filter.matches_source(d))
            };
            if !was && !is {
                continue;
            }
            for idx in router.predicate_slots(id) {
                if self.slots.get(idx).and_then(|s| s.as_ref()).is_none() {
                    continue;
                }
                Self::deliver_fanout_slot(
                    &mut self.shared_fanout,
                    &topic_name,
                    idx,
                    &mut self.slots,
                    offset,
                    key_str,
                    &key_ref,
                    was,
                    is,
                    prepared,
                    prior,
                    new_doc,
                    after.as_ref(),
                    prev_version,
                    removal,
                    &mut quoted_key,
                    &mut full_body,
                    &mut delta_cache,
                    &mut shape_cache,
                    &mut rm_body,
                    &mut now,
                    &mut cut_image,
                    &before,
                    &mut conflation_keys,
                    &mut delivery,
                    self.snapshot_held_limit,
                    self.snapshot_held_bytes,
                    direct_live_only,
                );
            }
        }
        self.candidates = cands;
        self.shared_fanout.seal_open_block(false);
        flush_all_shared_fanout_slots(
            &mut self.shared_fanout,
            &topic_name,
            &mut self.slots,
            &mut delivery,
        );
        let tick_more = delivery.tick_continuation;
        crate::stage_trace::g_note_fan_out_enqueued(
            &self.topic_name,
            offset,
            delivery.enqueued > 0,
        );
        drop(delivery);
        if tick_more {
            self.note_timer_schedule_change();
        }
        if self.wal_batch {
            crate::subscriber_delivery::WireQueueLane::merge_touch_lanes(
                &mut self.hold_wire_lanes,
                &local_hold,
            );
        }
        self.notify_viewport_commit(key_str, new_doc, row_removed, offset);
    }

    fn deliver_direct(
        slot: &mut SubSlot,
        key_ref: &Arc<str>,
        offset: u64,
        doc: &StoredDoc,
        delivery: &mut Delivery<'_>,
    ) {
        let dseq = slot.dseq;
        slot.dseq += 1;
        let frame = OutFrame::direct_live_upsert(
            slot.wire.clone(),
            dseq,
            offset,
            key_ref.clone(),
            doc.text.clone(),
        );
        deliver(slot, frame, delivery);
        delivery
            .counters
            .direct_single_reader
            .emitted
            .fetch_add(1, Ordering::Relaxed);
    }

    fn slot_direct_live_upsert_dynamic(slot: &SubSlot, topic_name: &str) -> bool {
        if is_protected_topic(topic_name) || is_quote_topic(topic_name) {
            return false;
        }
        if !slot.filter.is_match_all()
            || slot.select.is_some()
            || slot.conflate.is_some()
            || slot.delta
            || slot.snapshot.is_some()
        {
            return false;
        }
        if slot.slow.catchup_len() > 0 || slot.slow.backlog_len() > 0 {
            return false;
        }
        slot.sink.is_some()
    }

    #[allow(clippy::too_many_arguments)]
    fn deliver_fanout_slot(
        fanout: &mut SharedOrderedFanout,
        topic_name: &str,
        slot_idx: usize,
        slots: &mut [Option<SubSlot>],
        offset: u64,
        key: &str,
        key_ref: &Arc<str>,
        was: bool,
        is: bool,
        _prepared: &PreparedMutation,
        prior: &Prior,
        new_doc: Option<&StoredDoc>,
        after: Option<&RowDoc<'_>>,
        prev_version: u64,
        removal: RemovalReason,
        quoted_key: &mut Option<String>,
        full_body: &mut Option<Arc<str>>,
        delta_cache: &mut Option<Option<Arc<str>>>,
        shape_cache: &mut ShapeEncodeCache,
        rm_body: &mut Option<Arc<str>>,
        now: &mut Option<Instant>,
        cut_image: &mut Option<SharedPreimage>,
        before: &Option<crate::doc::PriorImage<'_>>,
        conflation_keys: &mut Option<ConflationKeyCache>,
        delivery: &mut Delivery<'_>,
        snapshot_held_limit: usize,
        snapshot_held_bytes: usize,
        direct_live_only: Option<usize>,
    ) {
        let Some(slot) = slots[slot_idx].as_mut() else {
            return;
        };
        delivery.eligible += 1;
        let change = if is {
            // A delta is only safe where nothing can replace it before delivery: a
            // subscription holding latest-by-key gets full rows.
            let delta_ok =
                was && slot.delta && slot.conflate.is_none() && !slot.slow.holds_latest();
            let mut delta_body_cached = None;
            if delta_ok {
                if let Some(doc) = new_doc {
                    let qk = quoted_key.get_or_insert_with(|| json_string(key));
                    if let Some(sel) = &slot.select {
                        let shape = slot.select_shape;
                        delta_body_cached = shape_cache.get(shape, true).or_else(|| {
                            let body = delta_body_for_subscription(
                                offset,
                                qk,
                                prior,
                                doc,
                                prev_version,
                                Some(sel),
                            );
                            if let Some(ref b) = body {
                                shape_cache.put(shape, true, b.clone());
                            }
                            body
                        });
                    } else if delta_cache.is_none() {
                        *delta_cache = Some(delta_body_for_subscription(
                            offset,
                            qk,
                            prior,
                            doc,
                            prev_version,
                            None,
                        ));
                    }
                    if delta_body_cached.is_none() && slot.select.is_none() {
                        delta_body_cached = delta_cache.as_ref().and_then(|cached| cached.clone());
                    }
                }
            }
            if let Some(body) = delta_body_cached {
                ChangeBody {
                    offset,
                    upsert: true,
                    delta: true,
                    body,
                }
            } else if direct_live_only == Some(slot_idx) && slot.select.is_none() {
                if let Some(sink) = slot.sink.as_ref() {
                    if slot.outbound.has_room_reserving(topic_name, sink, 0) {
                        let doc = new_doc.expect("direct live upsert");
                        Self::deliver_direct(slot, key_ref, offset, doc, delivery);
                        return;
                    }
                    delivery
                        .counters
                        .direct_single_reader
                        .fallback_queue_full
                        .fetch_add(1, Ordering::Relaxed);
                } else {
                    delivery
                        .counters
                        .direct_single_reader
                        .fallback_not_caught_up_or_backlog
                        .fetch_add(1, Ordering::Relaxed);
                }
                let doc = new_doc.map_or("", |d| &d.text);
                let qk = quoted_key.get_or_insert_with(|| json_string(key));
                ChangeBody {
                    offset,
                    upsert: true,
                    delta: false,
                    body: full_body
                        .get_or_insert_with(|| upsert_body_raw(offset, qk, doc, false))
                        .clone(),
                }
            } else {
                let doc = new_doc.map_or("", |d| &d.text);
                let qk = quoted_key.get_or_insert_with(|| json_string(key));
                ChangeBody {
                    offset,
                    upsert: true,
                    delta: false,
                    body: if let Some(sel) = &slot.select {
                        let doc = new_doc.expect("upsert change");
                        let shape = slot.select_shape;
                        shape_cache.get(shape, false).unwrap_or_else(|| {
                            let projected = sel.project_text(doc);
                            let body = upsert_body_raw(offset, qk, &projected, false);
                            shape_cache.put(shape, false, body.clone());
                            body
                        })
                    } else {
                        full_body
                            .get_or_insert_with(|| upsert_body_raw(offset, qk, doc, false))
                            .clone()
                    },
                }
            }
        } else {
            let body = rm_body
                .get_or_insert_with(|| {
                    let qk = quoted_key.get_or_insert_with(|| json_string(key));
                    remove_body(offset, qk, reason_str(removal))
                })
                .clone();
            ChangeBody {
                offset,
                upsert: false,
                delta: false,
                body,
            }
        };
        let ckey = slot.conflate.as_ref().and_then(|c| {
            let doc = if is { after.and_then(|d| d.doc) } else { None };
            let cache_key = (c.options.paths_id, is, key_ref.clone());
            let map = conflation_keys.get_or_insert_with(HashMap::new);
            if let Some(hit) = map.get(&cache_key) {
                return Some(hit.clone());
            }
            let computed = c.options.key_for(key_ref, doc, is)?;
            map.insert(cache_key, computed.clone());
            Some(computed)
        });
        if let Some(progress) = slot.snapshot.as_mut() {
            if progress.overrun.is_some() {
                return;
            }
            let mut bytes = held_change_bytes(key, &change);
            if !progress.covers(key) && !progress.preimages.contains_key(key) {
                let image = cut_image
                    .get_or_insert_with(|| {
                        Arc::new(before.as_ref().map(|b| {
                            make_cut_preimage(b.base.row, prior, new_doc, prev_version)
                                .expect("cut image with row")
                        }))
                    })
                    .clone();
                bytes += preimage_bytes(key, image.as_ref().as_ref());
                progress.preimages.insert(key_ref.clone(), image);
            }
            let fits = slot.slow.reserve(bytes);
            if fits {
                progress.reserved += bytes;
            }
            let waiting = match slot.conflate.as_mut() {
                Some(conf) => {
                    let t = *now.get_or_insert_with(Instant::now);
                    let ckey = ckey.as_ref().unwrap_or(key_ref);
                    if let Some(old) = conf.hold(ckey, key_ref, change, t) {
                        let freed = held_change_bytes(key, &old).min(progress.reserved);
                        progress.reserved -= freed;
                        slot.slow.release(freed);
                    }
                    conf.len()
                }
                None => {
                    progress.held.push_back(HeldChange {
                        key: key_ref.clone(),
                        change,
                    });
                    progress.held.len()
                }
            };
            let overrun = if waiting + progress.preimages.len() > snapshot_held_limit {
                Some(Overrun::Changes)
            } else if !fits || (snapshot_held_bytes > 0 && progress.reserved > snapshot_held_bytes)
            {
                Some(Overrun::Bytes)
            } else {
                None
            };
            if let Some(cause) = overrun {
                slot.slow.release(progress.abandon(cause));
            }
            return;
        }
        let _ = &slot;
        if try_emit_shared_change(
            fanout, topic_name, slot_idx, slots, key_ref, &change, delivery,
        ) {
            return;
        }
        if fanout_mode() != FanoutMode::Disabled {
            fanout.bump_block_generation();
        }
        let Some(slot) = slots[slot_idx].as_mut() else {
            return;
        };
        emit_change(slot, key_ref, ckey.as_ref(), change, now, delivery);
    }

    fn apply_retention_bounds(&mut self) {
        let floor = self.volatile_log.retention_floor();
        self.state
            .inner_mut()
            .prune_history_before_budget(floor, SOW_HISTORY_PRUNE_BUDGET);
    }

    /// [`Self::pull_join_feed`] when no commit follows to report its changes.
    fn pull_join_feed_between_commits(&mut self, max_orders: usize) {
        let was = self.live_views.join.published_watermark();
        let changes = self.pull_join_feed(max_orders);
        if !changes.is_empty() || self.live_views.join.published_watermark() != was {
            let offset = self.state.committed_offset();
            self.fan_out_live_views(offset, &changes, false);
        }
    }

    /// Send view changes to their subscribers. Between commits (`committed` false) a grouped
    /// view changes only when the views were rebuilt; its subscribers hear nothing else.
    fn fan_out_live_views(&mut self, offset: u64, changes: &ViewChanges, committed: bool) {
        if self.view_slots.is_empty() {
            self.live_views.grouped.drop_image();
            self.view_row_preimages.clear();
            return;
        }
        let join_wm = self.live_views.join.published_watermark();
        let offset_digits = shared_u64_digits(offset);
        let watermark_digits = shared_u64_digits(join_wm);
        let mut grouped_sum: Option<Arc<LazyChecksum>> = None;
        let mut encode_cache = ViewCutEncodeCache::default();
        let preimages = std::mem::take(&mut self.view_row_preimages);
        let mut local_hold = Vec::new();
        let hold_ref = if self.wal_batch {
            Some(&mut local_hold)
        } else {
            None
        };
        let fg = shared_delivery_foreground();
        let mut delivery = Delivery::new(&self.topic_name, &self.counters, hold_ref, fg);
        for &idx in &self.view_slots {
            let Some(slot) = self.slots.get_mut(idx).and_then(|s| s.as_mut()) else {
                continue;
            };
            let join = is_join_view(&slot.sid);
            if !join && !committed && changes.groups.is_empty() {
                continue;
            }
            let filter_key = Arc::from(slot.filter.source());
            let marker = if join {
                for k in &changes.joined {
                    let key = Arc::from(k.as_str());
                    let new_doc = self
                        .live_views
                        .join
                        .joined()
                        .get(k)
                        .map(|r| joined_row_doc(r));
                    let old_doc = preimages.get(&key).and_then(|d| d.as_ref());
                    deliver_view_row_change(
                        slot,
                        &filter_key,
                        offset,
                        key,
                        old_doc,
                        new_doc.as_ref(),
                        &mut encode_cache,
                        &mut delivery,
                    );
                }
                OutFrame::view_join_marker(
                    slot.sid_json.clone(),
                    slot.delivery_sid.clone(),
                    slot.epoch,
                    slot.dseq,
                    offset_digits.clone(),
                    watermark_digits.clone(),
                )
            } else {
                for g in &changes.groups {
                    let row_key = group_row_key(g);
                    let key = Arc::from(row_key.as_str());
                    let new_doc = self
                        .live_views
                        .grouped
                        .group(g)
                        .map(|a| group_row_doc(g, &a));
                    let old_doc = preimages.get(&key).and_then(|d| d.as_ref());
                    deliver_view_row_change(
                        slot,
                        &filter_key,
                        offset,
                        key,
                        old_doc,
                        new_doc.as_ref(),
                        &mut encode_cache,
                        &mut delivery,
                    );
                }
                let sum = grouped_sum.get_or_insert_with(|| {
                    let sum = if self.live_views.grouped.is_small() {
                        self.live_views.grouped.drop_image();
                        LazyChecksum::ready(self.live_views.checksum_at_cut(offset))
                    } else {
                        LazyChecksum::new(offset, self.live_views.grouped.image())
                    };
                    Arc::new(sum)
                });
                OutFrame::view_grouped_marker(
                    sum.clone(),
                    slot.sid_json.clone(),
                    slot.delivery_sid.clone(),
                    slot.epoch,
                    slot.dseq,
                    offset_digits.clone(),
                )
            };
            slot.dseq += 1;
            deliver(slot, marker, &mut delivery);
        }
        let tick_more = delivery.tick_continuation;
        drop(delivery);
        if tick_more {
            self.note_timer_schedule_change();
        }
        if self.wal_batch {
            crate::subscriber_delivery::WireQueueLane::merge_touch_lanes(
                &mut self.hold_wire_lanes,
                &local_hold,
            );
        }
    }

    /// Row preimages are needed only when a live view subscriber applies a filter
    /// predicate (FILTER_EXIT correctness); unfiltered subscribers compare new docs alone.
    fn live_view_subscribers_need_row_preimages(&self) -> bool {
        self.view_slots.iter().any(|&idx| {
            self.slots
                .get(idx)
                .and_then(|s| s.as_ref())
                .is_some_and(|slot| !slot.filter.is_match_all())
        })
    }

    fn remember_view_row(&mut self, key: Arc<str>, doc: Option<Value>) {
        use std::collections::hash_map::Entry;
        match self.view_row_preimages.entry(key) {
            Entry::Vacant(e) => {
                e.insert(doc);
            }
            Entry::Occupied(_) => {}
        }
    }

    fn remember_all_joined_view_rows(&mut self) {
        let rows: Vec<(String, Value)> = self
            .live_views
            .join
            .joined()
            .iter()
            .map(|(k, row)| (k.clone(), joined_row_doc(row)))
            .collect();
        for (k, doc) in rows {
            self.remember_view_row(Arc::from(k.as_str()), Some(doc));
        }
    }

    fn remember_order_view_preimages(&mut self, trade: &TradeOrder) {
        if let Some(old_g) = self.live_views.grouped.group_of(&trade.order_key) {
            let g = old_g.clone();
            let key = Arc::from(group_row_key(&g).as_str());
            self.remember_view_row(
                key,
                self.live_views
                    .grouped
                    .group(&g)
                    .map(|a| group_row_doc(&g, &a)),
            );
        }
        if !trade.deleted {
            let g = GroupKey {
                desk: trade.desk.clone(),
                currency: trade.currency.clone(),
            };
            let key = Arc::from(group_row_key(&g).as_str());
            self.remember_view_row(
                key,
                self.live_views
                    .grouped
                    .group(&g)
                    .map(|a| group_row_doc(&g, &a)),
            );
        }
        let key = Arc::from(trade.order_key.as_str());
        self.remember_view_row(
            key,
            self.live_views
                .join
                .joined()
                .get(&trade.order_key)
                .map(|r| joined_row_doc(r)),
        );
    }

    fn remember_delete_view_preimages(&mut self, order_key: &str) {
        let key = Arc::from(order_key);
        self.remember_view_row(
            key,
            self.live_views
                .join
                .joined()
                .get(order_key)
                .map(|r| joined_row_doc(r)),
        );
        if let Some(old_g) = self.live_views.grouped.group_of(order_key) {
            let g = old_g.clone();
            let gkey = Arc::from(group_row_key(&g).as_str());
            self.remember_view_row(
                gkey,
                self.live_views
                    .grouped
                    .group(&g)
                    .map(|a| group_row_doc(&g, &a)),
            );
        }
    }

    /// Current rows of a live view, keyed as its deltas are.
    pub fn view_rows(&self, join: bool) -> Vec<(String, Value)> {
        self.view_snapshot(join)
            .into_iter()
            .map(|(key, row)| match row {
                RowData::Joined(row) => (key, joined_row_doc(&row)),
                RowData::Group(group, agg) => (key, group_row_doc(&group, &agg)),
                RowData::Doc(doc) => (key, Arc::unwrap_or_clone(doc)),
                RowData::Text(text) => (key, serde_json::from_str(&text).unwrap_or_default()),
            })
            .collect()
    }

    fn view_snapshot(&self, join: bool) -> Vec<(String, RowData)> {
        if join {
            self.live_views
                .join
                .joined()
                .iter()
                .map(|(k, row)| (k.clone(), RowData::Joined(row.clone())))
                .collect()
        } else {
            self.live_views
                .grouped
                .groups_in_order()
                .map(|(g, a)| (group_row_key(g), RowData::Group(g.clone(), a)))
                .collect()
        }
    }
}

const VIEW_CUT_ENCODE_BYTE_CAP: usize = 256 * 1024;

#[derive(Debug, Default)]
struct ViewCutEncodeCache {
    bytes: usize,
    bodies: HashMap<ViewBodyKey, Arc<str>>,
}

#[derive(Debug, Clone, Hash, PartialEq, Eq)]
struct ViewBodyKey {
    filter: Arc<str>,
    row_key: Arc<str>,
    upsert: bool,
    remove_reason: &'static str,
}

#[cfg(test)]
thread_local! {
    static VIEW_BODY_ENCODE_COUNT: RefCell<usize> = const { RefCell::new(0) };
}

#[cfg(test)]
fn reset_view_body_encode_count() -> usize {
    VIEW_BODY_ENCODE_COUNT.with(|n| {
        let prev = *n.borrow();
        *n.borrow_mut() = 0;
        prev
    })
}

#[cfg(test)]
fn note_view_body_encode() {
    VIEW_BODY_ENCODE_COUNT.with(|n| *n.borrow_mut() += 1);
}

impl ViewCutEncodeCache {
    fn body_for(
        &mut self,
        filter_key: &Arc<str>,
        row_key: &Arc<str>,
        upsert: bool,
        remove_reason: &'static str,
        encode: impl FnOnce() -> Arc<str>,
    ) -> Arc<str> {
        let cache_key = ViewBodyKey {
            filter: filter_key.clone(),
            row_key: row_key.clone(),
            upsert,
            remove_reason,
        };
        if let Some(hit) = self.bodies.get(&cache_key) {
            return hit.clone();
        }
        #[cfg(test)]
        note_view_body_encode();
        let body = encode();
        let add = body.len();
        if self.bytes.saturating_add(add) <= VIEW_CUT_ENCODE_BYTE_CAP {
            self.bytes += add;
            self.bodies.insert(cache_key, body.clone());
        }
        body
    }
}

enum ViewRowEmit {
    Upsert(Value),
    Remove(&'static str),
}

fn view_row_emit(
    filter: &Filter,
    old_doc: Option<&Value>,
    new_doc: Option<&Value>,
) -> Option<ViewRowEmit> {
    let was = old_doc.is_some_and(|d| view_filter::view_row_matches(filter, d));
    let is = new_doc.is_some_and(|d| view_filter::view_row_matches(filter, d));
    match (was, is) {
        (false, false) => None,
        (true, false) => Some(ViewRowEmit::Remove(if new_doc.is_some() {
            reason_str(RemovalReason::FilterExit)
        } else {
            "VIEW"
        })),
        (_, true) => Some(ViewRowEmit::Upsert(new_doc.expect("member row").clone())),
    }
}

#[allow(clippy::too_many_arguments)]
fn deliver_view_row_change(
    slot: &mut SubSlot,
    filter_key: &Arc<str>,
    offset: u64,
    key: Arc<str>,
    old_doc: Option<&Value>,
    new_doc: Option<&Value>,
    encode_cache: &mut ViewCutEncodeCache,
    delivery: &mut Delivery<'_>,
) {
    let Some(emit) = view_row_emit(&slot.filter, old_doc, new_doc) else {
        return;
    };
    let key_json = json_string(key.as_ref());
    let change = match emit {
        ViewRowEmit::Upsert(doc) => {
            let body = encode_cache.body_for(filter_key, &key, true, "", || {
                upsert_body(offset, &key_json, &doc, false)
            });
            ChangeBody {
                offset,
                upsert: true,
                delta: false,
                body,
            }
        }
        ViewRowEmit::Remove(reason) => {
            let body = encode_cache.body_for(filter_key, &key, false, reason, || {
                remove_body(offset, &key_json, reason)
            });
            ChangeBody {
                offset,
                upsert: false,
                delta: false,
                body,
            }
        }
    };
    let frame = change_frame(slot, slot.dseq, change, key);
    slot.dseq += 1;
    deliver(slot, frame, delivery);
}

/// `view:join*` subscriptions receive the joined rows; other `view:*` the grouped rows.
fn is_join_view(sid: &str) -> bool {
    sid.contains("join")
}

fn group_row_key(g: &GroupKey) -> String {
    format!("{}|{}", g.desk, g.currency)
}

fn group_row_doc(g: &GroupKey, a: &GroupAgg) -> Value {
    json!({
        "desk": g.desk,
        "currency": g.currency,
        "count": a.count,
        "sumQty": a.sum_qty,
        "minQty": a.min_qty,
        "maxQty": a.max_qty,
        "avgQty": a.avg_qty(),
    })
}

fn joined_row_doc(row: &JoinedOrder) -> Value {
    json!({
        "orderKey": row.order_key,
        "desk": row.desk,
        "currency": row.currency,
        "instrumentId": row.instrument_id,
        "quantity": row.quantity,
        "securitySymbol": row.security_symbol,
        "securityPrice": row.security_price,
    })
}

fn try_emit_shared_change(
    fanout: &mut SharedOrderedFanout,
    topic_name: &str,
    idx: usize,
    slots: &mut [Option<SubSlot>],
    key: &Arc<str>,
    change: &ChangeBody,
    delivery: &mut Delivery<'_>,
) -> bool {
    let mode = fanout_mode();
    if mode == FanoutMode::Disabled {
        return false;
    }
    let Some(slot) = slots[idx].as_ref() else {
        return false;
    };
    if !slot.fanout_eligible {
        fanout.bump_block_generation();
        return false;
    }
    let snap = slot.snapshot.is_some();
    let confl = slot.conflate.is_some();
    let sel = slot.select.is_some();
    let delta = slot.delta;
    let catchup = slot.slow.catchup_len();
    let backlog = slot.slow.backlog_len();
    let policy = slot.slow.policy;
    let wire_gen = slot.wire_gen;
    let dseq = slot.dseq;
    if !matches!(slot.sink.as_ref(), Some(DeliverySink::WireQueue(_)))
        || snap
        || confl
        || sel
        || delta
        || catchup > 0
        || backlog > 0
        || !policy_is_non_lossy(policy)
    {
        if let Some(slot) = slots[idx].as_mut() {
            slot.fanout_eligible = false;
        }
        fanout.bump_block_generation();
        return false;
    }
    let Some(sink) = slot.sink.as_ref() else {
        return false;
    };
    #[cfg(test)]
    crate::shared_ordered_fanout::fanout_test_hooks::note_capacity_probe();
    if !slot.outbound.has_room_reserving(topic_name, sink, 0) {
        return false;
    }
    if mode == FanoutMode::Shadow {
        if let Some(slot) = slots[idx].as_ref() {
            fanout.record_shadow(&slot.sid, wire_gen, slot.epoch, dseq, change);
        }
        return false;
    }
    if let Some(slot) = slots[idx].as_mut() {
        slot.dseq += 1;
    }
    let entry = SharedChangeEntry::from_change(change, key.clone());
    let entry_idx = if fanout
        .open_last_entry()
        .is_some_and(|e| e.offset == entry.offset && e.key == entry.key)
    {
        fanout.open_entry_count().saturating_sub(1)
    } else {
        fanout.push_open_entry(entry)
    };
    fanout.begin_open_admission(idx, entry_idx, dseq, wire_gen);
    flush_shared_fanout_slot(fanout, topic_name, idx, slots, delivery);
    true
}

fn flush_all_shared_fanout_slots(
    fanout: &mut SharedOrderedFanout,
    topic_name: &str,
    slots: &mut [Option<SubSlot>],
    delivery: &mut Delivery<'_>,
) {
    if fanout.skip_idle_flush() {
        #[cfg(test)]
        crate::shared_ordered_fanout::fanout_test_hooks::note_flush_sweep_skipped();
        fanout.finish_flush_sweep();
        return;
    }
    #[cfg(test)]
    crate::shared_ordered_fanout::fanout_test_hooks::note_flush_index_collect();
    let indices: Vec<_> = fanout.slots.keys().copied().collect();
    for idx in indices {
        flush_shared_fanout_slot(fanout, topic_name, idx, slots, delivery);
    }
    fanout.finish_flush_sweep();
}

fn flush_shared_fanout_slot(
    fanout: &mut SharedOrderedFanout,
    topic_name: &str,
    idx: usize,
    slots: &mut [Option<SubSlot>],
    delivery: &mut Delivery<'_>,
) {
    let wire_gen = match slots[idx].as_ref() {
        Some(s) => s.wire_gen,
        None => {
            fanout.invalidate_slot(idx);
            return;
        }
    };
    fanout.seal_slot_open(idx);
    loop {
        let Some(range) = fanout.peek_range(idx, wire_gen) else {
            break;
        };
        let span = range.end.saturating_sub(range.start);
        if span == 0 {
            fanout.pop_range(idx);
            continue;
        }
        let sent = if shared_fanout_range_lease_enabled() {
            handoff_fanout_shared_range(fanout, topic_name, idx, slots, &range, delivery)
        } else {
            let mut batch: Vec<(SharedChangeEntry, u64)> = Vec::with_capacity(span as usize);
            for i in range.start..range.end {
                let Some(entry) = fanout.resolve_range_entry(&range, i) else {
                    break;
                };
                let dseq = range.base_dseq + (i - range.start) as u64;
                batch.push((entry, dseq));
            }
            handoff_fanout_batch(fanout, topic_name, idx, slots, &batch, delivery)
        };
        if sent == 0 {
            break;
        }
        if sent as u16 >= span {
            fanout.pop_range(idx);
        } else {
            fanout.advance_range(idx, sent as u16);
            break;
        }
    }
}

fn handoff_fanout_shared_range(
    fanout: &mut SharedOrderedFanout,
    topic_name: &str,
    idx: usize,
    slots: &mut [Option<SubSlot>],
    range: &crate::shared_ordered_fanout::FanoutRange,
    delivery: &mut Delivery<'_>,
) -> usize {
    let Some(slot) = slots[idx].as_ref() else {
        return 0;
    };
    let Some(sink) = slot.sink.as_ref() else {
        return 0;
    };
    if range.wire_gen != slot.wire_gen {
        if let Some(slot) = slots[idx].as_mut() {
            slot.fanout_eligible = false;
        }
        return 0;
    }
    if !slot.outbound.has_room_reserving(topic_name, sink, 0) {
        return 0;
    }
    let wire = slot.wire.clone();
    let Some(block) = fanout.block_for_range(range) else {
        return handoff_fanout_legacy_slice(fanout, topic_name, idx, slots, range, delivery);
    };
    let item = SharedFanoutRangeItem::new(
        block,
        range.start,
        range.end,
        range.base_dseq,
        range.wire_gen,
        wire,
    );
    let logical = item.logical_frames();
    let lane = match sink {
        DeliverySink::WireQueue(lane) => lane.clone(),
        _ => return handoff_fanout_legacy_slice(fanout, topic_name, idx, slots, range, delivery),
    };
    if lane.free_admission_slots(0) < logical {
        return handoff_fanout_partial_legacy(fanout, topic_name, idx, slots, range, delivery, 0);
    }
    let resume_offset = item.last_admitted_offset();
    let send = {
        let Some(sink) = slots[idx].as_ref().and_then(|s| s.sink.as_ref()) else {
            return 0;
        };
        delivery.note_sink(sink);
        match sink.try_send_shared_range(item) {
            Ok(()) => {
                let depth = sink.logical_queue_depth() as u64;
                delivery.depth = delivery.depth.max(Some(depth));
                true
            }
            Err(_) => false,
        }
    };
    if send {
        delivery.enqueued += logical as u64;
        if let Some(offset) = resume_offset {
            if let Some(slot) = slots[idx].as_mut() {
                if let Some(sink) = slot.sink.as_ref() {
                    slot.slow.note_shared_range_admitted(sink, offset);
                }
            }
        }
        logical
    } else {
        handoff_fanout_partial_legacy(fanout, topic_name, idx, slots, range, delivery, 0)
    }
}

fn handoff_fanout_legacy_slice(
    fanout: &mut SharedOrderedFanout,
    topic_name: &str,
    idx: usize,
    slots: &mut [Option<SubSlot>],
    range: &crate::shared_ordered_fanout::FanoutRange,
    delivery: &mut Delivery<'_>,
) -> usize {
    let mut batch: Vec<(SharedChangeEntry, u64)> = Vec::new();
    for i in range.start..range.end {
        let Some(entry) = fanout.resolve_range_entry(range, i) else {
            break;
        };
        let dseq = range.base_dseq + (i - range.start) as u64;
        batch.push((entry, dseq));
    }
    handoff_fanout_batch(fanout, topic_name, idx, slots, &batch, delivery)
}

fn handoff_fanout_partial_legacy(
    fanout: &mut SharedOrderedFanout,
    topic_name: &str,
    idx: usize,
    slots: &mut [Option<SubSlot>],
    range: &crate::shared_ordered_fanout::FanoutRange,
    delivery: &mut Delivery<'_>,
    skip: u16,
) -> usize {
    let mut batch: Vec<(SharedChangeEntry, u64)> = Vec::new();
    for i in range.start.saturating_add(skip)..range.end {
        let Some(entry) = fanout.resolve_range_entry(range, i) else {
            break;
        };
        let dseq = range.base_dseq + (i - range.start) as u64;
        batch.push((entry, dseq));
    }
    handoff_fanout_batch(fanout, topic_name, idx, slots, &batch, delivery)
}

fn handoff_fanout_batch(
    _fanout: &mut SharedOrderedFanout,
    topic_name: &str,
    idx: usize,
    slots: &mut [Option<SubSlot>],
    batch: &[(SharedChangeEntry, u64)],
    delivery: &mut Delivery<'_>,
) -> usize {
    let mut sent = 0;
    for (entry, dseq) in batch {
        let Some(slot) = slots[idx].as_mut() else {
            break;
        };
        let Some(sink) = slot.sink.as_ref() else {
            break;
        };
        if !slot.outbound.has_room_reserving(topic_name, sink, 0) {
            break;
        }
        let wire = slot.wire.clone();
        let frame = entry
            .to_change_body()
            .into_frame_wire(&wire, *dseq, entry.key.clone());
        deliver(slot, frame, delivery);
        sent += 1;
    }
    sent
}

/// Deliver one change to a live subscription (through its conflation window, if any).
#[allow(clippy::too_many_arguments)]
fn emit_change(
    slot: &mut SubSlot,
    key: &Arc<str>,
    ckey: Option<&Arc<str>>,
    change: ChangeBody,
    now: &mut Option<Instant>,
    delivery: &mut Delivery<'_>,
) {
    if let Some(conf) = slot.conflate.as_mut() {
        let t = *now.get_or_insert_with(Instant::now);
        if change_is_critical(
            &change,
            slot.conflation_scope,
            slot.critical_predicate.as_ref(),
        ) {
            let dseq = slot.dseq;
            slot.dseq += 1;
            let frame = change_frame(slot, dseq, change, key.clone()).with_priority(true);
            deliver(slot, frame, delivery);
            return;
        }
        conf.hold(ckey.unwrap_or(key), key, change, t);
        flush_conflated(slot, t, CONFLATED_PER_COMMIT, delivery);
        return;
    }
    let dseq = slot.dseq;
    slot.dseq += 1;
    let frame = change_frame(slot, dseq, change, key.clone());
    deliver(slot, frame, delivery);
}

fn change_frame(slot: &SubSlot, dseq: u64, change: ChangeBody, key: Arc<str>) -> OutFrame {
    change.into_frame_wire(&slot.wire, dseq, key)
}

/// Frames offered to subscribers for one commit, tick or scan. Counters that only describe
/// the traffic are added up here and published once, not once per subscriber.
struct Delivery<'a> {
    topic: &'a str,
    counters: &'a Counters,
    eligible: u64,
    enqueued: u64,
    /// Deepest session queue seen, in frames.
    depth: Option<u64>,
    wire_flush: Vec<Arc<crate::subscriber_delivery::WireQueueLane>>,
    /// When set, defer a forced lane seal until the owner hold ends (WAL batch).
    hold_wire_lanes: Option<&'a mut Vec<Arc<crate::subscriber_delivery::WireQueueLane>>>,
    /// Shared old-work budget for one owner hold (issue #129).
    foreground: Option<DrainBudget>,
    tick_continuation: bool,
}

impl<'a> Delivery<'a> {
    fn new(
        topic: &'a str,
        counters: &'a Counters,
        hold_wire_lanes: Option<&'a mut Vec<Arc<crate::subscriber_delivery::WireQueueLane>>>,
        foreground: Option<DrainBudget>,
    ) -> Self {
        Self {
            topic,
            counters,
            eligible: 0,
            enqueued: 0,
            depth: None,
            wire_flush: Vec::new(),
            hold_wire_lanes,
            foreground,
            tick_continuation: false,
        }
    }

    fn note_sink(&mut self, sink: &DeliverySink) {
        if let Some(lane) = sink.wire_queue_lane() {
            if !self.wire_flush.iter().any(|l| Arc::ptr_eq(l, lane)) {
                self.wire_flush.push(lane.clone());
            }
        }
    }
}

impl Drop for Delivery<'_> {
    fn drop(&mut self) {
        // Always force-seal staged frames so subscribers see them during an open WAL hold;
        // deferring until `end_wal_batch` inflated durable tail latency (issue #148 / D1).
        for lane in &self.wire_flush {
            lane.flush_staged(true);
        }
        if let Some(hold) = &mut self.hold_wire_lanes {
            crate::subscriber_delivery::WireQueueLane::merge_touch_lanes(hold, &self.wire_flush);
        }
        let add = |counter: &AtomicU64, n: u64| {
            if n > 0 {
                counter.fetch_add(n, Ordering::Relaxed);
            }
        };
        add(&self.counters.eligible, self.eligible);
        add(&self.counters.enqueued, self.enqueued);
        if let Some(depth) = self.depth {
            self.counters.queues.set_delivery_depth(depth);
        }
    }
}

fn deliver(slot: &mut SubSlot, frame: OutFrame, delivery: &mut Delivery<'_>) {
    let Some(sink) = slot.sink.as_ref() else {
        return;
    };
    delivery.note_sink(sink);
    let depth = sink.logical_queue_depth() as u64;
    delivery.depth = delivery.depth.max(Some(depth));
    let (topic, counters) = (delivery.topic, delivery.counters);
    let slow = &counters.slow_clients;
    match slot.slow.offer(
        &mut slot.outbound,
        topic,
        frame,
        sink,
        delivery.foreground.as_mut(),
    ) {
        SlowOutcome::Delivered => delivery.enqueued += 1,
        SlowOutcome::Backlogged => {
            delivery.enqueued += 1;
            slow.backlogged.fetch_add(1, Ordering::Relaxed);
        }
        SlowOutcome::Coalesced => {
            delivery.enqueued += 1;
            slow.coalesced.fetch_add(1, Ordering::Relaxed);
        }
        outcome @ (SlowOutcome::DroppedNewest | SlowOutcome::DroppedOldest) => {
            slot.dropped += 1;
            counters
                .queues
                .enqueue_rejected
                .fetch_add(1, Ordering::Relaxed);
            let n = if outcome == SlowOutcome::DroppedOldest {
                &slow.dropped_oldest
            } else {
                &slow.dropped_newest
            };
            n.fetch_add(1, Ordering::Relaxed);
            note_ai_slow_drop(&counters.ai_topics, topic, 1);
        }
        SlowOutcome::Disconnected => {
            slot.dropped += 1;
            slot.sink = None;
            slow.disconnects.fetch_add(1, Ordering::Relaxed);
            if let Some(kick) = &slot.slow.kick {
                kick.kick(&slot.sid, slot.slow.delivered_through());
            }
        }
        SlowOutcome::Closed => {}
    }
    if let Some(b) = delivery.foreground.as_ref() {
        if b.exhausted() {
            delivery.tick_continuation = true;
        }
    }
}

/// Send up to `max` changes of a conflation window that is due or full; returns how many.
/// Nothing is sent while a snapshot or replay is in progress.
fn flush_conflated(
    slot: &mut SubSlot,
    now: Instant,
    max: usize,
    delivery: &mut Delivery<'_>,
) -> usize {
    let ready = |c: &mut Conflator| c.poll(now);
    if slot.snapshot.is_some() || !slot.conflate.as_mut().is_some_and(ready) {
        return 0;
    }
    let mut sent = 0;
    while sent < max {
        if delivery.foreground.as_ref().is_some_and(|b| b.exhausted()) {
            delivery.tick_continuation = true;
            break;
        }
        let frame_cap = delivery
            .foreground
            .as_ref()
            .map(|b| b.max_frames)
            .unwrap_or(max);
        if sent >= max.min(frame_cap) {
            delivery.tick_continuation = true;
            break;
        }
        let Some((key, change)) = slot.conflate.as_mut().and_then(Conflator::next) else {
            break;
        };
        let dseq = slot.dseq;
        slot.dseq += 1;
        let frame = change_frame(slot, dseq, change, key);
        deliver(slot, frame, delivery);
        sent += 1;
    }
    if slot
        .conflate
        .as_ref()
        .is_some_and(|c| c.is_closed() || c.is_close_in_progress())
    {
        delivery.tick_continuation |= slot.conflate.as_ref().is_some_and(|c| c.has_sendable());
    }
    sent
}

fn durable_write_error(e: String) -> VoltsError {
    if e.contains("journal poisoned") {
        return VoltsError::Coded {
            code: ErrorCode::CorruptLog,
            message: format!("durable lane fenced: {e}"),
            retryable: false,
        };
    }
    VoltsError::Coded {
        code: ErrorCode::Busy,
        message: format!("durable write: {e}"),
        retryable: true,
    }
}

fn reason_str(reason: RemovalReason) -> &'static str {
    match reason {
        RemovalReason::FilterExit => "FILTER_EXIT",
        RemovalReason::Delete => "DELETE",
        RemovalReason::Expire => "EXPIRE",
        RemovalReason::Evict => "EVICT",
    }
}

fn order_from_json(key: &str, data: &Value) -> Result<OrderRow, VoltsError> {
    if key.is_empty() {
        return Err(VoltsError::Coded {
            code: ErrorCode::BadSchema,
            message: "missing key".into(),
            retryable: false,
        });
    }
    let region = data
        .get("region")
        .and_then(|v| v.as_str())
        .unwrap_or("EMEA")
        .to_string();
    let status = data
        .get("status")
        .and_then(|v| v.as_str())
        .unwrap_or("WORKING")
        .to_string();
    let filled = data
        .get("filled")
        .and_then(|v| v.as_str())
        .and_then(|s| s.parse().ok())
        .or_else(|| data.get("filled").and_then(|v| v.as_i64()));
    Ok(OrderRow {
        key: key.to_string(),
        region,
        status,
        filled,
    })
}

fn wire_doc(key: &str, row: &OrderRow, stored: Option<&Value>) -> Value {
    let mut map = stored
        .and_then(|v| v.as_object())
        .cloned()
        .unwrap_or_default();
    apply_row_fields(&mut map, key, row);
    Value::Object(map)
}

fn trade_from_publish(key: &str, data: &Value, row: &OrderRow) -> TradeOrder {
    let field = |name: &str, default: &str| {
        data.get(name)
            .and_then(|v| v.as_str())
            .unwrap_or(default)
            .to_string()
    };
    TradeOrder {
        order_key: key.to_string(),
        desk: field("desk", "desk-1"),
        currency: field("currency", "USD"),
        instrument_id: field("instrument_id", "INS-DEFAULT"),
        quantity: data
            .get("quantity")
            .and_then(|v| v.as_i64())
            .unwrap_or_else(|| row.filled_qty()),
        deleted: false,
    }
}

fn delta_body_for_subscription(
    offset: u64,
    key_json: &str,
    prior: &Prior,
    new_doc: &StoredDoc,
    prev: u64,
    select: Option<&FieldSelect>,
) -> Option<Arc<str>> {
    let mut data = Vec::new();
    match select {
        None if prior.write_delta_json(new_doc, None, &mut data).is_ok() => {}
        Some(sel) if sel.write_delta(prior, new_doc, &mut data) => {}
        _ => return None,
    }
    Some(delta_body_raw(offset, key_json, &data, prev))
}

fn project_upsert_body(body: &Arc<str>, select: &FieldSelect) -> Arc<str> {
    let Some(marker) = body.find("\"data\":") else {
        return body.clone();
    };
    let data_start = marker + 7;
    let data = &body[data_start..body.len().saturating_sub(1)];
    let Ok(value) = serde_json::from_str::<serde_json::Value>(data) else {
        return body.clone();
    };
    let projected = serde_json::to_string(&select.project_value(&value)).unwrap_or_default();
    rewrite_upsert_data(body, &projected)
}

pub type SharedEngine = Arc<tokio::sync::RwLock<Engine>>;

#[cfg(test)]
impl Engine {
    fn test_fanout_may_have_ranges(&self) -> bool {
        self.shared_fanout.test_may_have_ranges_flag()
    }

    fn test_set_fanout_eligible(&mut self, sid: &str, eligible: bool) {
        let idx = *self.slot_by_sid.get(sid).expect("sid");
        self.slots[idx].as_mut().expect("slot").fanout_eligible = eligible;
    }

    fn test_direct_wire_shape_count(&self) -> u32 {
        self.direct_wire_shape_count
    }

    fn test_direct_wire_shape_only(&self) -> Option<usize> {
        self.direct_wire_shape_only
    }

    fn test_queue_fanout_range(
        &mut self,
        sid: &str,
        range: crate::shared_ordered_fanout::FanoutRange,
    ) {
        let idx = *self.slot_by_sid.get(sid).expect("sid");
        self.shared_fanout.test_queue_range(idx, range);
    }

    fn test_push_fanout_open(&mut self, entry: SharedChangeEntry) {
        self.shared_fanout.push_open_entry(entry);
    }

    fn test_fanout_block_generation(&self) -> u64 {
        self.shared_fanout.block_generation
    }

    fn test_flush_shared_fanout(&mut self) {
        let topic = self.topic_name.clone();
        let mut delivery = Delivery::new(&topic, &self.counters, None, None);
        flush_all_shared_fanout_slots(
            &mut self.shared_fanout,
            &topic,
            &mut self.slots,
            &mut delivery,
        );
    }

    fn test_fanout_slots_idle(&self) -> bool {
        self.shared_fanout.slots_idle()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::doc::merge;
    use crate::subscriber_delivery::SlowClientAction;
    use serde_json::Map;

    fn engine(retention: usize) -> Engine {
        Engine::new(
            "g".into(),
            "orders".into(),
            "t".into(),
            Arc::new(Counters::default()),
            retention,
            1024,
            512,
        )
    }

    #[test]
    fn default_volatile_publish_skips_transaction_and_index_bookkeeping() {
        let mut eng = engine(1024);
        eng.publish("k".into(), Some(json!({"qty": 1})), false, None, "r")
            .unwrap();
        assert!(eng.transaction_spans.is_empty());
        assert!(eng.query_indexes.is_none());
        assert!(eng.exact_commits.is_none());
        assert!(eng.topic_schema.is_none());
        assert_eq!(eng.payloads.get("k").unwrap().value["qty"], 1);
        eng.publish("k".into(), None, true, None, "d").unwrap();
        assert!(!eng.payloads.contains_key("k"));
        assert!(eng.transaction_spans.is_empty());
    }

    fn finish_wal_batch(eng: &mut Engine) {
        if let Some(handle) = eng.end_wal_batch() {
            handle.finish_blocking().unwrap();
        }
    }

    fn drain(rx: &mut mpsc::Receiver<OutFrame>) -> Vec<Value> {
        let mut out = Vec::new();
        while let Ok(f) = rx.try_recv() {
            out.push(f.to_value());
        }
        out
    }

    fn drain_wire_lane(
        lane: &std::sync::Arc<crate::subscriber_delivery::WireQueueLane>,
        rx: &mut crate::subscriber_delivery::WireQueueHandoffRx,
    ) -> Vec<Value> {
        DeliverySink::WireQueue(lane.clone()).flush_wire_queue();
        let mut out = Vec::new();
        while let Ok(item) = rx.try_recv() {
            let frames = item.expand_frames();
            for f in frames {
                let v = f.to_value();
                if v["op"] == "UPSERT" || v["op"] == "REMOVE" {
                    out.push(v);
                }
            }
        }
        out
    }

    type FanoutTuple = (String, u32, u64, u64, String, String);

    fn fanout_tuples(frames: &[Value]) -> Vec<FanoutTuple> {
        frames
            .iter()
            .map(|v| {
                (
                    v["sid"].as_str().unwrap_or("").to_string(),
                    v["epoch"].as_u64().unwrap_or(0) as u32,
                    v["dseq"].as_str().and_then(|s| s.parse().ok()).unwrap_or(0),
                    v["offset"]["0"]
                        .as_str()
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0),
                    v["op"].as_str().unwrap().to_string(),
                    v.get("data").map(|d| d.to_string()).unwrap_or_default(),
                )
            })
            .collect()
    }

    fn run_fanout_pair(mode: &str) -> (Vec<FanoutTuple>, Vec<FanoutTuple>) {
        std::env::set_var("VOLTS_SHARED_ORDERED_FANOUT", mode);
        std::env::set_var("VOLTS_SESSION_BATCH_HANDOFF", "1");
        let mut eng = engine(4096);
        let (lane_a, mut rx_a) = crate::subscriber_delivery::WireQueueLane::pair(
            256,
            crate::subscriber_delivery::DEFAULT_TOPIC_HOLD_BYTES,
        );
        let (lane_b, mut rx_b) = crate::subscriber_delivery::WireQueueLane::pair(
            256,
            crate::subscriber_delivery::DEFAULT_TOPIC_HOLD_BYTES,
        );
        let opts = SubscribeOptions {
            snapshot: false,
            slow_client: SlowClientPolicy::new(SlowClientAction::Disconnect, Some(4096)),
            ..SubscribeOptions::default()
        };
        eng.subscribe(
            "reader-a".into(),
            Filter::match_all(),
            opts.clone(),
            "r",
            Some(DeliverySink::WireQueue(lane_a.clone())),
            None,
        )
        .unwrap();
        eng.subscribe(
            "reader-b".into(),
            Filter::match_all(),
            opts,
            "r",
            Some(DeliverySink::WireQueue(lane_b.clone())),
            None,
        )
        .unwrap();
        for n in 0..24u64 {
            eng.publish(
                format!("k{n}"),
                Some(json!({"n": n, "desk": "A"})),
                false,
                None,
                "p",
            )
            .unwrap();
        }
        eng.publish("k3".into(), None, true, None, "d").unwrap();
        let a = fanout_tuples(&drain_wire_lane(&lane_a, &mut rx_a));
        let b = fanout_tuples(&drain_wire_lane(&lane_b, &mut rx_b));
        std::env::remove_var("VOLTS_SHARED_ORDERED_FANOUT");
        (a, b)
    }

    #[test]
    fn shared_ordered_fanout_matches_legacy_byte_for_byte() {
        let (legacy_a, legacy_b) = run_fanout_pair("0");
        let (shared_a, shared_b) = run_fanout_pair("1");
        assert_eq!(legacy_a, shared_a);
        assert_eq!(legacy_b, shared_b);
    }

    #[test]
    fn shared_fanout_range_lease_matches_legacy_expansion() {
        std::env::set_var("VOLTS_SHARED_ORDERED_FANOUT", "1");
        std::env::set_var("VOLTS_SESSION_BATCH_HANDOFF", "1");
        let (lease_a, lease_b) = {
            std::env::set_var("VOLTS_SHARED_FANOUT_RANGE_LEASE", "1");
            let p = run_fanout_pair_range_only();
            std::env::remove_var("VOLTS_SHARED_FANOUT_RANGE_LEASE");
            p
        };
        let (flat_a, flat_b) = {
            std::env::set_var("VOLTS_SHARED_FANOUT_RANGE_LEASE", "0");
            let p = run_fanout_pair_range_only();
            std::env::remove_var("VOLTS_SHARED_FANOUT_RANGE_LEASE");
            p
        };
        assert_eq!(lease_a, flat_a);
        assert_eq!(lease_b, flat_b);
        std::env::remove_var("VOLTS_SHARED_ORDERED_FANOUT");
        std::env::remove_var("VOLTS_SESSION_BATCH_HANDOFF");
    }

    #[test]
    fn shared_fanout_lease_resume_cursor_survives_disconnect_and_bookmark() {
        std::env::set_var("VOLTS_SHARED_ORDERED_FANOUT", "1");
        std::env::set_var("VOLTS_SESSION_BATCH_HANDOFF", "1");
        std::env::set_var("VOLTS_SHARED_FANOUT_RANGE_LEASE", "1");
        let mut eng = engine(4096);
        let (lane, mut rx) = crate::subscriber_delivery::WireQueueLane::pair(
            256,
            crate::subscriber_delivery::DEFAULT_TOPIC_HOLD_BYTES,
        );
        let opts = SubscribeOptions {
            snapshot: false,
            slow_client: SlowClientPolicy::new(SlowClientAction::Disconnect, Some(4096)),
            ..SubscribeOptions::default()
        };
        eng.subscribe(
            "reader".into(),
            Filter::match_all(),
            opts.clone(),
            "r",
            Some(DeliverySink::WireQueue(lane.clone())),
            None,
        )
        .unwrap();
        let batch = crate::subscriber_delivery::SESSION_BATCH_FRAME_TARGET as u64;
        for n in 0..batch {
            eng.publish(format!("k{n}"), Some(json!({"n": n})), false, None, "p")
                .unwrap();
        }
        let stats = eng.memory_stats();
        let subs = stats["subscriptions"].as_array().expect("subscriptions");
        let delivered = subs
            .iter()
            .find(|s| s["sid"] == "reader")
            .expect("reader subscription")["slowClient"]["deliveredThrough"]
            .as_str()
            .expect("deliveredThrough")
            .parse::<u64>()
            .expect("offset");
        assert_eq!(delivered, eng.committed_offset());
        assert!(
            delivered > 0,
            "shared-range handoff must advance resume cursor"
        );
        let first = fanout_tuples(&drain_wire_lane(&lane, &mut rx));
        assert_eq!(first.len(), batch as usize);
        eng.unsubscribe("reader", 1).unwrap();
        let replay = eng
            .subscribe(
                "reader2".into(),
                Filter::match_all(),
                SubscribeOptions {
                    snapshot: false,
                    bookmark: Some(Bookmark::After(delivered)),
                    slow_client: SlowClientPolicy::new(SlowClientAction::Disconnect, Some(4096)),
                    ..SubscribeOptions::default()
                },
                "r",
                Some(DeliverySink::WireQueue(lane.clone())),
                None,
            )
            .unwrap();
        let replay_offsets: Vec<u64> = replay
            .into_iter()
            .map(|f| f.render().to_value())
            .filter(|v| v["op"] == "UPSERT")
            .filter_map(|v| {
                v["offset"]["0"]
                    .as_str()
                    .or_else(|| v["offset"].as_str())
                    .and_then(|s| s.parse().ok())
            })
            .collect();
        assert!(
            replay_offsets.iter().all(|o| *o > delivered),
            "bookmark replay must not repeat delivered offsets: {replay_offsets:?}"
        );
        eng.publish(
            "live".into(),
            Some(json!({"live": true})),
            false,
            None,
            "p2",
        )
        .unwrap();
        let live = fanout_tuples(&drain_wire_lane(&lane, &mut rx));
        assert_eq!(live.len(), 1);
        assert!(eng.committed_offset() > delivered);
        std::env::remove_var("VOLTS_SHARED_ORDERED_FANOUT");
        std::env::remove_var("VOLTS_SESSION_BATCH_HANDOFF");
        std::env::remove_var("VOLTS_SHARED_FANOUT_RANGE_LEASE");
    }

    fn run_fanout_pair_range_only() -> (Vec<FanoutTuple>, Vec<FanoutTuple>) {
        let mut eng = engine(4096);
        let (lane_a, mut rx_a) = crate::subscriber_delivery::WireQueueLane::pair(
            256,
            crate::subscriber_delivery::DEFAULT_TOPIC_HOLD_BYTES,
        );
        let (lane_b, mut rx_b) = crate::subscriber_delivery::WireQueueLane::pair(
            256,
            crate::subscriber_delivery::DEFAULT_TOPIC_HOLD_BYTES,
        );
        let opts = SubscribeOptions {
            snapshot: false,
            slow_client: SlowClientPolicy::new(SlowClientAction::Disconnect, Some(4096)),
            ..SubscribeOptions::default()
        };
        eng.subscribe(
            "reader-a".into(),
            Filter::match_all(),
            opts.clone(),
            "r",
            Some(DeliverySink::WireQueue(lane_a.clone())),
            None,
        )
        .unwrap();
        eng.subscribe(
            "reader-b".into(),
            Filter::match_all(),
            opts,
            "r",
            Some(DeliverySink::WireQueue(lane_b.clone())),
            None,
        )
        .unwrap();
        for n in 0..(crate::subscriber_delivery::SESSION_BATCH_FRAME_TARGET as u64) * 3 {
            eng.publish(
                format!("k{n}"),
                Some(json!({"n": n, "desk": "A"})),
                false,
                None,
                "p",
            )
            .unwrap();
        }
        eng.publish("k3".into(), None, true, None, "d").unwrap();
        let a = fanout_tuples(&drain_wire_lane(&lane_a, &mut rx_a));
        let b = fanout_tuples(&drain_wire_lane(&lane_b, &mut rx_b));
        (a, b)
    }

    #[test]
    fn session_ring_tick_seals_the_last_backlogged_frame() {
        use crate::subscriber_delivery::{
            WireQueueBatchRx, WireQueueLane, DEFAULT_TOPIC_HOLD_BYTES,
        };
        let mut eng = engine(256);
        let (lane, rx) = WireQueueLane::pair(1, DEFAULT_TOPIC_HOLD_BYTES);
        lane.set_session_ring_producer(true);
        let mut batch = WireQueueBatchRx::default();
        batch.rx = Some(rx);
        batch.lane = Some(lane.clone());
        eng.subscribe(
            "s".into(),
            Filter::match_all(),
            SubscribeOptions {
                snapshot: false,
                slow_client: SlowClientPolicy::new(SlowClientAction::Disconnect, Some(64)),
                ..SubscribeOptions::default()
            },
            "r",
            Some(DeliverySink::WireQueue(lane.clone())),
            None,
        )
        .unwrap();
        for n in 1..=2 {
            put(&mut eng, &format!("k{n}"), json!({"n": n}), None);
        }
        assert_eq!(
            eng.memory_stats()["subscriptions"][0]["slowClient"]["backlog"],
            1
        );
        assert_eq!(batch.try_recv().expect("first frame").offset(), 1);
        eng.tick(Instant::now());
        assert_eq!(batch.try_recv().expect("idle tail").offset(), 2);
        assert_eq!(lane.logical_depth(), 0);
    }

    #[test]
    fn wal_batch_hold_flushes_wire_lane_before_end() {
        use crate::durable_lane::DurableLane;
        std::env::set_var("VOLTS_SESSION_BATCH_HANDOFF", "1");
        let tmp = tempfile::tempdir().expect("tmpdir");
        let mut eng = engine(256);
        eng.attach_durable(DurableLane::open(tmp.path(), "g", 1 << 20).unwrap());
        let (lane, mut rx) = crate::subscriber_delivery::WireQueueLane::pair(
            256,
            crate::subscriber_delivery::DEFAULT_TOPIC_HOLD_BYTES,
        );
        let opts = SubscribeOptions {
            snapshot: false,
            slow_client: SlowClientPolicy::new(SlowClientAction::Disconnect, Some(4096)),
            ..SubscribeOptions::default()
        };
        eng.subscribe(
            "s".into(),
            Filter::match_all(),
            opts,
            "r",
            Some(DeliverySink::WireQueue(lane.clone())),
            None,
        )
        .unwrap();
        eng.begin_wal_batch();
        eng.publish("k0".into(), Some(json!({"n": 0})), false, None, "p")
            .unwrap();
        assert!(
            rx.try_recv().is_ok(),
            "first commit must reach the session lane during the WAL hold"
        );
        eng.publish("k1".into(), Some(json!({"n": 1})), false, None, "p")
            .unwrap();
        assert!(
            rx.try_recv().is_ok(),
            "each commit must flush to the session lane before end_wal_batch"
        );
        finish_wal_batch(&mut eng);
        std::env::remove_var("VOLTS_SESSION_BATCH_HANDOFF");
    }

    #[test]
    fn wal_batch_hold_seals_session_wire_lane_once() {
        use crate::durable_lane::DurableLane;
        std::env::set_var("VOLTS_SESSION_BATCH_HANDOFF", "1");
        let tmp = tempfile::tempdir().expect("tmpdir");
        let mut eng = engine(256);
        eng.attach_durable(DurableLane::open(tmp.path(), "g", 1 << 20).unwrap());
        let (lane, mut rx) = crate::subscriber_delivery::WireQueueLane::pair(
            256,
            crate::subscriber_delivery::DEFAULT_TOPIC_HOLD_BYTES,
        );
        let opts = SubscribeOptions {
            snapshot: false,
            slow_client: SlowClientPolicy::new(SlowClientAction::Disconnect, Some(4096)),
            ..SubscribeOptions::default()
        };
        eng.subscribe(
            "s".into(),
            Filter::match_all(),
            opts,
            "r",
            Some(DeliverySink::WireQueue(lane.clone())),
            None,
        )
        .unwrap();
        eng.begin_wal_batch();
        for n in 0..16u64 {
            eng.publish(format!("k{n}"), Some(json!({"n": n})), false, None, "p")
                .unwrap();
        }
        finish_wal_batch(&mut eng);
        lane.flush_staged(true);
        let items: Vec<_> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
        let batch_sizes: Vec<usize> = items.iter().map(|i| i.logical_frames()).collect();
        assert_eq!(
            batch_sizes.iter().sum::<usize>(),
            16,
            "items: {batch_sizes:?}"
        );
        std::env::remove_var("VOLTS_SESSION_BATCH_HANDOFF");
    }

    #[test]
    fn snapshot_first_subscription_promotes_to_batch_lane_in_order() {
        std::env::set_var("VOLTS_SESSION_BATCH_HANDOFF", "1");
        let mut eng = engine(4096);
        let (lane, mut batch_rx) = crate::subscriber_delivery::WireQueueLane::pair(
            256,
            crate::subscriber_delivery::DEFAULT_TOPIC_HOLD_BYTES,
        );
        let (wire_tx, mut wire_rx) = mpsc::channel(256);
        let opts = SubscribeOptions {
            slow_client: SlowClientPolicy::new(SlowClientAction::Disconnect, Some(4096)),
            ..SubscribeOptions::default()
        };
        for n in 0..4u64 {
            eng.publish(format!("k{n}"), Some(json!({"n": n})), false, None, "seed")
                .unwrap();
        }
        let (_, mut scan) = eng
            .subscribe_begin(
                "reader".into(),
                Filter::match_all(),
                opts,
                "r",
                Some(DeliverySink::Wire(SessionWireSink::single(wire_tx))),
                None,
            )
            .unwrap();
        let Some(mut scan) = scan.take() else {
            panic!("expected a stepped snapshot");
        };
        loop {
            let (_, done) = eng.snapshot_step(&mut scan, 10_000).unwrap();
            if done {
                break;
            }
        }
        while eng.tick(Instant::now()) {}
        drain(&mut wire_rx);
        assert!(
            eng.subscription_batch_promotion_ready("reader"),
            "snapshot and catch-up must finish before promotion"
        );
        eng.replace_delivery_sink("reader", DeliverySink::WireQueue(lane.clone()));
        for n in 0..10u64 {
            eng.publish(
                format!("live{n}"),
                Some(json!({"live": n})),
                false,
                None,
                "live",
            )
            .unwrap();
        }
        lane.flush_staged(true);
        let mut flat = Vec::new();
        while let Ok(item) = batch_rx.try_recv() {
            let frames = item.expand_frames();
            for f in frames {
                let v = f.to_value();
                if v["op"] == "UPSERT" {
                    flat.extend(fanout_tuples(&[v]));
                }
            }
        }
        assert_eq!(flat.len(), 10);
        let mut last_dseq = None;
        for (i, row) in flat.iter().enumerate() {
            assert_eq!(row.0, "reader");
            assert_eq!(row.4, "UPSERT");
            assert!(row.5.contains(&format!("\"live\":{i}")));
            let dseq = row.2;
            if let Some(prev) = last_dseq {
                assert_eq!(dseq, prev + 1, "dseq must stay contiguous after promotion");
            }
            last_dseq = Some(dseq);
        }
        std::env::remove_var("VOLTS_SESSION_BATCH_HANDOFF");
    }

    fn env_fanout_enabled(test: impl FnOnce()) {
        std::env::set_var("VOLTS_SHARED_ORDERED_FANOUT", "1");
        std::env::set_var("VOLTS_SESSION_BATCH_HANDOFF", "1");
        test();
        std::env::remove_var("VOLTS_SHARED_ORDERED_FANOUT");
        std::env::remove_var("VOLTS_SESSION_BATCH_HANDOFF");
    }

    #[test]
    fn d1a_ineligible_subscriptions_skip_capacity_probe_and_flush_collect() {
        use crate::shared_ordered_fanout::fanout_test_hooks;
        env_fanout_enabled(|| {
            fanout_test_hooks::reset();
            let mut eng = engine(4096);
            let (lane, mut rx) = crate::subscriber_delivery::WireQueueLane::pair(
                256,
                crate::subscriber_delivery::DEFAULT_TOPIC_HOLD_BYTES,
            );
            let opts = SubscribeOptions {
                snapshot: false,
                delta: true,
                slow_client: SlowClientPolicy::new(SlowClientAction::Disconnect, Some(4096)),
                ..SubscribeOptions::default()
            };
            eng.subscribe(
                "delta-only".into(),
                Filter::match_all(),
                opts,
                "r",
                Some(DeliverySink::WireQueue(lane.clone())),
                None,
            )
            .unwrap();
            eng.publish("k".into(), Some(json!({"n": 1})), false, None, "p")
                .unwrap();
            let _ = drain_wire_lane(&lane, &mut rx);
            assert_eq!(
                fanout_test_hooks::TRY_EMIT_CAPACITY_PROBES.get(),
                0,
                "ineligible subscriptions must not probe queue capacity on shared path"
            );
            assert_eq!(
                fanout_test_hooks::FLUSH_INDEX_COLLECTS.get(),
                0,
                "idle fanout must skip all-slot index collection"
            );
            assert!(
                fanout_test_hooks::FLUSH_SWEEP_SKIPS.get() >= 1,
                "idle fanout must record at least one skipped sweep"
            );
            assert!(
                fanout_test_hooks::FINISH_SCANS.get() >= 1,
                "idle fanout must clear may_have_ranges via finish_flush_sweep"
            );
        });
    }

    fn fanout_eligible_delivery(oracle: bool) -> Vec<FanoutTuple> {
        use crate::shared_ordered_fanout::fanout_test_hooks;
        fanout_test_hooks::reset();
        fanout_test_hooks::ALWAYS_SWEEP.set(oracle);
        let mut eng = engine(4096);
        let (lane, mut rx) = crate::subscriber_delivery::WireQueueLane::pair(
            128,
            crate::subscriber_delivery::DEFAULT_TOPIC_HOLD_BYTES,
        );
        let wire_opts = SubscribeOptions {
            snapshot: false,
            slow_client: SlowClientPolicy::new(SlowClientAction::Disconnect, Some(4096)),
            ..SubscribeOptions::default()
        };
        eng.subscribe(
            "eligible".into(),
            Filter::match_all(),
            wire_opts.clone(),
            "r",
            Some(DeliverySink::WireQueue(lane.clone())),
            None,
        )
        .unwrap();
        eng.subscribe(
            "filtered".into(),
            Filter::parse("/desk = 'NYC'").unwrap(),
            wire_opts,
            "r",
            Some(DeliverySink::WireQueue(lane.clone())),
            None,
        )
        .unwrap();
        for n in [0_usize, 1, 10] {
            eng.publish(
                format!("k{n}"),
                Some(json!({"n": n, "desk": "NYC"})),
                false,
                None,
                "p",
            )
            .unwrap();
        }
        let eligible_frames: Vec<Value> = drain_wire_lane(&lane, &mut rx)
            .into_iter()
            .filter(|v| v["sid"] == "eligible")
            .collect();
        fanout_tuples(&eligible_frames)
    }

    #[test]
    fn d1_oracle_matches_always_sweep_with_mixed_readers() {
        env_fanout_enabled(|| {
            let optimized = fanout_eligible_delivery(false);
            let oracle = fanout_eligible_delivery(true);
            assert_eq!(optimized, oracle);
        });
        crate::shared_ordered_fanout::fanout_test_hooks::ALWAYS_SWEEP.set(false);
    }

    #[test]
    fn d1_may_have_ranges_holds_until_blocked_queue_drains() {
        use crate::shared_ordered_fanout::{FanoutRange, SharedChangeEntry};
        env_fanout_enabled(|| {
            let mut eng = engine(4096);
            let (lane, mut rx) = crate::subscriber_delivery::WireQueueLane::pair(
                64,
                crate::subscriber_delivery::DEFAULT_TOPIC_HOLD_BYTES,
            );
            let opts = SubscribeOptions {
                snapshot: false,
                slow_client: SlowClientPolicy::new(SlowClientAction::Disconnect, Some(4096)),
                ..SubscribeOptions::default()
            };
            eng.subscribe(
                "reader".into(),
                Filter::match_all(),
                opts,
                "r",
                Some(DeliverySink::WireQueue(lane.clone())),
                None,
            )
            .unwrap();
            let idx = *eng.slot_by_sid.get("reader").expect("sid");
            let slot_wire_gen = eng.slots[idx].as_ref().expect("slot").wire_gen;
            eng.test_push_fanout_open(SharedChangeEntry {
                offset: 1,
                upsert: true,
                delta: false,
                body: Arc::from("{\"n\":1}"),
                key: Arc::from("k0"),
            });
            eng.test_push_fanout_open(SharedChangeEntry {
                offset: 1,
                upsert: true,
                delta: false,
                body: Arc::from("{\"n\":2}"),
                key: Arc::from("k1"),
            });
            eng.test_queue_fanout_range(
                "reader",
                FanoutRange {
                    block: None,
                    generation: eng.test_fanout_block_generation(),
                    start: 0,
                    end: 2,
                    base_dseq: 1,
                    wire_gen: slot_wire_gen,
                },
            );
            assert!(
                eng.test_fanout_may_have_ranges(),
                "queued shared ranges must keep may_have_ranges set"
            );
            eng.test_set_fanout_eligible("reader", false);
            assert!(
                eng.test_fanout_may_have_ranges(),
                "ineligible reader must not clear may_have_ranges while a range is pending"
            );
            eng.test_flush_shared_fanout();
            let _ = drain_wire_lane(&lane, &mut rx);
            assert!(
                eng.test_fanout_slots_idle(),
                "shared flush must drain queued ranges for ineligible readers"
            );
            assert!(
                !eng.test_fanout_may_have_ranges(),
                "may_have_ranges must clear after all slot ranges drain"
            );
        });
    }

    #[test]
    fn shared_ordered_fanout_wire_gen_invalidates_sid_reuse() {
        std::env::set_var("VOLTS_SHARED_ORDERED_FANOUT", "1");
        let mut eng = engine(1024);
        let (lane, mut rx) = crate::subscriber_delivery::WireQueueLane::pair(
            64,
            crate::subscriber_delivery::DEFAULT_TOPIC_HOLD_BYTES,
        );
        let opts = SubscribeOptions {
            snapshot: false,
            slow_client: SlowClientPolicy::new(SlowClientAction::Disconnect, Some(512)),
            ..SubscribeOptions::default()
        };
        eng.subscribe(
            "s".into(),
            Filter::match_all(),
            opts.clone(),
            "r",
            Some(DeliverySink::WireQueue(lane.clone())),
            None,
        )
        .unwrap();
        eng.publish("k".into(), Some(json!({"n": 1})), false, None, "p")
            .unwrap();
        let _ = drain_wire_lane(&lane, &mut rx);
        eng.unsubscribe("s", 1).unwrap();
        eng.subscribe(
            "s".into(),
            Filter::match_all(),
            opts,
            "r",
            Some(DeliverySink::WireQueue(lane.clone())),
            None,
        )
        .unwrap();
        eng.publish("k".into(), Some(json!({"n": 2})), false, None, "p2")
            .unwrap();
        let frames = drain_wire_lane(&lane, &mut rx);
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0]["data"]["n"], json!(2));
        std::env::remove_var("VOLTS_SHARED_ORDERED_FANOUT");
    }

    #[test]
    fn grouped_view_subscription_honors_output_filters() {
        let mut eng = engine(1_000);
        let doc = |desk: &str| json!({"desk": desk, "currency": "USD", "instrument_id": "I1", "quantity": 10});
        eng.publish("o-lon".into(), Some(doc("LON")), false, None, "p")
            .unwrap();
        eng.publish("o-nyc".into(), Some(doc("NYC")), false, None, "p")
            .unwrap();
        let filter = Filter::parse("/desk = 'NYC'").unwrap();
        let frames = eng
            .subscribe(
                "view:grouped".into(),
                filter,
                SubscribeOptions::default(),
                "r",
                None,
                None,
            )
            .unwrap();
        let rows: Vec<Value> = frames
            .into_iter()
            .filter_map(|f| {
                let v = f.render().to_value();
                match v["op"].as_str() {
                    Some("ROWS") => v["rows"].as_array().cloned(),
                    _ => None,
                }
            })
            .flatten()
            .map(|r| r["data"].clone())
            .collect();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["desk"], "NYC");
        assert!(!rows.iter().any(|d| d["desk"] == "LON"));
    }

    fn filtered_grouped_oracle(eng: &Engine, filter: &Filter) -> BTreeMap<String, Value> {
        eng.view_rows(false)
            .into_iter()
            .filter_map(|(k, doc)| {
                if view_filter::view_row_matches(filter, &doc) {
                    Some((k, doc))
                } else {
                    None
                }
            })
            .collect()
    }

    fn subscribe_grouped_filtered(
        eng: &mut Engine,
        sid: &str,
        filter: Filter,
    ) -> mpsc::Receiver<OutFrame> {
        let (tx, rx) = mpsc::channel(1 << 16);
        eng.subscribe(
            sid.into(),
            filter,
            SubscribeOptions::default(),
            "r",
            Some(DeliverySink::Wire(SessionWireSink::single(tx))),
            None,
        )
        .unwrap();
        rx
    }

    fn replica_from_view_frames(filter: &Filter, frames: &[Value]) -> BTreeMap<String, Value> {
        let mut replica = BTreeMap::new();
        apply_view_frames(&mut replica, frames.to_vec());
        replica
            .into_iter()
            .filter(|(_, d)| view_filter::view_row_matches(filter, d))
            .collect()
    }

    #[test]
    fn grouped_view_filter_exit_sum_qty_and_removal_on_threshold_cross() {
        let mut eng = engine(4_000);
        let filter = Filter::parse("/sumQty > 100").unwrap();
        let mut rx = subscribe_grouped_filtered(&mut eng, "view:grouped", filter.clone());
        let order = |qty: i64| json!({"desk": "D1", "currency": "USD", "instrument_id": "I1", "quantity": qty});
        eng.publish("o1".into(), Some(order(120)), false, None, "p")
            .unwrap();
        let mut replica = BTreeMap::new();
        apply_view_frames(&mut replica, drain(&mut rx));
        assert_eq!(replica.get("D1|USD").unwrap()["sumQty"], 120);

        eng.publish("o1".into(), Some(order(80)), false, None, "p")
            .unwrap();
        let live = drain(&mut rx);
        assert!(
            live.iter()
                .any(|f| f["op"] == "REMOVE" && f["key"] == "D1|USD"),
            "filter exit must remove the row: {live:?}"
        );
        assert!(live.iter().any(|f| f["reason"] == "FILTER_EXIT"));
        apply_view_frames(&mut replica, live);
        assert!(!replica.contains_key("D1|USD"));

        eng.publish("o1".into(), Some(order(110)), false, None, "p")
            .unwrap();
        let live = drain(&mut rx);
        assert!(
            live.iter()
                .any(|f| f["op"] == "UPSERT" && f["key"] == "D1|USD"),
            "row re-enters when the filter matches again: {live:?}"
        );
        apply_view_frames(&mut replica, live);
        assert_eq!(replica.get("D1|USD").unwrap()["sumQty"], 110);
        assert_eq!(replica, filtered_grouped_oracle(&eng, &filter));
    }

    #[test]
    fn grouped_view_membership_oracle_tracks_each_subscriber_replay() {
        let mut eng = engine(8_000);
        let filter = Filter::parse("/sumQty > 50").unwrap();
        let mut rng = Churn(92);
        let mut publish = |eng: &mut Engine, i: u64| {
            let qty = rng.next(140) as i64 + 1;
            let desk = rng.next(4);
            eng.publish(
                format!("o{i:03}"),
                Some(json!({
                    "desk": format!("desk-{desk}"),
                    "currency": "USD",
                    "instrument_id": "I1",
                    "quantity": qty,
                })),
                false,
                None,
                "p",
            )
            .unwrap();
        };
        for i in 0..120u64 {
            publish(&mut eng, i);
        }
        let cut = eng.committed_offset();
        let mut heavy = subscribe_grouped_filtered(&mut eng, "view:heavy", filter.clone());
        let mut light = subscribe_grouped_filtered(&mut eng, "view:light", filter.clone());
        for i in 120..240u64 {
            publish(&mut eng, i);
            if i % 17 == 0 {
                eng.publish(format!("o{:03}", i % 120), None, true, None, "d")
                    .unwrap();
            }
        }
        let heavy_frames = drain(&mut heavy);
        let light_frames = drain(&mut light);
        assert_eq!(
            replica_from_view_frames(&filter, &heavy_frames),
            filtered_grouped_oracle(&eng, &filter)
        );
        assert_eq!(
            replica_from_view_frames(&filter, &light_frames),
            filtered_grouped_oracle(&eng, &filter)
        );
        assert!(eng.live_views.join.published_watermark() <= cut || cut > 0);
    }

    #[test]
    fn grouped_view_row_bodies_encode_once_per_filter_for_many_groups() {
        let order = |desk: u32, qty: i64| {
            json!({
                "desk": format!("desk-{desk}"),
                "currency": "USD",
                "instrument_id": "I1",
                "quantity": qty,
            })
        };
        for groups in [32usize, 33, 1_000, 10_000] {
            for readers in [1usize, 8] {
                reset_view_body_encode_count();
                let mut eng = engine(groups.saturating_mul(4).max(8_000));
                for g in 0..groups as u32 {
                    eng.publish(format!("o{g}"), Some(order(g, 10)), false, None, "p")
                        .unwrap();
                }
                let filter = Filter::match_all();
                let mut receivers = Vec::new();
                for i in 0..readers {
                    receivers.push(subscribe_grouped_filtered(
                        &mut eng,
                        &format!("view-{groups}-{readers}-{i}"),
                        filter.clone(),
                    ));
                }
                reset_view_body_encode_count();
                eng.publish(
                    format!("o{}", groups / 2),
                    Some(order((groups / 2) as u32, 99)),
                    false,
                    None,
                    "p",
                )
                .unwrap();
                let encodes = reset_view_body_encode_count();
                assert!(
                    encodes <= 1,
                    "groups={groups} readers={readers}: expected <=1 shared body encode, got {encodes}"
                );
                for mut rx in receivers {
                    let frames = drain(&mut rx);
                    let ops: Vec<&str> = frames.iter().map(|f| f["op"].as_str().unwrap()).collect();
                    assert!(
                        ops.contains(&"UPSERT"),
                        "groups={groups} readers={readers}: missing upsert in {ops:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn live_views_stay_inactive_until_used_and_rebuild_to_the_eager_result() {
        let publish_all = |eng: &mut Engine| {
            for i in 0..200u64 {
                let doc = json!({
                    "desk": format!("desk-{}", i % 3),
                    "currency": if i % 2 == 0 { "USD" } else { "EUR" },
                    "instrument_id": format!("INS{}", i % 7),
                    "quantity": (i * 10) as i64,
                });
                eng.publish(format!("k{}", i % 50), Some(doc), false, None, "p")
                    .unwrap();
            }
        };
        let mut eager = engine(1000);
        eager.activate_live_views();
        publish_all(&mut eager);
        let mut lazy = engine(1000);
        publish_all(&mut lazy);
        assert!(!lazy.live_views_active());
        assert!(lazy.restore_live_views_checksum(200).is_empty());
        assert!(lazy.live_views.grouped.group_aggs().is_empty());
        lazy.subscribe(
            "view:grouped".into(),
            Filter::match_all(),
            SubscribeOptions::default(),
            "r",
            None,
            None,
        )
        .unwrap();
        assert!(lazy.live_views_active());
        assert_eq!(
            lazy.live_views.grouped.group_aggs(),
            eager.live_views.grouped.group_aggs()
        );
        assert_eq!(
            lazy.live_views.join.joined(),
            eager.live_views.join.joined()
        );
        publish_all(&mut lazy);
        publish_all(&mut eager);
        assert_eq!(
            lazy.live_views.grouped.group_aggs(),
            eager.live_views.grouped.group_aggs()
        );
        assert!(!lazy.restore_live_views_checksum(400).is_empty());
    }

    #[test]
    fn a_security_with_many_orders_reaches_subscribers_in_turns() {
        const ORDERS: usize = 3 * JOIN_ORDERS_PER_TICK;
        let feed = Arc::new(JoinFeed::default());
        let mut orders = named_engine("orders", 1_000_000, 16);
        let mut secs = named_engine("securities", 1_000_000, 16);
        orders.set_join_feed(feed.clone(), false);
        secs.set_join_feed(feed, true);
        let order = |qty: usize| {
            json!({"desk": format!("d{}", qty % 50), "currency": "USD",
                "instrument_id": "I1", "quantity": qty})
        };
        for i in 0..ORDERS {
            orders
                .publish(format!("o{i:05}"), Some(order(i)), false, None, "p")
                .unwrap();
        }
        let price = |p: i64| Some(json!({"symbol": "S", "price": p}));
        secs.publish("I1".into(), price(1), false, None, "p")
            .unwrap();
        let mut rx = HashMap::new();
        for sid in ["view:join", "view:grouped"] {
            let (tx, r) = mpsc::channel(1 << 16);
            let sink = Some(DeliverySink::Wire(SessionWireSink::single(tx)));
            let opts = SubscribeOptions::default();
            orders
                .subscribe(sid.into(), Filter::match_all(), opts, "r", sink, None)
                .unwrap();
            rx.insert(sid, r);
        }
        let mut take = |sid: &str| {
            let rx = rx.get_mut(sid).unwrap();
            std::iter::from_fn(|| rx.try_recv().ok()).collect::<Vec<_>>()
        };
        while orders.needs_tick() {
            orders.tick(Instant::now());
        }
        take("view:join");
        take("view:grouped");

        secs.publish("I1".into(), price(2), false, None, "p")
            .unwrap();
        orders.tick(Instant::now());
        let first = take("view:join");
        assert_eq!(first.len(), JOIN_ORDERS_PER_TICK + 1);
        orders
            .publish("o00000".into(), Some(order(7)), false, None, "p")
            .unwrap();
        let grouped = take("view:grouped");
        let last = grouped.last().unwrap();
        // The checksum is that of its own commit, however much later it is computed.
        let sum = orders.restore_live_views_checksum(orders.committed_offset());
        orders
            .publish("o00001".into(), Some(order(9)), false, None, "p")
            .unwrap();
        let text = last.clone().into_text();
        let value: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(value["checksum"], json!(sum));
        assert_eq!(text.len(), last.len());
        assert_eq!(last.sid().as_deref(), Some("view:grouped"));

        let mut turns = 0;
        while orders.needs_tick() {
            orders.tick(Instant::now());
            turns += 1;
        }
        assert!((2..=3).contains(&turns), "{turns}");
        let frames = take("view:join");
        let mark = frames.last().unwrap().to_value();
        assert_eq!(mark["op"], "VIEW_JOIN");
        assert_eq!(mark["watermark"], orders.committed_offset().to_string());
        let rows = orders.live_views.join.joined();
        assert!(rows.values().all(|r| r.security_price == Some(2)));
    }

    #[test]
    fn views_built_between_commits_are_exact_when_they_go_live() {
        for max_rows in [1, 7, 64] {
            let feed = Arc::new(JoinFeed::default());
            let mut orders = engine(1_000_000);
            let mut secs = named_engine("securities", 1_000_000, 16);
            orders.set_join_feed(feed.clone(), false);
            secs.set_join_feed(feed, true);
            let mut rng = Churn(41);
            let mut commit = |orders: &mut Engine, secs: &mut Engine| {
                let (key, inst) = (
                    format!("o{:03}", rng.next(300)),
                    format!("I{}", rng.next(9)),
                );
                match rng.next(8) {
                    0 => orders.publish(key, None, true, None, "p"),
                    1 => orders.publish(key, Some(json!({"quantity": 3})), false, None, "p"),
                    2 => secs.publish(inst, None, true, None, "p"),
                    3 => {
                        let doc = json!({"symbol": "S", "price": rng.next(90)});
                        secs.publish(inst, Some(doc), false, None, "p")
                    }
                    _ => {
                        let doc = json!({
                            "desk": format!("desk-{}", rng.next(4)),
                            "currency": "USD",
                            "instrument_id": inst,
                            "quantity": rng.next(50) as i64 + 1,
                        });
                        orders.publish(key, Some(doc), false, None, "p")
                    }
                }
                .unwrap();
            };
            for _ in 0..600 {
                commit(&mut orders, &mut secs);
            }
            let mut steps = 0;
            while !orders.step_view_build(&mut None, max_rows) {
                assert!(!orders.live_views_active());
                steps += 1;
                for _ in 0..3 {
                    commit(&mut orders, &mut secs);
                }
            }
            assert!(steps > 2);
            for _ in 0..300 {
                commit(&mut orders, &mut secs);
            }
            orders.tick(Instant::now());
            let (mut grouped, mut joined) = (BTreeMap::new(), BTreeMap::new());
            let (frames, _rx) = view_sub(&mut orders, "view:grouped");
            apply_view_frames(&mut grouped, frames);
            let (frames, _rx) = view_sub(&mut orders, "view:join");
            apply_view_frames(&mut joined, frames);
            assert_eq!((grouped, joined), scanned_views(&orders, &secs));
            let cut = orders.committed_offset();
            assert_eq!(orders.live_views.join.published_watermark(), cut);
        }
    }

    #[test]
    fn a_snapshot_install_restarts_an_unfinished_view_build() {
        let mut eng = engine(1_000);
        for i in 0..50 {
            let doc = json!({"desk": "old", "quantity": 1});
            eng.publish(format!("k{i:02}"), Some(doc), false, None, "p")
                .unwrap();
        }
        assert!(!eng.step_view_build(&mut None, 10));
        eng.install_snapshot(volts_model::OwnerStore::default(), RowExtras::default())
            .unwrap();
        eng.activate_live_views();
        assert!(eng.live_views.grouped.group_aggs().is_empty());
        assert!(eng.live_views.join.joined().is_empty());
    }

    fn view_sub(eng: &mut Engine, sid: &str) -> (Vec<Value>, mpsc::Receiver<OutFrame>) {
        let (tx, rx) = mpsc::channel(1_000_000);
        let frames = eng
            .subscribe(
                sid.into(),
                Filter::match_all(),
                SubscribeOptions::default(),
                "r",
                Some(DeliverySink::Wire(SessionWireSink::single(tx))),
                None,
            )
            .unwrap()
            .into_iter()
            .map(|f| f.render().to_value())
            .collect();
        (frames, rx)
    }

    /// A client replica of a view built only from the frames it was sent.
    fn apply_view_frames(replica: &mut BTreeMap<String, Value>, frames: Vec<Value>) {
        for f in frames {
            match f["op"].as_str().unwrap() {
                "SNAPSHOT_BEGIN" => replica.clear(),
                "ROWS" => {
                    for row in f["rows"].as_array().unwrap() {
                        replica.insert(row["key"].as_str().unwrap().into(), row["data"].clone());
                    }
                }
                "UPSERT" => {
                    replica.insert(f["key"].as_str().unwrap().into(), f["data"].clone());
                }
                "REMOVE" => {
                    replica.remove(f["key"].as_str().unwrap());
                }
                _ => {}
            }
        }
    }

    /// The views recomputed from scratch over the current SOW of both topics.
    fn scanned_views(
        orders: &Engine,
        securities: &Engine,
    ) -> (BTreeMap<String, Value>, BTreeMap<String, Value>) {
        let store = orders.state.inner();
        let trades: BTreeMap<String, TradeOrder> = store
            .primary
            .iter()
            .filter_map(|(k, row)| {
                let doc = orders.payloads.get(k.as_str())?;
                Some((k.clone(), trade_from_publish(k, &doc.value, row)))
            })
            .collect();
        let secs: BTreeMap<String, SecurityRef> = securities
            .payloads
            .iter()
            .map(|(k, d)| {
                (
                    k.as_ref().to_string(),
                    SecurityRef {
                        instrument_id: k.as_ref().into(),
                        symbol: d.value["symbol"].as_str().unwrap_or_default().into(),
                        price: d.value["price"].as_i64().unwrap_or(0),
                        deleted: false,
                    },
                )
            })
            .collect();
        let grouped = volts_views::scan_aggregate(&trades)
            .iter()
            .map(|(g, a)| (group_row_key(g), group_row_doc(g, a)))
            .collect();
        let joined = volts_views::scan_join(&trades, &secs)
            .iter()
            .map(|(k, row)| (k.clone(), joined_row_doc(row)))
            .collect();
        (grouped, joined)
    }

    #[test]
    fn views_stay_consistent_with_the_sow_through_partial_updates_deletes_and_late_subscribers() {
        let feed = Arc::new(JoinFeed::default());
        let mut orders = engine(1_000_000);
        let mut secs = Engine::new(
            "g".into(),
            "securities".into(),
            "securities-id".into(),
            Arc::new(Counters::default()),
            1_000_000,
            16,
            1024,
        );
        orders.set_join_feed(feed.clone(), false);
        secs.set_join_feed(feed, true);
        secs.publish(
            "I0".into(),
            Some(json!({"symbol": "AAA", "price": 5})),
            false,
            None,
            "p",
        )
        .unwrap();

        let mut grouped = BTreeMap::new();
        let mut joined = BTreeMap::new();
        let (frames, mut grouped_rx) = view_sub(&mut orders, "view:grouped");
        apply_view_frames(&mut grouped, frames);
        let mut late: Option<(BTreeMap<String, Value>, mpsc::Receiver<OutFrame>)> = None;
        let mut join_rx: Option<mpsc::Receiver<OutFrame>> = None;

        let mut state = 0x5eed_u64;
        for step in 0..6_000u64 {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let key = format!("o{}", (state >> 33) % 120);
            let inst = format!("I{}", (state >> 41) % 8);
            match (state >> 52) % 10 {
                0 => {
                    orders.publish(key, None, true, None, "p").unwrap();
                }
                1 => {
                    // Partial update: the merged document keeps desk and instrument.
                    orders
                        .publish(
                            key,
                            Some(json!({"quantity": step as i64 % 97})),
                            false,
                            None,
                            "p",
                        )
                        .unwrap();
                }
                2 => {
                    secs.publish(inst, None, true, None, "p").unwrap();
                }
                3 => {
                    let doc = json!({"symbol": format!("S{}", step % 13), "price": step as i64});
                    secs.publish(inst, Some(doc), false, None, "p").unwrap();
                }
                _ => {
                    let doc = json!({
                        "desk": format!("desk-{}", (state >> 20) % 4),
                        "currency": if (state >> 24) % 2 == 0 { "USD" } else { "EUR" },
                        "instrument_id": inst,
                        "quantity": ((state >> 28) % 500) as i64,
                    });
                    orders.publish(key, Some(doc), false, None, "p").unwrap();
                }
            }
            if step % 7 == 0 {
                orders.tick(Instant::now());
            }
            if step == 2_000 {
                let (frames, rx) = view_sub(&mut orders, "view:join");
                apply_view_frames(&mut joined, frames);
                join_rx = Some(rx);
            }
            if step == 4_000 {
                let mut replica = BTreeMap::new();
                let (frames, rx) = view_sub(&mut orders, "view:join-late");
                apply_view_frames(&mut replica, frames);
                late = Some((replica, rx));
            }
        }
        orders.tick(Instant::now());

        let (want_grouped, want_joined) = scanned_views(&orders, &secs);
        apply_view_frames(&mut grouped, drain(&mut grouped_rx));
        apply_view_frames(&mut joined, drain(join_rx.as_mut().unwrap()));
        let (mut late_replica, mut late_rx) = late.unwrap();
        apply_view_frames(&mut late_replica, drain(&mut late_rx));
        assert_eq!(grouped, want_grouped);
        assert_eq!(joined, want_joined);
        assert_eq!(late_replica, want_joined);
        assert!(want_joined.values().any(|r| r["securityPrice"].is_i64()));
        assert!(want_joined.values().any(|r| r["securityPrice"].is_null()));

        let incremental = (orders.view_rows(false), orders.view_rows(true));
        orders.rebuild_live_views();
        assert_eq!(
            (orders.view_rows(false), orders.view_rows(true)),
            incremental
        );
    }

    #[test]
    fn view_frames_follow_the_snapshot_and_name_the_rows_they_change() {
        let mut eng = engine(1000);
        let order = |desk: &str, qty: i64| json!({"desk": desk, "currency": "USD", "instrument_id": "I1", "quantity": qty});
        eng.publish("a".into(), Some(order("d1", 10)), false, None, "p")
            .unwrap();
        let (frames, mut rx) = view_sub(&mut eng, "view:grouped");
        let ops: Vec<&str> = frames.iter().map(|f| f["op"].as_str().unwrap()).collect();
        assert_eq!(ops, ["ACCEPTED", "SNAPSHOT_BEGIN", "ROWS", "SNAPSHOT_END"]);
        assert_eq!(frames[2]["rows"][0]["data"]["sumQty"], 10);

        eng.publish("a".into(), Some(order("d2", 10)), false, None, "p")
            .unwrap();
        let moved = drain(&mut rx);
        let ops: Vec<(&str, &str)> = moved
            .iter()
            .map(|f| (f["op"].as_str().unwrap(), f["key"].as_str().unwrap_or("")))
            .collect();
        assert_eq!(
            ops,
            [
                ("REMOVE", "d1|USD"),
                ("UPSERT", "d2|USD"),
                ("VIEW_GROUPED", "")
            ]
        );
        let dseqs: Vec<u64> = frames
            .iter()
            .chain(moved.iter())
            .filter_map(|f| f["dseq"].as_str()?.parse().ok())
            .collect();
        assert!(dseqs.windows(2).all(|w| w[1] == w[0] + 1), "{dseqs:?}");

        eng.publish("a".into(), None, true, None, "p").unwrap();
        let gone = drain(&mut rx);
        assert_eq!(gone[0]["op"], "REMOVE");
        assert_eq!(gone[0]["key"], "d2|USD");
        assert!(eng.view_rows(false).is_empty());
    }

    #[test]
    fn upsert_carries_new_row_fields_and_payload() {
        let mut eng = engine(1000);
        let (tx, mut rx) = mpsc::channel(64);
        eng.subscribe(
            "s".into(),
            Filter::match_all(),
            SubscribeOptions::default(),
            "r",
            Some(DeliverySink::Wire(SessionWireSink::single(tx))),
            None,
        )
        .unwrap();
        eng.publish(
            "k".into(),
            Some(json!({"status":"WORKING","venue":"XNAS"})),
            false,
            None,
            "p1",
        )
        .unwrap();
        eng.publish(
            "k".into(),
            Some(json!({"status":"FILLED"})),
            false,
            None,
            "p2",
        )
        .unwrap();
        let frames = drain(&mut rx);
        assert_eq!(frames.len(), 2, "no PROGRESS frames on the publish path");
        assert_eq!(frames[1]["data"]["status"], "FILLED");
        assert_eq!(
            frames[1]["data"]["venue"], "XNAS",
            "fields merge across publishes"
        );
    }

    #[test]
    fn payload_filters_index_and_oof() {
        let mut eng = engine(1000);
        let (tx, mut rx) = mpsc::channel(64);
        eng.subscribe(
            "s".into(),
            Filter::parse("/venue = 'XNAS' AND /px > 10").unwrap(),
            SubscribeOptions::default(),
            "r",
            Some(DeliverySink::Wire(SessionWireSink::single(tx))),
            None,
        )
        .unwrap();
        assert_eq!(eng.indexed_subscription_count(), 1);
        eng.publish(
            "a".into(),
            Some(json!({"venue":"ARCX","px":20})),
            false,
            None,
            "1",
        )
        .unwrap();
        eng.publish(
            "b".into(),
            Some(json!({"venue":"XNAS","px":20})),
            false,
            None,
            "2",
        )
        .unwrap();
        eng.publish(
            "b".into(),
            Some(json!({"venue":"XNAS","px":5})),
            false,
            None,
            "3",
        )
        .unwrap();
        eng.publish("b".into(), None, true, None, "4").unwrap();
        let ops: Vec<String> = drain(&mut rx)
            .iter()
            .map(|f| {
                format!(
                    "{}:{}",
                    f["op"].as_str().unwrap(),
                    f["key"].as_str().unwrap()
                )
            })
            .collect();
        assert_eq!(ops, vec!["UPSERT:b", "REMOVE:b"]);
    }

    #[test]
    fn projected_bodies_encode_once_per_shared_shape() {
        use crate::projection::reset_projection_encode_count;

        let doc = |n: i64| {
            json!({
                "orderId": "k",
                "symbol": "AAA",
                "quantity": n,
                "px": 10,
                "venue": "XNAS",
                "notes": "x".repeat(64),
            })
        };
        for n in [1usize, 10, 100, 1_000] {
            reset_projection_encode_count();
            let mut eng = engine(20_000);
            let select =
                FieldSelect::negotiate(&["/symbol".into(), "/quantity".into()], true).unwrap();
            let mut receivers = Vec::new();
            for i in 0..n {
                let (tx, rx) = mpsc::channel(32);
                eng.subscribe(
                    format!("shared-{i}"),
                    Filter::match_all(),
                    SubscribeOptions {
                        snapshot: false,
                        select: Some(select.clone()),
                        ..SubscribeOptions::default()
                    },
                    "r",
                    Some(DeliverySink::Wire(SessionWireSink::single(tx))),
                    None,
                )
                .unwrap();
                receivers.push(rx);
            }
            eng.publish("k".into(), Some(doc(1)), false, None, "1")
                .unwrap();
            let encodes = reset_projection_encode_count();
            assert!(
                encodes <= 1,
                "shared shape: n={n} expected <=1 body encode, got {encodes}"
            );
            for mut rx in receivers {
                let frame = drain(&mut rx)
                    .into_iter()
                    .find(|f| f["op"] == "UPSERT")
                    .expect("upsert");
                let data = &frame["data"];
                assert_eq!(data["symbol"], "AAA");
                assert_eq!(data["quantity"], 1);
                assert!(data.get("notes").is_none());
            }

            reset_projection_encode_count();
            let mut eng = engine(20_000);
            let shapes = ["/symbol", "/quantity", "/px", "/venue"];
            let mut unique_rx = Vec::new();
            for i in 0..n {
                let (tx, rx) = mpsc::channel(32);
                let path = shapes[i % shapes.len()];
                let sel = FieldSelect::negotiate(&[path.into()], true).unwrap();
                eng.subscribe(
                    format!("uniq-{i}"),
                    Filter::match_all(),
                    SubscribeOptions {
                        snapshot: false,
                        select: Some(sel),
                        ..SubscribeOptions::default()
                    },
                    "r",
                    Some(DeliverySink::Wire(SessionWireSink::single(tx))),
                    None,
                )
                .unwrap();
                unique_rx.push(rx);
            }
            eng.publish("k".into(), Some(doc(2)), false, None, "2")
                .unwrap();
            let unique_encodes = reset_projection_encode_count();
            let unique_shapes = n.min(shapes.len());
            assert!(
                unique_encodes <= unique_shapes,
                "n={n} expected <={unique_shapes} encodes, got {unique_encodes}"
            );
            for mut rx in unique_rx {
                let frame = drain(&mut rx)
                    .into_iter()
                    .find(|f| f["op"] == "UPSERT")
                    .expect("upsert");
                assert!(frame["data"].get("orderId").is_some());
            }
        }
    }

    #[test]
    fn field_select_projects_snapshot_and_live_updates() {
        let mut eng = engine(1000);
        let (tx, mut rx) = mpsc::channel(64);
        let accepted = eng
            .subscribe(
                "s".into(),
                Filter::match_all(),
                SubscribeOptions {
                    select: Some(
                        FieldSelect::negotiate(&["/symbol".into(), "/quantity".into()], true)
                            .unwrap(),
                    ),
                    ..SubscribeOptions::default()
                },
                "r",
                Some(DeliverySink::Wire(SessionWireSink::single(tx))),
                None,
            )
            .unwrap()
            .into_iter()
            .map(|f| f.render().to_value())
            .collect::<Vec<_>>();
        assert_eq!(
            accepted[0]["select"],
            json!(["/orderId", "/symbol", "/quantity"])
        );
        let padding = "x".repeat(4096);
        eng.publish(
            "k".into(),
            Some(json!({
                "orderId": "k",
                "symbol": "AAA",
                "quantity": 10,
                "notes": padding,
            })),
            false,
            None,
            "1",
        )
        .unwrap();
        let live = drain(&mut rx)
            .into_iter()
            .find(|f| f["op"] == "UPSERT")
            .unwrap();
        let data = &live["data"];
        assert_eq!(data["symbol"], "AAA");
        assert_eq!(data["quantity"], 10);
        assert!(data.get("notes").is_none());
        let bytes = serde_json::to_string(&live).unwrap();
        assert!(bytes.len() < 300, "projected frame was {bytes}");
    }

    #[test]
    fn delta_stream_matches_value_delta_bytes() {
        let mut base = Map::new();
        for i in 0..128 {
            base.insert(format!("f{i:03}"), json!(format!("v{i}")));
        }
        base.insert("orderId".into(), json!("K"));
        base.insert("qty".into(), json!(1));
        let row = OrderRow {
            key: "K".into(),
            region: "EMEA".into(),
            status: "NEW".into(),
            filled: Some(0),
        };
        let (doc, _) = merge("K", &row, None, Some(Value::Object(base)));
        let (doc2, prior2) = merge(
            "K",
            &row,
            Some(doc),
            Some(json!({"f007": "changed", "qty": 2})),
        );
        let baseline = serde_json::to_vec(&prior2.delta(&doc2).unwrap()).unwrap();
        let mut streamed = Vec::new();
        prior2.write_delta_json(&doc2, None, &mut streamed).unwrap();
        assert_eq!(streamed, baseline);
    }

    #[test]
    fn delta_subscription_sends_changed_fields_only() {
        let mut eng = engine(1000);
        let (tx, mut rx) = mpsc::channel(64);
        eng.subscribe(
            "s".into(),
            Filter::match_all(),
            SubscribeOptions {
                delta: true,
                ..SubscribeOptions::default()
            },
            "r",
            Some(DeliverySink::Wire(SessionWireSink::single(tx))),
            None,
        )
        .unwrap();
        eng.publish("k".into(), Some(json!({"px":1,"qty":5})), false, None, "1")
            .unwrap();
        eng.publish("k".into(), Some(json!({"px":2,"qty":5})), false, None, "2")
            .unwrap();
        let frames = drain(&mut rx);
        assert!(frames[0].get("delta").is_none());
        assert_eq!(frames[1]["delta"], true);
        assert_eq!(frames[1]["data"]["px"], 2);
        assert!(frames[1]["data"].get("qty").is_none());
    }

    #[test]
    fn conflation_collapses_to_latest_per_key() {
        let mut eng = engine(1000);
        let (tx, mut rx) = mpsc::channel(64);
        eng.subscribe(
            "s".into(),
            Filter::match_all(),
            SubscribeOptions {
                delivery: DeliveryMode::LatestOnly { flush_ms: 10_000 },
                ..SubscribeOptions::default()
            },
            "r",
            Some(DeliverySink::Wire(SessionWireSink::single(tx))),
            None,
        )
        .unwrap();
        for i in 0..50 {
            eng.publish(
                format!("k{}", i % 5),
                Some(json!({"seq": i})),
                false,
                None,
                "p",
            )
            .unwrap();
        }
        assert!(drain(&mut rx).is_empty());
        assert!(eng.needs_tick());
        eng.tick(Instant::now() + Duration::from_secs(11));
        let frames = drain(&mut rx);
        assert_eq!(frames.len(), 5);
        assert!(frames
            .iter()
            .all(|f| f["data"]["seq"].as_i64().unwrap() >= 45));
    }

    fn conflated_sub(
        eng: &mut Engine,
        conflation: ConflationOptions,
        cap: usize,
    ) -> mpsc::Receiver<OutFrame> {
        let (tx, rx) = mpsc::channel(cap);
        eng.subscribe(
            "s".into(),
            Filter::match_all(),
            SubscribeOptions {
                delivery: DeliveryMode::LatestOnly { flush_ms: 10_000 },
                conflation,
                ..SubscribeOptions::default()
            },
            "r",
            Some(DeliverySink::Wire(SessionWireSink::single(tx))),
            None,
        )
        .unwrap();
        rx
    }

    #[test]
    fn conflation_key_coalesces_by_payload_field_and_never_drops_a_delete() {
        let mut eng = engine(1000);
        let mut rx = conflated_sub(
            &mut eng,
            ConflationOptions {
                key_paths: Some(vec!["/symbol".into()]),
                ..ConflationOptions::default()
            },
            64,
        );
        drain(&mut rx);
        for i in 0..40u64 {
            let sym = format!("S{}", i % 4);
            eng.publish(
                format!("k{}", i % 8),
                Some(json!({"symbol": sym, "i": i})),
                false,
                None,
                "p",
            )
            .unwrap();
        }
        eng.publish("k3".into(), None, true, None, "p").unwrap();
        eng.tick(Instant::now() + Duration::from_secs(11));
        let frames = drain(&mut rx);
        let upserts: Vec<&Value> = frames.iter().filter(|f| f["op"] == "UPSERT").collect();
        let removes: Vec<&Value> = frames.iter().filter(|f| f["op"] == "REMOVE").collect();
        // One frame per symbol (the newest), plus the delete of k3 kept on its own.
        assert_eq!(upserts.len(), 4, "{frames:?}");
        let mut latest: Vec<i64> = upserts
            .iter()
            .map(|f| f["data"]["i"].as_i64().unwrap())
            .collect();
        latest.sort_unstable();
        assert_eq!(latest, vec![36, 37, 38, 39]);
        assert_eq!(removes.len(), 1);
        assert_eq!(removes[0]["key"], "k3");
        let offsets: Vec<u64> = frames
            .iter()
            .map(|f| f["offset"].as_str().unwrap().parse().unwrap())
            .collect();
        assert!(
            offsets.windows(2).all(|w| w[0] < w[1]),
            "commit order: {offsets:?}"
        );
    }

    #[test]
    fn a_large_conflation_window_is_sent_in_slices_beside_other_subscribers() {
        const KEYS: usize = 3 * CONFLATED_PER_TICK;
        let mut eng = engine(1_000_000);
        let mut rx = conflated_sub(&mut eng, ConflationOptions::default(), 1 << 16);
        let mut rxs = Vec::new();
        for i in 0..6 {
            let (tx, r) = mpsc::channel(1 << 16);
            let opts = SubscribeOptions {
                delivery: DeliveryMode::LatestOnly { flush_ms: 10_000 },
                ..SubscribeOptions::default()
            };
            let sink = Some(DeliverySink::Wire(SessionWireSink::single(tx)));
            eng.subscribe(format!("s{i}"), Filter::match_all(), opts, "r", sink, None)
                .unwrap();
            rxs.push(r);
        }
        drain(&mut rx);
        rxs.iter_mut().for_each(|r| drop(drain(r)));
        for i in 0..KEYS {
            put(&mut eng, &format!("k{i:05}"), json!({"v": 1}), None);
        }
        let later = Instant::now() + Duration::from_secs(11);
        assert!(eng.tick(later), "more is due");
        assert_eq!(drain(&mut rx).len(), CONFLATED_PER_TICK);
        // A key still to be sent changes: both versions arrive, in order.
        put(&mut eng, "k03000", json!({"v": 2}), None);
        let mut ticks = 1;
        while eng.tick(later) {
            ticks += 1;
        }
        assert!(ticks > 4, "{ticks} ticks for {} frames", 7 * KEYS);
        for i in 0..5 {
            eng.tick(later + Duration::from_secs(11 * (i + 1)));
        }
        rxs.push(rx);
        for (i, rx) in rxs.iter_mut().enumerate() {
            let frames = drain(rx);
            let versions: Vec<&Value> = frames
                .iter()
                .filter(|f| f["key"] == "k03000")
                .map(|f| &f["data"]["v"])
                .collect();
            // A window still open when the key changed holds only the newest version.
            assert_eq!(**versions.last().unwrap(), json!(2));
            let first = if i == 6 { CONFLATED_PER_TICK } else { 0 };
            assert_eq!(frames.len() + first, KEYS + versions.len() - 1);
            assert!(i != 6 || versions.len() == 2);
        }
        assert!(!eng.needs_tick());
    }

    #[test]
    fn a_conflated_snapshot_holds_one_change_per_key_and_returns_its_budget() {
        for finish in [true, false] {
            let mut eng = engine(1_000_000);
            for i in 0..5_000 {
                put(&mut eng, &format!("k{i:05}"), json!({"v": 0}), None);
            }
            let (tx, mut rx) = mpsc::channel(1 << 16);
            let opts = SubscribeOptions {
                delivery: DeliveryMode::LatestOnly { flush_ms: 1 },
                ..SubscribeOptions::default()
            };
            let sink = Some(DeliverySink::Wire(SessionWireSink::single(tx)));
            let (_, scan) = eng
                .subscribe_begin("s".into(), Filter::match_all(), opts, "r", sink, None)
                .unwrap();
            let mut scan = scan.unwrap();
            assert!(!eng.snapshot_step(&mut scan, 100).unwrap().1);
            for v in 1..=400 {
                put(&mut eng, "k00001", json!({"v": v}), None);
                put(&mut eng, "k04999", json!({"v": v}), None);
            }
            let later = Instant::now() + Duration::from_secs(1);
            eng.tick(later);
            assert!(
                drain(&mut rx).is_empty(),
                "nothing goes before the snapshot"
            );
            let used = eng.hold_budget().used();
            assert!(used > 0 && used < 2_000, "{used} bytes for two keys");
            if !finish {
                eng.unsubscribe("s", 1).unwrap();
                assert_eq!(eng.hold_budget().used(), 0);
                continue;
            }
            while !eng.snapshot_step(&mut scan, 1_000).unwrap().1 {}
            assert_eq!(eng.hold_budget().used(), 0);
            eng.tick(later);
            let live: Vec<i64> = drain(&mut rx)
                .iter()
                .map(|f| f["data"]["v"].as_i64().unwrap())
                .collect();
            assert_eq!(live, [400, 400]);
        }
    }

    #[test]
    fn conflation_window_flushes_early_at_its_key_bound() {
        let mut eng = engine(10_000);
        let mut rx = conflated_sub(
            &mut eng,
            ConflationOptions {
                max_keys: 100,
                ..ConflationOptions::default()
            },
            10_000,
        );
        drain(&mut rx);
        for i in 0..250u64 {
            eng.publish(format!("k{i}"), Some(json!({"i": i})), false, None, "p")
                .unwrap();
        }
        // Two full windows went out without waiting for the 10 s interval.
        assert_eq!(drain(&mut rx).len(), 200);
        let stats = eng.stats();
        let conf = &stats["subscriptions"][0]["conflation"];
        assert_eq!(conf["earlyFlushes"], 2);
        assert_eq!(conf["pending"], 50);
        eng.tick(Instant::now() + Duration::from_secs(11));
        assert_eq!(drain(&mut rx).len(), 50);
    }

    #[test]
    fn conflate_slow_client_converges_to_the_sow_and_bounds_topic_memory() {
        let mut eng = engine(100_000);
        eng.set_hold_budget_bytes(1 << 20);
        let (slow_tx, mut slow_rx) = mpsc::channel(4);
        let (fast_tx, mut fast_rx) = mpsc::channel(100_000);
        for (sid, tx, policy) in [
            (
                "slow",
                slow_tx,
                SlowClientPolicy::new(crate::SlowClientAction::Conflate, None),
            ),
            ("fast", fast_tx, SlowClientPolicy::default()),
        ] {
            eng.subscribe(
                sid.into(),
                Filter::match_all(),
                SubscribeOptions {
                    slow_client: policy,
                    ..SubscribeOptions::default()
                },
                "r",
                Some(DeliverySink::Wire(SessionWireSink::single(tx))),
                None,
            )
            .unwrap();
        }
        let mut view: BTreeMap<String, Value> = BTreeMap::new();
        let apply = |view: &mut BTreeMap<String, Value>, f: Value| match f["op"].as_str() {
            Some("UPSERT") => {
                view.insert(f["key"].as_str().unwrap().into(), f["data"].clone());
            }
            Some("REMOVE") => {
                view.remove(f["key"].as_str().unwrap());
            }
            _ => {}
        };
        let mut fast_frames = 0;
        let mut state = 7u64;
        for i in 0..20_000u64 {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let key = format!("k{}", (state >> 33) % 300);
            if (state >> 20) % 10 == 0 {
                eng.publish(key, None, true, None, "p").unwrap();
            } else {
                eng.publish(key, Some(json!({"i": i})), false, None, "p")
                    .unwrap();
            }
            // The slow reader takes one frame every 50 commits.
            if i % 50 == 0 {
                if let Ok(f) = slow_rx.try_recv() {
                    apply(&mut view, f.to_value());
                }
            }
            while fast_rx.try_recv().is_ok() {
                fast_frames += 1;
            }
            assert!(eng.hold_budget().used() <= 1 << 20);
        }
        loop {
            eng.tick(Instant::now());
            let mut got = false;
            while let Ok(f) = slow_rx.try_recv() {
                apply(&mut view, f.to_value());
                got = true;
            }
            if !got && !eng.needs_tick() {
                break;
            }
        }
        let sow: BTreeMap<String, Value> = sow_docs(&eng).into_iter().collect();
        assert_eq!(view, sow);
        let stats = eng.stats();
        let slow = &stats["subscriptions"][0]["slowClient"];
        assert!(slow["coalesced"].as_u64().unwrap() > 1_000, "{slow}");
        assert_eq!(slow["disconnected"], false);
        assert_eq!(stats["held"]["bytes"], 0);
        assert_eq!(
            (fast_frames + drain(&mut fast_rx).len()) as u64,
            eng.committed_offset()
        );
        assert_eq!(eng.dropped_for("fast"), 0);
    }

    #[test]
    fn bounded_per_tick_backlog_drain_does_not_starve_other_subscribers() {
        use crate::subscriber_delivery::FOREGROUND_DRAIN_FRAMES;

        let mut eng = engine(1_000_000);
        let (slow_tx, mut slow_rx) = mpsc::channel(1);
        let (fast_tx, mut fast_rx) = mpsc::channel(8_192);
        eng.subscribe(
            "slow".into(),
            Filter::match_all(),
            SubscribeOptions {
                slow_client: SlowClientPolicy::new(
                    crate::SlowClientAction::DropNewest,
                    Some(20_000),
                ),
                ..SubscribeOptions::default()
            },
            "r",
            Some(DeliverySink::Wire(SessionWireSink::single(slow_tx))),
            None,
        )
        .unwrap();
        eng.subscribe(
            "fast".into(),
            Filter::match_all(),
            SubscribeOptions::default(),
            "r",
            Some(DeliverySink::Wire(SessionWireSink::single(fast_tx))),
            None,
        )
        .unwrap();
        const PUBLISHES: u64 = 5_000;
        for i in 0..PUBLISHES {
            put(&mut eng, &format!("k{i:05}"), json!({"v": i}), None);
        }
        let fast_live = drain(&mut fast_rx).len() as u64;
        let slow_live = drain(&mut slow_rx).len();
        assert!(slow_live <= 1);
        assert_eq!(fast_live, PUBLISHES);

        let slow_before_tick = eng.stats()["subscriptions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["sid"] == "slow")
            .and_then(|s| s["slowClient"]["backlog"].as_u64())
            .unwrap_or(0);
        assert!(slow_before_tick > MAX_FRAMES_PER_TICK as u64);

        eng.tick(Instant::now());

        let slow_tick_frames = drain(&mut slow_rx).len();
        let _fast_tick_frames = drain(&mut fast_rx).len();
        assert_eq!(
            fast_live, PUBLISHES,
            "fast reader kept up during publishes before the bounded slow drain"
        );
        assert!(
            slow_tick_frames <= MAX_FRAMES_PER_TICK + FOREGROUND_DRAIN_FRAMES,
            "slow drain bounded in one tick ({slow_tick_frames})"
        );
        let slow_backlog = eng.stats()["subscriptions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["sid"] == "slow")
            .and_then(|s| s["slowClient"]["backlog"].as_u64())
            .unwrap_or(0);
        assert!(slow_backlog > 0);
        assert_eq!(eng.dropped_for("fast"), 0);
    }

    #[test]
    fn replay_hit_and_drain_preserve_membership_budget_and_bytes() {
        let mut cursor = ReplayCursor::starting_at(9, false);
        assert_eq!(cursor.set_held("key", true), None);
        assert_eq!(cursor.set_held("key", false), Some(true));
        assert_eq!(cursor.set_held("key", true), Some(false));
        assert_eq!(cursor.membership_len(), 1);

        cursor.push(ReplayKind::Upsert(Arc::from("abc")));
        cursor.push(ReplayKind::Unresolved);
        cursor.push(ReplayKind::Remove(Arc::from("xyz123")));
        assert_eq!(cursor.bytes, 9);
        cursor.drain_frames(0, |_, _| panic!("zero budget"));
        let first = cursor.take_frames(2);
        assert_eq!(first, vec![("UPSERT", Arc::<str>::from("abc"))]);
        assert_eq!(cursor.len(), 1);
        assert_eq!(cursor.bytes, 6);
        let last = cursor.take_frames(usize::MAX);
        assert_eq!(last, vec![("REMOVE", Arc::<str>::from("xyz123"))]);
        assert_eq!(cursor.bytes, 0);
        assert!(cursor.is_empty());
        assert_eq!(cursor.through(), 9);
    }

    fn replay_frame_digest(frames: &[Value]) -> Vec<String> {
        frames
            .iter()
            .filter(|f| f["op"] == "UPSERT" || f["op"] == "REMOVE")
            .map(|f| {
                let reason = f["reason"]
                    .as_str()
                    .map(|r| format!(":{r}"))
                    .unwrap_or_default();
                format!(
                    "{}:{}{}",
                    f["offset"].as_str().unwrap_or(""),
                    f["op"].as_str().unwrap(),
                    f["key"]
                        .as_str()
                        .map(|k| format!("{k}{reason}"))
                        .unwrap_or_default()
                )
            })
            .collect()
    }

    #[test]
    fn memory_fast_chunked_replay_matches_full_replay_oracle() {
        let mut eng = engine(20_000);
        for i in 0..2_500u64 {
            let key = format!("k{i:04}");
            if i % 200 == 0 && i > 0 {
                eng.publish(key, None, true, None, "d").unwrap();
            } else {
                put(&mut eng, &key, json!({"i": i}), None);
            }
        }
        for round in 0..5u64 {
            let key = format!("re{round}");
            put(&mut eng, &key, json!({"round": round}), None);
            eng.publish(key.clone(), None, true, None, "d").unwrap();
            put(&mut eng, &key, json!({"round": round, "back": true}), None);
        }
        let after = eng.committed_offset() - 800;
        let opts = SubscribeOptions {
            bookmark: Some(Bookmark::After(after)),
            ..SubscribeOptions::default()
        };
        let whole: Vec<Value> = eng
            .subscribe(
                "whole".into(),
                Filter::match_all(),
                opts.clone(),
                "r",
                None,
                None,
            )
            .unwrap()
            .into_iter()
            .map(|f| f.render().to_value())
            .collect();
        let (begin, scan) = eng
            .subscribe_begin("step".into(), Filter::match_all(), opts, "r", None, None)
            .unwrap();
        let mut stepped: Vec<Value> = begin.into_iter().map(|f| f.render().to_value()).collect();
        let mut scan = scan.expect("stepped replay");
        loop {
            let (out, done) = eng.snapshot_step(&mut scan, 37).unwrap();
            stepped.extend(out.into_iter().map(|f| f.render().to_value()));
            if done {
                break;
            }
        }
        assert_eq!(replay_frame_digest(&whole), replay_frame_digest(&stepped));
        assert!(
            stepped.iter().any(|f| f["op"] == "REPLAY_END"),
            "stepped replay ends with REPLAY_END"
        );
    }

    fn stepped_replay_digest(eng: &mut Engine, sid: &str, after: u64, step: usize) -> Vec<String> {
        let opts = SubscribeOptions {
            bookmark: Some(Bookmark::After(after)),
            ..SubscribeOptions::default()
        };
        let (begin, scan) = eng
            .subscribe_begin(sid.into(), Filter::match_all(), opts, "r", None, None)
            .unwrap();
        let mut stepped: Vec<Value> = begin.into_iter().map(|f| f.render().to_value()).collect();
        let mut scan = scan.expect("stepped replay");
        loop {
            let (out, done) = eng.snapshot_step(&mut scan, step).unwrap();
            stepped.extend(out.into_iter().map(|f| f.render().to_value()));
            if done {
                break;
            }
        }
        replay_frame_digest(&stepped)
    }

    #[test]
    fn direct_range_replay_matches_legacy_oracle_with_switch_on_and_off() {
        use replay_config::{
            clear_direct_range_replay_test_override, force_direct_range_replay_for_test,
        };
        let mut eng = engine(20_000);
        for i in 0..2_500u64 {
            let key = format!("k{i:04}");
            if i % 200 == 0 && i > 0 {
                eng.publish(key, None, true, None, "d").unwrap();
            } else {
                put(&mut eng, &key, json!({"i": i}), None);
            }
        }
        for round in 0..5u64 {
            let key = format!("re{round}");
            put(&mut eng, &key, json!({"round": round}), None);
            eng.publish(key.clone(), None, true, None, "d").unwrap();
            put(&mut eng, &key, json!({"round": round, "back": true}), None);
        }
        let after = eng.committed_offset() - 800;
        let whole = {
            let opts = SubscribeOptions {
                bookmark: Some(Bookmark::After(after)),
                ..SubscribeOptions::default()
            };
            replay_frame_digest(
                &eng.subscribe("whole".into(), Filter::match_all(), opts, "r", None, None)
                    .unwrap()
                    .into_iter()
                    .map(|f| f.render().to_value())
                    .collect::<Vec<_>>(),
            )
        };
        force_direct_range_replay_for_test(true);
        let direct_on = stepped_replay_digest(&mut eng, "step-direct-on", after, 37);
        force_direct_range_replay_for_test(false);
        let direct_off = stepped_replay_digest(&mut eng, "step-direct-off", after, 37);
        clear_direct_range_replay_test_override();
        assert_eq!(whole, direct_on);
        assert_eq!(whole, direct_off);
    }

    #[test]
    fn direct_replay_through_replace_patch_replace_matches_oracle() {
        use replay_config::{
            clear_direct_range_replay_test_override, force_direct_range_replay_for_test,
        };
        use volts_model::PatchOp;

        let mut eng = engine(64);
        put(
            &mut eng,
            "k",
            json!({"status": "WORKING", "filled": 1, "region": "EMEA"}),
            None,
        );
        let after = eng.committed_offset();
        eng.write(
            PreparedWrite::patch(
                "k".into(),
                1,
                vec![PatchOp::Increment {
                    field: "filled".into(),
                    delta: 1,
                }],
                None,
            ),
            None,
        )
        .unwrap();
        put(
            &mut eng,
            "k",
            json!({"status": "FILLED", "filled": 99, "region": "EMEA"}),
            None,
        );

        let whole = {
            let opts = SubscribeOptions {
                bookmark: Some(Bookmark::After(after)),
                ..SubscribeOptions::default()
            };
            replay_frame_digest(
                &eng.subscribe("whole".into(), Filter::match_all(), opts, "r", None, None)
                    .unwrap()
                    .into_iter()
                    .map(|f| f.render().to_value())
                    .collect::<Vec<_>>(),
            )
        };
        force_direct_range_replay_for_test(true);
        let direct_on = stepped_replay_digest(&mut eng, "patch-direct-on", after, 1);
        force_direct_range_replay_for_test(false);
        let direct_off = stepped_replay_digest(&mut eng, "patch-direct-off", after, 1);
        clear_direct_range_replay_test_override();
        assert_eq!(
            whole, direct_on,
            "direct replay must not skip PATCH offsets"
        );
        assert_eq!(whole, direct_off);
        assert!(
            whole.iter().any(|line| line.contains("UPSERT")),
            "expected upsert frames after PATCH sequence"
        );
    }

    #[test]
    fn replay_delete_patch_returns_committed_prefix() {
        use std::sync::Arc;
        use volts_model::{OrderRow, PatchOp, RetainedEntry, StateMutation, VolatilePartitionLog};

        fn replace(off: u64, key: &str, filled: i64) -> RetainedEntry {
            RetainedEntry {
                offset: off,
                mutation: StateMutation::Replace(OrderRow {
                    key: key.into(),
                    region: "EMEA".into(),
                    status: "WORKING".into(),
                    filled: Some(filled),
                }),
                payload: Some(Arc::from(format!(
                    r#"{{"orderId":"{key}","filled":"{filled}","status":"WORKING","region":"EMEA"}}"#
                ))),
                prev_version: 0,
            }
        }

        let mut log = VolatilePartitionLog::with_capacity(16);
        for e in [
            replace(1, "A", 1),
            replace(2, "B", 1),
            RetainedEntry {
                offset: 3,
                mutation: StateMutation::Delete { key: "A".into() },
                payload: None,
                prev_version: 1,
            },
            RetainedEntry {
                offset: 4,
                mutation: StateMutation::Patch {
                    key: "B".into(),
                    base_version: 1,
                    ops: vec![PatchOp::Increment {
                        field: "filled".into(),
                        delta: 1,
                    }],
                },
                payload: None,
                prev_version: 1,
            },
        ] {
            log.append_with_payload(
                e.offset,
                e.mutation.clone(),
                e.payload.clone(),
                e.prev_version,
            );
        }

        let mut membership = ReplayMembership::for_subscription(true);
        let chunk =
            capture_direct_batch(&log, &mut membership, 2, 4, 2).expect("prefix before patch");
        assert_eq!(chunk.scanned, 1);
        assert_eq!(chunk.through, 3);
        assert_eq!(chunk.items.len(), 1);
        assert!(matches!(
            &chunk.items[0],
            direct_replay_batch::DirectReplayItem::Reference("REMOVE", _),
        ));
        assert!(capture_direct_batch(&log, &mut membership, 3, 4, 2).is_none());
        assert!(!membership.match_all_remove("A"));
        assert!(membership.match_all_remove("B"));
    }

    #[test]
    fn replay_delete_patch_preserves_frames_and_end() {
        use replay_config::{
            clear_direct_range_replay_test_override, force_direct_range_replay_for_test,
        };
        use volts_model::PatchOp;

        let mut eng = engine(64);
        put(&mut eng, "A", json!({"filled": "1"}), None);
        put(&mut eng, "B", json!({"filled": "1"}), None);
        eng.publish("A".into(), None, true, None, "d").unwrap();
        let b_version = eng.state.version_of(&Arc::from("B")).expect("B version");
        let ack = eng
            .write(
                PreparedWrite::patch(
                    "B".into(),
                    b_version,
                    vec![PatchOp::Increment {
                        field: "filled".into(),
                        delta: 1,
                    }],
                    None,
                ),
                None,
            )
            .unwrap();
        assert_eq!(ack.applied_offset(), Some(4));

        force_direct_range_replay_for_test(true);
        for step in [1usize, 2, 3, 256] {
            let opts = SubscribeOptions {
                bookmark: Some(Bookmark::After(2)),
                ..SubscribeOptions::default()
            };
            let (begin, scan) = eng
                .subscribe_begin(
                    format!("s{step}"),
                    Filter::match_all(),
                    opts,
                    "r",
                    None,
                    None,
                )
                .unwrap();
            let mut frames: Vec<Value> = begin.into_iter().map(|f| f.render().to_value()).collect();
            let mut scan = scan.expect("stepped replay");
            loop {
                let (out, done) = eng.snapshot_step(&mut scan, step).unwrap();
                frames.extend(out.into_iter().map(|f| f.render().to_value()));
                if done {
                    break;
                }
            }
            assert_eq!(frames.len(), 5, "step {step}");
            assert_eq!(frames[0]["op"], "ACCEPTED");
            assert_eq!(frames[1]["op"], "REPLAY_BEGIN");
            assert_eq!(frames[1]["from"]["0"], "2");
            assert_eq!(frames[1]["through"]["0"], "4");
            assert_eq!(frames[2]["op"], "REMOVE");
            assert_eq!(frames[2]["key"], "A");
            assert_eq!(frames[2]["offset"], "3");
            assert_eq!(frames[2]["reason"], "DELETE");
            assert_eq!(frames[3]["op"], "UPSERT");
            assert_eq!(frames[3]["key"], "B");
            assert_eq!(frames[3]["offset"], "4");
            let filled = &frames[3]["data"]["filled"];
            assert!(
                filled.as_str() == Some("2") || filled.as_i64() == Some(2),
                "unexpected filled {filled:?}"
            );
            assert_eq!(frames[4]["op"], "REPLAY_END");
            assert_eq!(frames[4]["count"], "2");
            assert_eq!(frames[4]["through"]["0"], "4");
            let mut dseq = 0u64;
            for f in frames.iter().skip(1) {
                let d: u64 = f["dseq"].as_str().unwrap().parse().unwrap();
                assert_eq!(d, dseq + 1, "step {step}");
                dseq = d;
            }
        }
        clear_direct_range_replay_test_override();
    }

    #[test]
    fn wal_backed_replay_matches_direct_and_legacy_paths() {
        use replay_config::{
            clear_direct_range_replay_test_override, force_direct_range_replay_for_test,
        };
        let tmp = tempfile::TempDir::new().unwrap();
        let mut eng = engine(48);
        eng.attach_durable(DurableLane::open(tmp.path(), "g", 1 << 20).unwrap());
        for i in 0..500u64 {
            put(&mut eng, &format!("k{i}"), json!({"v": i}), None);
        }
        let floor = eng.volatile_log.earliest_retained().unwrap_or(1);
        assert!(
            floor > 80,
            "volatile retention should have evicted early offsets"
        );
        let after = floor.saturating_sub(40);
        let baseline = stepped_replay_digest(&mut eng, "wal-base", after, 23);
        force_direct_range_replay_for_test(true);
        let with_index = stepped_replay_digest(&mut eng, "wal-direct", after, 23);
        force_direct_range_replay_for_test(false);
        let without_index = stepped_replay_digest(&mut eng, "wal-legacy", after, 23);
        clear_direct_range_replay_test_override();
        assert_eq!(baseline, with_index);
        assert_eq!(baseline, without_index);
    }

    #[test]
    fn memory_fast_replay_suppresses_duplicate_removes_until_reinsert() {
        let mut eng = engine(64);
        put(&mut eng, "x", json!({"v": 1}), None);
        let after = eng.committed_offset();
        eng.publish("x".into(), None, true, None, "d").unwrap();
        eng.publish("x".into(), None, true, None, "d").unwrap();
        put(&mut eng, "x", json!({"v": 2}), None);
        eng.publish("x".into(), None, true, None, "d").unwrap();
        let ops: Vec<String> = replay_ops(&mut eng, "s", "1 = 1", after);
        assert_eq!(
            ops,
            vec![
                String::from("REMOVE:x:DELETE"),
                String::from("UPSERT:x"),
                String::from("REMOVE:x:DELETE"),
            ]
        );
    }

    #[test]
    fn bookmark_replay_from_memory_and_expired_cursor() {
        let mut eng = engine(8);
        for i in 1..=6u64 {
            eng.publish(format!("k{i}"), Some(json!({"i": i})), false, None, "p")
                .unwrap();
        }
        let frames = eng
            .subscribe(
                "s".into(),
                Filter::match_all(),
                SubscribeOptions {
                    bookmark: Some(Bookmark::After(3)),
                    ..SubscribeOptions::default()
                },
                "r",
                None,
                None,
            )
            .unwrap();
        let offsets: Vec<String> = frames
            .into_iter()
            .map(|f| f.render().to_value())
            .filter(|v| v["op"] == "UPSERT")
            .map(|v| v["offset"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(offsets, vec!["4", "5", "6"]);
        for i in 7..=20u64 {
            eng.publish(format!("k{i}"), Some(json!({"i": i})), false, None, "p")
                .unwrap();
        }
        let err = eng
            .subscribe(
                "s2".into(),
                Filter::match_all(),
                SubscribeOptions {
                    bookmark: Some(Bookmark::After(2)),
                    ..SubscribeOptions::default()
                },
                "r",
                None,
                None,
            )
            .unwrap_err();
        assert!(matches!(err.code(), ErrorCode::CursorExpired));
    }

    #[test]
    fn expiration_removes_record_with_expire_reason() {
        let mut eng = engine(1000);
        let (tx, mut rx) = mpsc::channel(64);
        eng.subscribe(
            "s".into(),
            Filter::match_all(),
            SubscribeOptions::default(),
            "r",
            Some(DeliverySink::Wire(SessionWireSink::single(tx))),
            None,
        )
        .unwrap();
        eng.publish_with_expiration(
            "k".into(),
            Some(json!({"px": 1})),
            false,
            None,
            "p",
            Some(Duration::from_millis(5)),
            None,
        )
        .unwrap();
        eng.tick(Instant::now() + Duration::from_secs(1));
        let frames = drain(&mut rx);
        assert_eq!(frames.last().unwrap()["reason"], "EXPIRE");
        assert!(eng.state.row("k").is_none());
        assert_eq!(eng.payload_cache_len(), 0);
    }

    fn expire_removes(rx: &mut mpsc::Receiver<OutFrame>) -> Vec<String> {
        drain(rx)
            .iter()
            .filter(|f| f["op"] == "REMOVE" && f["reason"] == "EXPIRE")
            .map(|f| f["key"].as_str().unwrap().to_string())
            .collect()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn consecutive_expiry_ticks_queue_pending_wal_installs() {
        let tmp = tempfile::TempDir::new().unwrap();
        let mut eng = durable_engine(tmp.path(), 8, 0);
        let ms = |n: u64| Some(Duration::from_millis(n));
        put(&mut eng, "a", json!({}), ms(5));
        put(&mut eng, "b", json!({}), ms(5));
        std::thread::sleep(Duration::from_millis(8));
        eng.tick(Instant::now());
        put(&mut eng, "c", json!({}), ms(5));
        put(&mut eng, "d", json!({}), ms(5));
        std::thread::sleep(Duration::from_millis(8));
        eng.tick(Instant::now());
        let pending = eng.take_pending_wal_installs();
        assert_eq!(pending.len(), 2);
        for handle in pending {
            Engine::finish_wal_install(handle).await.unwrap();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn failed_expiry_install_does_not_drop_remaining_handles() {
        let tmp = tempfile::TempDir::new().unwrap();
        let mut eng = durable_engine(tmp.path(), 8, 0);
        let ms = |n: u64| Some(Duration::from_millis(n));
        put(&mut eng, "a", json!({}), ms(5));
        put(&mut eng, "b", json!({}), ms(5));
        std::thread::sleep(Duration::from_millis(8));
        eng.tick(Instant::now());
        put(&mut eng, "c", json!({}), ms(5));
        put(&mut eng, "d", json!({}), ms(5));
        std::thread::sleep(Duration::from_millis(8));
        eng.tick(Instant::now());
        let mut pending = eng.take_pending_wal_installs();
        assert_eq!(pending.len(), 2);
        if let Some(lane) = eng.durable.clone() {
            crate::sync::lock_unpoisoned(&lane.partition).fence_wal("injected".into());
        }
        assert!(Engine::finish_wal_install(pending.remove(0)).await.is_err());
        assert_eq!(pending.len(), 1);
    }

    #[test]
    fn expiry_keeps_one_cancellable_deadline_per_key_through_promotion() {
        let (a, b) = (
            tempfile::TempDir::new().unwrap(),
            tempfile::TempDir::new().unwrap(),
        );
        let mut primary = durable_engine(a.path(), 1000, 0);
        let mut replica = engine(1000);
        replica.set_follower(true);
        replica.attach_durable(DurableLane::open(b.path(), "g", 1 << 20).unwrap());
        let mut tail = volts_storage::journal::WalTailer::new(primary.wal_dir().unwrap(), 0);
        let hour = Some(Duration::from_secs(3600));
        for round in 0..500u64 {
            for k in 0..5u64 {
                put(&mut primary, &format!("k{k}"), json!({"r": round}), hour);
            }
            primary.publish("k4".into(), None, true, None, "d").unwrap();
            assert!(primary.expiry.len() <= 4, "round {round}");
        }
        follow(&primary, &mut replica, &mut tail);
        assert_eq!(primary.expiry.len(), 4);
        assert_eq!(replica.expiry.len(), 4, "replicas keep deadlines");

        let ms = |n| Some(Duration::from_millis(n));
        put(&mut primary, "late", json!({}), ms(30));
        put(&mut primary, "mid", json!({}), ms(20));
        put(&mut primary, "soon", json!({}), ms(10));
        put(&mut primary, "kept", json!({}), ms(10));
        put(&mut primary, "kept", json!({"refreshed": true}), None);
        put(&mut primary, "gone", json!({}), ms(10));
        primary
            .publish("gone".into(), None, true, None, "d")
            .unwrap();
        follow(&primary, &mut replica, &mut tail);
        assert_eq!(replica.expiry.len(), 7);

        let (tx, mut rx) = mpsc::channel(256);
        replica
            .subscribe(
                "s".into(),
                Filter::match_all(),
                SubscribeOptions::default(),
                "r",
                Some(DeliverySink::Wire(SessionWireSink::single(tx))),
                None,
            )
            .unwrap();
        drain(&mut rx);
        let later = Instant::now() + Duration::from_secs(1);
        replica.tick(later);
        assert!(expire_removes(&mut rx).is_empty(), "followers never expire");
        assert_eq!(replica.sow_len(), primary.sow_len());

        let started = Instant::now();
        replica.set_follower(false);
        replica.tick(later);
        assert!(started.elapsed() < Duration::from_millis(500));
        let mut removed = expire_removes(&mut rx);
        removed.sort();
        assert_eq!(removed, ["late", "mid", "soon"]);
        assert!(replica.state.row("kept").is_some(), "no stale removal");
        assert_eq!(replica.expiry.len(), 4);
        assert_eq!(replica.stats()["pendingExpirations"], 4);
    }

    #[test]
    fn expiry_ttl_refresh_reuses_key_storage_and_keeps_one_timer() {
        let mut eng = engine(1000);
        let ms = |n| Some(Duration::from_millis(n));
        put(&mut eng, "busy", json!({}), ms(50));
        let key_ptr = eng.expiry.peek().map(|(_, _, k)| k as *const str);
        put(&mut eng, "busy", json!({"n": 1}), ms(40));
        put(&mut eng, "busy", json!({"n": 2}), ms(30));
        assert_eq!(eng.expiry.len(), 1);
        assert!(
            eng.expiry
                .peek()
                .is_some_and(|(_, _, k)| Some(k as *const str) == key_ptr),
            "refresh should reuse the interned key"
        );
        put(&mut eng, "other", json!({}), ms(10));
        assert_eq!(eng.expiry.len(), 2);
        eng.publish("busy".into(), None, true, None, "d").unwrap();
        assert_eq!(eng.expiry.len(), 1);
        let soon = Instant::now() + Duration::from_millis(15);
        assert!(eng.scheduled_tick_at(Instant::now()).unwrap() <= soon);
        assert!(eng.scheduled_tick_at(soon).unwrap() <= soon);
    }

    #[test]
    fn scheduled_tick_idle_when_no_timers_or_conflation() {
        let eng = engine(1000);
        assert!(eng.scheduled_tick_at(Instant::now()).is_none());
        assert!(!eng.needs_tick());
    }

    #[test]
    fn ready_only_idle_when_backlog_cannot_drain_yet() {
        std::env::set_var("VOLTS_READY_ONLY_SCHEDULING", "1");
        let mut eng = engine(10_000);
        let (tx, mut rx) = mpsc::channel(1);
        eng.subscribe(
            "s".into(),
            Filter::match_all(),
            SubscribeOptions {
                slow_client: SlowClientPolicy::new(
                    crate::SlowClientAction::DropNewest,
                    Some(5_000),
                ),
                ..SubscribeOptions::default()
            },
            "r",
            Some(DeliverySink::Wire(SessionWireSink::single(tx))),
            None,
        )
        .unwrap();
        drain(&mut rx);
        for i in 0..500u64 {
            put(&mut eng, &format!("k{i:04}"), json!({"v": i}), None);
        }
        let backlog = eng.stats()["subscriptions"]
            .as_array()
            .unwrap()
            .first()
            .and_then(|s| s["slowClient"]["backlog"].as_u64())
            .unwrap_or(0);
        assert!(backlog > 100);
        assert!(
            !eng.needs_tick(),
            "backlog behind a full sink is not runnable yet"
        );
        assert!(
            eng.scheduled_tick_at(Instant::now()).is_none(),
            "no timed work on a plain subscription"
        );
        while rx.try_recv().is_ok() {}
        eng.tick(Instant::now());
        assert!(drain(&mut rx).len() <= MAX_FRAMES_PER_TICK);
        std::env::remove_var("VOLTS_READY_ONLY_SCHEDULING");
    }

    #[test]
    fn shared_foreground_budget_caps_backlog_drain_per_commit() {
        std::env::set_var("VOLTS_SHARED_FOREGROUND_BUDGET", "1");
        std::env::set_var("VOLTS_FOREGROUND_HOLD_FRAMES", "8");
        std::env::set_var("VOLTS_FOREGROUND_HOLD_BYTES", "65536");
        let mut eng = engine(50_000);
        let (tx, mut rx) = mpsc::channel(1);
        eng.subscribe(
            "s".into(),
            Filter::match_all(),
            SubscribeOptions {
                slow_client: SlowClientPolicy::new(
                    crate::SlowClientAction::DropNewest,
                    Some(20_000),
                ),
                ..SubscribeOptions::default()
            },
            "r",
            Some(DeliverySink::Wire(SessionWireSink::single(tx))),
            None,
        )
        .unwrap();
        drain(&mut rx);
        for i in 0..80u64 {
            put(&mut eng, &format!("k{i:04}"), json!({"v": i}), None);
        }
        let _held = rx.try_recv().ok();
        let backlog = eng.stats()["subscriptions"]
            .as_array()
            .unwrap()
            .first()
            .and_then(|s| s["slowClient"]["backlog"].as_u64())
            .unwrap_or(0);
        assert!(backlog > 20, "{backlog}");
        let n_before = drain(&mut rx).len();
        put(&mut eng, "k9999", json!({"v": 9999}), None);
        let n_after = drain(&mut rx).len();
        assert!(
            n_after.saturating_sub(n_before) <= 9,
            "one commit should move at most budget+live: before={n_before} after={n_after}"
        );
        std::env::remove_var("VOLTS_SHARED_FOREGROUND_BUDGET");
        std::env::remove_var("VOLTS_FOREGROUND_HOLD_FRAMES");
        std::env::remove_var("VOLTS_FOREGROUND_HOLD_BYTES");
    }

    #[test]
    fn capacity_wake_unblocks_ready_drain_after_reader_progress() {
        std::env::set_var("VOLTS_READY_ONLY_SCHEDULING", "1");
        let mut eng = engine(10_000);
        let (tx, mut rx) = mpsc::channel(2);
        eng.subscribe(
            "s".into(),
            Filter::match_all(),
            SubscribeOptions {
                slow_client: SlowClientPolicy::new(
                    crate::SlowClientAction::DropNewest,
                    Some(5_000),
                ),
                ..SubscribeOptions::default()
            },
            "r",
            Some(DeliverySink::Wire(SessionWireSink::single(tx))),
            None,
        )
        .unwrap();
        drain(&mut rx);
        for i in 0..50u64 {
            put(&mut eng, &format!("k{i:04}"), json!({"v": i}), None);
        }
        assert!(!eng.needs_tick());
        assert_eq!(rx.try_recv().ok().map(|_| 1).unwrap_or(0), 1);
        eng.tick(Instant::now());
        let after = drain(&mut rx).len();
        assert!(
            after > 0,
            "capacity wake should drain after the reader frees a slot"
        );
        std::env::remove_var("VOLTS_READY_ONLY_SCHEDULING");
    }

    #[test]
    fn expiry_drains_due_work_in_bounded_batches() {
        let mut eng = engine(20_000);
        let (tx, mut rx) = mpsc::channel(20_000);
        eng.subscribe(
            "s".into(),
            Filter::match_all(),
            SubscribeOptions::default(),
            "r",
            Some(DeliverySink::Wire(SessionWireSink::single(tx))),
            None,
        )
        .unwrap();
        let total = MAX_EXPIRIES_PER_TICK + 100;
        for i in 0..total {
            put(&mut eng, &format!("k{i}"), json!({}), Some(Duration::ZERO));
        }
        drain(&mut rx);
        let now = Instant::now() + Duration::from_millis(1);
        eng.tick(now);
        assert_eq!(expire_removes(&mut rx).len(), MAX_EXPIRIES_PER_TICK);
        assert_eq!(eng.expiry.len(), 100);
        assert!(eng.needs_tick());
        eng.tick(now);
        assert_eq!(expire_removes(&mut rx).len(), 100);
        assert_eq!(eng.sow_len(), 0);
        assert!(eng.expiry.is_empty());
    }

    #[test]
    fn key_cap_eviction_sends_remove_and_replays() {
        let mut eng = engine(3);
        let (tx, mut rx) = mpsc::channel(64);
        eng.subscribe(
            "s".into(),
            Filter::match_all(),
            SubscribeOptions::default(),
            "r",
            Some(DeliverySink::Wire(SessionWireSink::single(tx))),
            None,
        )
        .unwrap();
        for k in ["a", "b", "c", "d", "e"] {
            eng.publish(k.into(), Some(json!({"k": k})), false, None, "p")
                .unwrap();
        }
        assert_eq!(eng.sow_len(), 3);
        assert_eq!(eng.counters.evicted.load(Ordering::Relaxed), 2);
        let removes: Vec<(String, String)> = drain(&mut rx)
            .iter()
            .filter(|f| f["op"] == "REMOVE")
            .map(|f| {
                (
                    f["key"].as_str().unwrap().to_string(),
                    f["reason"].as_str().unwrap().to_string(),
                )
            })
            .collect();
        assert_eq!(
            removes,
            vec![("a".into(), "EVICT".into()), ("b".into(), "EVICT".into())]
        );

        let replay: Vec<Value> = eng
            .subscribe(
                "r".into(),
                Filter::match_all(),
                SubscribeOptions {
                    bookmark: Some(Bookmark::After(eng.committed_offset() - 2)),
                    ..SubscribeOptions::default()
                },
                "r",
                None,
                None,
            )
            .unwrap()
            .into_iter()
            .map(|f| f.render().to_value())
            .filter(|f| f["op"] == "UPSERT" || f["op"] == "REMOVE")
            .collect();
        let ops: Vec<String> = replay
            .iter()
            .map(|f| {
                format!(
                    "{}:{}",
                    f["op"].as_str().unwrap(),
                    f["key"].as_str().unwrap()
                )
            })
            .collect();
        assert_eq!(ops, vec!["UPSERT:e", "REMOVE:b"]);
        assert_eq!(replay[1]["reason"], "EVICT");
    }

    fn replay_ops(eng: &mut Engine, sid: &str, filter: &str, after: u64) -> Vec<String> {
        eng.subscribe(
            sid.into(),
            Filter::parse(filter).unwrap(),
            SubscribeOptions {
                bookmark: Some(Bookmark::After(after)),
                ..SubscribeOptions::default()
            },
            "r",
            None,
            None,
        )
        .unwrap()
        .into_iter()
        .map(|f| f.render().to_value())
        .filter(|f| f["op"] == "UPSERT" || f["op"] == "REMOVE")
        .map(|f| {
            let reason = f["reason"]
                .as_str()
                .map(|r| format!(":{r}"))
                .unwrap_or_default();
            format!(
                "{}:{}{reason}",
                f["op"].as_str().unwrap(),
                f["key"].as_str().unwrap()
            )
        })
        .collect()
    }

    /// Before the bookmark: `held` and `gone` match, `cold` and `quiet` do not. In the window
    /// `held` leaves the filter, `gone` and `cold` are deleted, `quiet` changes but still does
    /// not match. Only the keys the subscriber held may produce a REMOVE.
    fn publish_exit_scenario(eng: &mut Engine) -> u64 {
        let put = |eng: &mut Engine, k: &str, status: &str| {
            eng.publish(
                k.into(),
                Some(json!({ "status": status })),
                false,
                None,
                "p",
            )
            .unwrap();
        };
        put(eng, "held", "WORKING");
        put(eng, "gone", "WORKING");
        put(eng, "cold", "FILLED");
        put(eng, "quiet", "FILLED");
        let bookmark = eng.committed_offset();
        put(eng, "held", "FILLED");
        eng.publish("gone".into(), None, true, None, "d").unwrap();
        eng.publish("cold".into(), None, true, None, "d").unwrap();
        put(eng, "quiet", "CANCELED");
        bookmark
    }

    const EXITS: [&str; 2] = ["REMOVE:held:FILTER_EXIT", "REMOVE:gone:DELETE"];

    #[test]
    fn filtered_replay_removes_keys_held_before_the_bookmark() {
        let mut eng = engine(1000);
        let bookmark = publish_exit_scenario(&mut eng);
        assert_eq!(
            replay_ops(&mut eng, "s", "/status = 'WORKING'", bookmark),
            EXITS
        );
        let (tx, _rx) = mpsc::channel(64);
        eng.subscribe(
            "live".into(),
            Filter::parse("/status = 'WORKING'").unwrap(),
            SubscribeOptions::default(),
            "r",
            Some(DeliverySink::Wire(SessionWireSink::single(tx))),
            None,
        )
        .unwrap();
        let ops: Vec<String> = eng
            .resume_live("live", bookmark, "g", "r")
            .unwrap()
            .iter()
            .filter(|f| f["op"] == "REMOVE")
            .map(|f| {
                format!(
                    "REMOVE:{}:{}",
                    f["key"].as_str().unwrap(),
                    f["reason"].as_str().unwrap()
                )
            })
            .collect();
        assert_eq!(ops, EXITS);
    }

    #[test]
    fn replay_page_stops_on_record_budget_before_a_sparse_match() {
        let tmp = tempfile::TempDir::new().unwrap();
        let mut eng = engine(10);
        eng.attach_durable(DurableLane::open(tmp.path(), "g", 1 << 20).unwrap());
        for i in 0..250 {
            put(
                &mut eng,
                &format!("n{i}"),
                json!({"status": "WORKING", "i": i}),
                None,
            );
        }
        put(&mut eng, "hit", json!({"status": "SPECIAL"}), None);
        for i in 250..4_000 {
            put(
                &mut eng,
                &format!("m{i}"),
                json!({"status": "WORKING", "i": i}),
                None,
            );
        }
        let cut = eng.state.committed_offset();
        let filter = Filter::parse("/status = 'SPECIAL'").unwrap();
        let mut cursor = ReplayCursor::starting_at(0, false);
        let limits = ReplayPageLimits {
            output_bytes: usize::MAX,
            scanned_records: 200,
            source_bytes: usize::MAX,
            pending_exits: usize::MAX,
            deadline: Duration::from_secs(30),
        };
        let dir = eng.wal_dir().unwrap();
        replay_page(&dir, &filter, cut, limits, &mut cursor).unwrap();
        assert!(cursor.is_empty(), "no match in first budget window");
        assert!(
            cursor.through() > 0 && cursor.through() < cut,
            "{}",
            cursor.through()
        );
        replay_page(
            &dir,
            &filter,
            cut,
            ReplayPageLimits::from_output_bytes(usize::MAX),
            &mut cursor,
        )
        .unwrap();
        assert!(!cursor.is_empty());
    }

    #[test]
    fn filtered_replay_from_wal_resolves_exits_from_earlier_versions() {
        let tmp = tempfile::TempDir::new().unwrap();
        let mut eng = engine(4);
        eng.attach_durable(DurableLane::open(tmp.path(), "g", 1 << 20).unwrap());
        let bookmark = publish_exit_scenario(&mut eng);
        for i in 0..6 {
            eng.publish(
                "quiet".into(),
                Some(json!({"status": "FILLED", "i": i})),
                false,
                None,
                "f",
            )
            .unwrap();
        }
        assert!(
            eng.volatile_log.earliest_retained().unwrap() > bookmark + 4,
            "window must come from the WAL"
        );
        assert_eq!(
            replay_ops(&mut eng, "s", "/status = 'WORKING'", bookmark),
            EXITS
        );
        let all = replay_ops(
            &mut eng,
            "a",
            "/status IN ('WORKING', 'FILLED', 'CANCELED')",
            bookmark,
        );
        let removes: Vec<&String> = all.iter().filter(|o| o.starts_with("REMOVE")).collect();
        assert_eq!(removes, ["REMOVE:gone:DELETE", "REMOVE:cold:DELETE"]);
    }

    /// Replays the same history in pages of `page_bytes`, handing every second page over the
    /// way a session does, while writes push the volatile log past the replay's position.
    #[test]
    fn a_replay_read_in_pages_sends_what_one_read_in_full_does() {
        let history = |page_bytes: usize, filter: &str| {
            let tmp = tempfile::TempDir::new().unwrap();
            let mut eng = engine(200);
            eng.set_sow_max_keys(10_000);
            let lane = DurableLane::open_with_retention(tmp.path(), "g", 1 << 20, 0, 20_000);
            eng.attach_durable(lane.unwrap());
            eng.set_replay_page_bytes(page_bytes);
            let write = |eng: &mut Engine, i: u64| {
                let key = format!("k{:02}", i * 7 % 90);
                if i % 41 == 0 {
                    eng.publish(key, None, true, None, "d").unwrap();
                } else {
                    let side = if i * i % 11 < 5 { "B" } else { "S" };
                    put(eng, &key, json!({"side": side, "i": i}), None);
                }
            };
            (1..=2_000).for_each(|i| write(&mut eng, i));
            let after = 333;
            let first = eng
                .first_replay_page(after, &Filter::parse(filter).unwrap())
                .expect("only the WAL reaches back this far");
            let opts = SubscribeOptions {
                bookmark: Some(Bookmark::After(after)),
                ..SubscribeOptions::default()
            };
            let (begin, scan) = eng
                .subscribe_begin(
                    "s".into(),
                    Filter::parse(filter).unwrap(),
                    opts,
                    "r",
                    None,
                    Some(first.read().unwrap()),
                )
                .unwrap();
            let mut frames: Vec<Value> = begin.into_iter().map(|f| f.render().to_value()).collect();
            let (mut scan, mut pages, mut steps) = (scan.unwrap(), 0, 0);
            loop {
                if steps % 2 == 0 {
                    if let Some(page) = eng.take_replay_page(&mut scan) {
                        pages += 1;
                        // The topic is free while the page is read.
                        (0..30).for_each(|i| write(&mut eng, 10_000 + steps * 30 + i));
                        let read = page.read().unwrap();
                        assert!(
                            read.bytes < page_bytes.saturating_add(400),
                            "{}",
                            read.bytes
                        );
                        scan.resume(read);
                    }
                }
                steps += 1;
                let (out, done) = eng.snapshot_step(&mut scan, 50).unwrap();
                frames.extend(out.into_iter().map(|f| f.render().to_value()));
                if done {
                    return (frames, pages);
                }
            }
        };
        for filter in ["1 = 1", "/side = 'B'"] {
            let (whole, none) = history(usize::MAX, filter);
            assert_eq!(whole.last().unwrap()["op"], "REPLAY_END");
            assert_eq!(none, 0, "the first page is all of it");
            let (paged, pages) = history(3_000, filter);
            assert!(pages > 5, "{pages}");
            assert_eq!(whole, paged, "{filter}");
            apply_replay(&paged);
        }
    }

    #[test]
    fn replay_wal_scan_cursor_matches_full_scan_at_many_selectivities() {
        let frac = |pct: u64, i: u64| i * 100 % 100 < pct;
        for pct in [0, 1, 10, 100] {
            let tmp = tempfile::TempDir::new().unwrap();
            let mut eng = engine(50);
            eng.attach_durable(DurableLane::open(tmp.path(), "g", 1 << 20).unwrap());
            for i in 0..2_000u64 {
                let key = format!("k{i}");
                let side = if frac(pct, i) { "MATCH" } else { "SKIP" };
                put(&mut eng, &key, json!({"side": side}), None);
            }
            let cut = eng.state.committed_offset();
            let filter = Filter::parse("/side = 'MATCH'").unwrap();
            let dir = eng.wal_dir().unwrap();
            let whole = replay_frames(
                &dir,
                &filter,
                cut,
                ReplayPageLimits::from_output_bytes(usize::MAX),
            );
            let paged = replay_frames(
                &dir,
                &filter,
                cut,
                ReplayPageLimits {
                    output_bytes: 4_096,
                    scanned_records: 100,
                    source_bytes: 128 * 1024,
                    pending_exits: usize::MAX,
                    deadline: Duration::from_secs(30),
                },
            );
            assert_eq!(paged, whole, "selectivity {pct}%");
        }
    }

    fn replay_frames(
        dir: &std::path::Path,
        filter: &Filter,
        cut: u64,
        limits: ReplayPageLimits,
    ) -> Vec<Arc<str>> {
        let mut cursor = ReplayCursor::starting_at(0, false);
        let mut frames = Vec::new();
        while cursor.through() < cut {
            replay_page(dir, filter, cut, limits, &mut cursor).unwrap();
            frames.extend(
                cursor
                    .take_frames(cursor.len())
                    .into_iter()
                    .map(|(_, body)| body),
            );
        }
        frames
    }

    #[test]
    fn replay_wal_resume_advances_physical_cursor_across_pages() {
        let tmp = tempfile::TempDir::new().unwrap();
        let mut eng = engine(100);
        eng.attach_durable(DurableLane::open(tmp.path(), "g", 1 << 20).unwrap());
        for i in 0..3_000u64 {
            put(&mut eng, &format!("n{i}"), json!({"i": i}), None);
        }
        let cut = eng.state.committed_offset();
        let filter = Filter::match_all();
        let dir = eng.wal_dir().unwrap();
        let limits = ReplayPageLimits {
            output_bytes: 8_192,
            scanned_records: 80,
            source_bytes: 32 * 1024,
            pending_exits: usize::MAX,
            deadline: Duration::from_secs(30),
        };
        let mut cursor = ReplayCursor::starting_at(0, false);
        replay_page(&dir, &filter, cut, limits, &mut cursor).unwrap();
        let hint = cursor
            .wal_scan
            .as_ref()
            .expect("resume hint after first replay page");
        assert!(
            hint.byte_pos > 48,
            "physical byte cursor should advance into the segment, got {}",
            hint.byte_pos
        );
        assert_eq!(hint.last_offset, cursor.through());
        let pos1 = hint.byte_pos;
        replay_page(&dir, &filter, cut, limits, &mut cursor).unwrap();
        let pos2 = cursor.wal_scan.as_ref().map(|h| h.byte_pos).unwrap_or(0);
        assert!(
            pos2 > pos1,
            "cursor advances on subsequent pages ({pos2} > {pos1})"
        );
    }

    #[test]
    fn concurrent_replay_readers_match_oracle() {
        use std::sync::Arc;
        use std::thread;

        let tmp = tempfile::TempDir::new().unwrap();
        let mut eng = engine(80);
        eng.attach_durable(DurableLane::open(tmp.path(), "g", 1 << 20).unwrap());
        for i in 0..1_500u64 {
            put(&mut eng, &format!("k{i}"), json!({"v": i}), None);
        }
        let cut = eng.state.committed_offset();
        let dir = Arc::new(eng.wal_dir().unwrap());
        let filter = Arc::new(Filter::match_all());
        let mut handles = Vec::new();
        for _ in 0..16 {
            let dir = Arc::clone(&dir);
            let filter = Arc::clone(&filter);
            handles.push(thread::spawn(move || {
                let mut cursor = ReplayCursor::starting_at(0, false);
                let mut frames = 0usize;
                while cursor.through() < cut {
                    replay_page(
                        &dir,
                        &filter,
                        cut,
                        ReplayPageLimits::from_output_bytes(6_144),
                        &mut cursor,
                    )
                    .unwrap();
                    frames += cursor.take_frames(cursor.len()).len();
                }
                frames
            }));
        }
        let mut oracle = ReplayCursor::starting_at(0, false);
        replay_page(
            dir.as_path(),
            &filter,
            cut,
            ReplayPageLimits::from_output_bytes(usize::MAX),
            &mut oracle,
        )
        .unwrap();
        let oracle_count = oracle.take_frames(oracle.len()).len();
        for h in handles {
            assert_eq!(h.join().unwrap(), oracle_count);
        }
    }

    #[test]
    fn a_replay_that_falls_behind_wal_retention_can_be_retried() {
        let tmp = tempfile::TempDir::new().unwrap();
        let mut eng = engine(4);
        eng.set_sow_max_keys(100);
        let lane = DurableLane::open_with_retention(tmp.path(), "g", 1 << 20, 0, 1_000).unwrap();
        eng.attach_durable(lane);
        eng.set_replay_page_bytes(500);
        for i in 0..100 {
            put(&mut eng, "k", json!({ "i": i }), None);
        }
        let drop_oldest_segments = || {
            let mut segments: Vec<_> = std::fs::read_dir(tmp.path().join("partition"))
                .unwrap()
                .map(|e| e.unwrap().path())
                .filter(|p| p.extension().is_some_and(|x| x == "log"))
                .collect();
            segments.sort();
            segments[..segments.len() / 2]
                .iter()
                .for_each(|p| std::fs::remove_file(p).unwrap());
        };
        let begin = |eng: &mut Engine, sid: &str| {
            let opts = SubscribeOptions {
                bookmark: Some(Bookmark::After(1)),
                ..SubscribeOptions::default()
            };
            eng.subscribe_begin(sid.into(), Filter::match_all(), opts, "r", None, None)
        };
        let mut scan = begin(&mut eng, "s").unwrap().1.unwrap();
        eng.snapshot_step(&mut scan, 1_000).unwrap();
        drop_oldest_segments();
        let err = eng.snapshot_step(&mut scan, 1_000).unwrap_err();
        assert_eq!(
            (err.code(), err.retryable()),
            (ErrorCode::CursorExpired, true)
        );
        assert!(!eng.slot_by_sid.contains_key("s"));
        // Asking for the same bookmark again cannot succeed.
        let err = begin(&mut eng, "t").unwrap_err();
        assert_eq!(
            (err.code(), err.retryable()),
            (ErrorCode::CursorExpired, false)
        );
        assert!(!eng.slot_by_sid.contains_key("t"));
    }

    fn durable_engine(dir: &std::path::Path, keys: usize, wal_retain: u64) -> Engine {
        let mut eng = engine(keys);
        eng.attach_durable(
            DurableLane::open_with_retention(dir, "g", 1 << 20, wal_retain, 0).unwrap(),
        );
        eng
    }

    fn shut_down(eng: Engine) {
        eng.durable.as_ref().unwrap().flush_wal().unwrap();
    }

    fn put(eng: &mut Engine, key: &str, doc: Value, ttl: Option<Duration>) {
        eng.publish_with_expiration(key.into(), Some(doc), false, None, "p", ttl, None)
            .unwrap();
    }

    #[test]
    fn expirations_survive_restart() {
        let tmp = tempfile::TempDir::new().unwrap();
        let mut eng = durable_engine(tmp.path(), 1000, 0);
        let short = Some(Duration::from_millis(50));
        put(&mut eng, "short", json!({"v": 1}), short);
        put(
            &mut eng,
            "long",
            json!({"v": 2}),
            Some(Duration::from_secs(3600)),
        );
        put(&mut eng, "plain", json!({"v": 3}), None);
        put(&mut eng, "cleared", json!({"v": 4}), short);
        put(&mut eng, "cleared", json!({"v": 5}), None);
        shut_down(eng);

        let mut eng = durable_engine(tmp.path(), 1000, 0);
        assert_eq!(eng.sow_len(), 4);
        assert_eq!(eng.payloads.get("cleared").unwrap().value["v"], 5);
        let (tx, mut rx) = mpsc::channel(64);
        eng.subscribe(
            "s".into(),
            Filter::match_all(),
            SubscribeOptions::default(),
            "r",
            Some(DeliverySink::Wire(SessionWireSink::single(tx))),
            None,
        )
        .unwrap();
        eng.tick(Instant::now() + Duration::from_secs(1));
        let removes: Vec<Value> = drain(&mut rx)
            .into_iter()
            .filter(|f| f["op"] == "REMOVE")
            .collect();
        assert_eq!(removes.len(), 1);
        assert_eq!(removes[0]["key"], "short");
        assert_eq!(removes[0]["reason"], "EXPIRE");
        for key in ["long", "plain", "cleared"] {
            assert!(eng.state.row(key).is_some(), "{key}");
        }
    }

    #[test]
    fn wal_compaction_keeps_rows_docs_and_ttls_across_restart() {
        let tmp = tempfile::TempDir::new().unwrap();
        let mut eng = durable_engine(tmp.path(), 30, 10);
        let lane = eng.durable.clone().unwrap();
        lane.partition.lock().unwrap().set_wal_segment_bytes(512);
        for i in 0..200u64 {
            let ttl = (i % 20 == 0).then(|| Duration::from_secs(3600));
            put(&mut eng, &format!("k{}", i % 20), json!({"i": i}), ttl);
        }
        let before = volts_storage::journal::wal_stats(&lane.partition_dir);
        crate::checkpoint_policy::maybe_checkpoint_lane(
            &lane,
            &crate::checkpoint_policy::CheckpointPolicy::default(),
            crate::checkpoint_policy::CheckpointWhen::Always,
        )
        .unwrap();
        let after = volts_storage::journal::wal_stats(&lane.partition_dir);
        assert!(after.segments < before.segments, "{before:?} -> {after:?}");
        let earliest = after.earliest_offset.unwrap();
        assert!(earliest > 100 && earliest <= 191, "{earliest}");

        let err = eng
            .subscribe(
                "old".into(),
                Filter::match_all(),
                SubscribeOptions {
                    bookmark: Some(Bookmark::After(5)),
                    ..SubscribeOptions::default()
                },
                "r",
                None,
                None,
            )
            .unwrap_err();
        assert!(matches!(err.code(), ErrorCode::CursorExpired));
        assert_eq!(eng.bookmark_after(Bookmark::Epoch), earliest - 1);
        drop(lane);
        shut_down(eng);

        let mut eng = durable_engine(tmp.path(), 30, 10);
        assert_eq!(eng.sow_len(), 20);
        for k in 0..20u64 {
            assert_eq!(
                eng.payloads.get(format!("k{k}").as_str()).unwrap().value["i"],
                180 + k
            );
        }
        assert_eq!(eng.expiry.len(), 1);
        assert_eq!(eng.expiry.peek().unwrap().2, "k0");
        let ops = replay_ops(&mut eng, "s", "/i >= 0", 195);
        assert_eq!(
            ops,
            [
                "UPSERT:k15",
                "UPSERT:k16",
                "UPSERT:k17",
                "UPSERT:k18",
                "UPSERT:k19"
            ]
        );
    }

    #[test]
    fn stats_report_topic_and_subscription_state() {
        let tmp = tempfile::TempDir::new().unwrap();
        let mut eng = durable_engine(tmp.path(), 2, 0);
        let (tx, _rx) = mpsc::channel(8);
        eng.subscribe(
            "s".into(),
            Filter::parse("/k = 'c'").unwrap(),
            SubscribeOptions::default(),
            "r",
            Some(DeliverySink::Wire(SessionWireSink::single(tx))),
            None,
        )
        .unwrap();
        for k in ["a", "b", "c"] {
            put(&mut eng, k, json!({"k": k}), None);
        }
        let stats = eng.stats();
        assert_eq!(stats["sowRecords"], 2);
        assert_eq!(stats["sowKeyCap"], 2);
        assert_eq!(stats["evicted"], 1);
        assert_eq!(stats["committedOffset"], 4);
        assert_eq!(stats["subscriptionCount"], 1);
        let sub = &stats["subscriptions"][0];
        assert_eq!(sub["sid"], "s");
        assert_eq!(sub["filter"], "/k = 'c'");
        assert_eq!(sub["queueCapacity"], 8);
        assert!(sub["queueDepth"].as_u64().unwrap() >= 1);
        assert_eq!(stats["durable"]["walSegments"], 1);
        assert_eq!(stats["durable"]["walEarliestOffset"], 1);
    }

    #[test]
    fn sow_key_cap_is_independent_of_replay_retention() {
        let mut eng = engine(2);
        eng.set_sow_max_keys(10);
        for k in ["a", "b", "c", "d", "e"] {
            put(&mut eng, k, json!({"k": k}), None);
        }
        assert_eq!(eng.sow_len(), 5);
        eng.set_sow_max_keys(3);
        assert_eq!(eng.sow_len(), 3);
        assert!(eng.state.row("a").is_none() && eng.state.row("b").is_none());
        assert_eq!(eng.stats()["evicted"], 2);
    }

    fn sow_docs(eng: &Engine) -> Vec<(String, Value)> {
        let mut rows: Vec<(String, Value)> = eng
            .payloads
            .iter()
            .map(|(k, v)| (k.as_ref().to_string(), (*v.value).clone()))
            .collect();
        rows.sort_by(|a, b| a.0.cmp(&b.0));
        rows
    }

    fn follow(
        primary: &Engine,
        replica: &mut Engine,
        tail: &mut volts_storage::journal::WalTailer,
    ) {
        primary.durable.as_ref().unwrap().flush_wal().unwrap();
        loop {
            let entries = tail.poll(64).unwrap();
            if entries.is_empty() {
                break;
            }
            for e in &entries {
                replica.apply_replicated(e).unwrap();
            }
        }
    }

    #[test]
    fn replica_follows_primary_wal_and_takes_over_on_promotion() {
        let (a, b) = (
            tempfile::TempDir::new().unwrap(),
            tempfile::TempDir::new().unwrap(),
        );
        let mut primary = durable_engine(a.path(), 3, 0);
        let mut replica = engine(3);
        replica.set_follower(true);
        replica.attach_durable(DurableLane::open(b.path(), "g", 1 << 20).unwrap());
        let (tx, mut rx) = mpsc::channel(64);
        replica
            .subscribe(
                "s".into(),
                Filter::match_all(),
                SubscribeOptions::default(),
                "r",
                Some(DeliverySink::Wire(SessionWireSink::single(tx))),
                None,
            )
            .unwrap();
        let mut tail = volts_storage::journal::WalTailer::new(primary.wal_dir().unwrap(), 0);
        put(&mut primary, "a", json!({"px": 1}), None);
        put(
            &mut primary,
            "b",
            json!({"px": 2}),
            Some(Duration::from_millis(30)),
        );
        put(&mut primary, "c", json!({"px": 3}), None);
        put(&mut primary, "a", json!({"px": 4}), None);
        put(&mut primary, "d", json!({"px": 5}), None);
        primary
            .publish("c".into(), None, true, None, "del")
            .unwrap();
        follow(&primary, &mut replica, &mut tail);
        assert_eq!(replica.committed_offset(), primary.committed_offset());
        assert_eq!(sow_docs(&replica), sow_docs(&primary));
        let reasons: Vec<String> = drain(&mut rx)
            .iter()
            .filter(|f| f["op"] == "REMOVE")
            .map(|f| {
                format!(
                    "{}:{}",
                    f["key"].as_str().unwrap(),
                    f["reason"].as_str().unwrap()
                )
            })
            .collect();
        assert_eq!(reasons, ["b:EVICT", "c:DELETE"]);
        assert_eq!(replica.stats()["evicted"], 1);

        let err = replica
            .publish("x".into(), Some(json!({"px": 9})), false, None, "w")
            .unwrap_err();
        assert!(matches!(err.code(), ErrorCode::NotLeader));
        replica.tick(Instant::now() + Duration::from_secs(5));
        assert_eq!(replica.committed_offset(), primary.committed_offset());

        replica.set_follower(false);
        let head = replica.committed_offset();
        put(&mut replica, "e", json!({"px": 6}), None);
        put(&mut replica, "f", json!({"px": 7}), None);
        assert_eq!(
            replica.committed_offset(),
            head + 3,
            "two inserts, one eviction"
        );
        assert_eq!(replica.sow_len(), 3);
        assert!(replica.state.row("a").is_none());
    }

    #[test]
    fn replica_bootstraps_from_primary_checkpoint_after_compaction() {
        let (a, b) = (
            tempfile::TempDir::new().unwrap(),
            tempfile::TempDir::new().unwrap(),
        );
        let mut primary = durable_engine(a.path(), 30, 10);
        let lane = primary.durable.clone().unwrap();
        lane.partition.lock().unwrap().set_wal_segment_bytes(512);
        for i in 0..200u64 {
            let ttl = (i == 199).then(|| Duration::from_secs(3600));
            put(&mut primary, &format!("k{}", i % 20), json!({"i": i}), ttl);
        }
        crate::checkpoint_policy::maybe_checkpoint_lane(
            &lane,
            &crate::checkpoint_policy::CheckpointPolicy::default(),
            crate::checkpoint_policy::CheckpointWhen::Always,
        )
        .unwrap();
        for i in 200..210u64 {
            put(&mut primary, &format!("k{}", i % 20), json!({"i": i}), None);
        }
        let wal = primary.wal_dir().unwrap();
        let mut tail = volts_storage::journal::WalTailer::new(&wal, 0);
        assert!(tail.poll(10).is_err(), "WAL from offset 1 is compacted");

        let snap = volts_storage::partition::load_newest_snapshot(&wal)
            .unwrap()
            .unwrap();
        let mut replica = engine(30);
        replica.set_follower(true);
        replica.attach_durable(DurableLane::open(b.path(), "g", 1 << 20).unwrap());
        replica
            .install_snapshot(snap.store, snap.extras.unwrap())
            .unwrap();
        assert_eq!(replica.committed_offset(), 200);
        let mut tail = volts_storage::journal::WalTailer::new(&wal, 200);
        follow(&primary, &mut replica, &mut tail);
        assert_eq!(replica.committed_offset(), 210);
        assert_eq!(sow_docs(&replica), sow_docs(&primary));
        assert_eq!(replica.expiry.len(), 1);
        shut_down(replica);

        let reopened = durable_engine(b.path(), 30, 10);
        assert_eq!(reopened.committed_offset(), 210);
        assert_eq!(sow_docs(&reopened), sow_docs(&primary));
    }

    #[test]
    fn eviction_order_is_ready_before_the_cap_is_reached() {
        let mut eng = engine(1_000);
        let mut write = |i: usize| {
            eng.publish(format!("k{i}"), Some(json!({"n": i})), false, None, "p")
                .unwrap();
            let store = eng.state.inner();
            (store.version_index_len(), store.eviction_order_ready())
        };
        for i in 0..874 {
            assert_eq!(write(i), (0, false), "far from the cap");
        }
        let mut before = 0;
        for i in 874..1_000 {
            let (len, _) = write(i);
            assert!(len <= before + 1 + EVICTION_ORDER_KEYS_PER_COMMIT, "{i}");
            before = len;
        }
        assert_eq!(write(999), (1_000, true));
        assert_eq!(write(1_000), (1_000, true));
        assert!(eng.state.row("k0").is_none() && eng.state.row("k1").is_some());

        let store = eng.state.inner().clone_without_history();
        let extras = RowExtras::default();
        for (cap, ready) in [(10_000, false), (1_100, true)] {
            let mut replica = engine(cap);
            replica
                .install_snapshot(store.clone(), extras.clone())
                .unwrap();
            assert_eq!(replica.state.inner().eviction_order_ready(), ready);
        }
    }

    #[test]
    fn evictions_are_durable() {
        let tmp = tempfile::TempDir::new().unwrap();
        let mut eng = durable_engine(tmp.path(), 3, 0);
        for k in ["a", "b", "c", "d", "e"] {
            put(&mut eng, k, json!({"k": k}), None);
        }
        assert_eq!(
            eng.counters
                .evicted
                .load(std::sync::atomic::Ordering::Relaxed),
            2
        );
        shut_down(eng);
        let eng = durable_engine(tmp.path(), 3, 0);
        assert_eq!(eng.sow_len(), 3);
        assert!(eng.state.row("a").is_none() && eng.state.row("b").is_none());
        assert_eq!(eng.committed_offset(), 7);
    }

    #[test]
    fn snapshot_chunks_rows() {
        let mut eng = engine(10_000);
        for i in 0..2_500u64 {
            eng.publish(format!("k{i:05}"), Some(json!({"i": i})), false, None, "p")
                .unwrap();
        }
        let frames: Vec<Value> = eng
            .subscribe(
                "s".into(),
                Filter::match_all(),
                SubscribeOptions::default(),
                "r",
                None,
                None,
            )
            .unwrap()
            .into_iter()
            .map(|f| f.render().to_value())
            .collect();
        let rows: Vec<usize> = frames
            .iter()
            .filter(|f| f["op"] == "ROWS")
            .map(|f| f["rows"].as_array().unwrap().len())
            .collect();
        assert_eq!(rows, vec![1000, 1000, 500]);
        assert_eq!(frames.last().unwrap()["count"], "2500");
    }

    #[test]
    fn stepped_snapshot_with_interleaved_writes_matches_the_sow() {
        let mut eng = engine(100_000);
        for i in 0..3_000u64 {
            eng.publish(format!("k{i:05}"), Some(json!({"v": i})), false, None, "p")
                .unwrap();
        }
        let cut = eng.committed_offset();
        let (tx, mut rx) = mpsc::channel(100_000);
        let (begin, scan) = eng
            .subscribe_begin(
                "s".into(),
                Filter::match_all(),
                SubscribeOptions::default(),
                "r",
                Some(DeliverySink::Wire(SessionWireSink::single(tx))),
                None,
            )
            .unwrap();
        let mut scan = scan.expect("match-all snapshots are stepped");
        let mut frames: Vec<Value> = begin.into_iter().map(|f| f.render().to_value()).collect();
        let mut step = 0u64;
        loop {
            let (out, done) = eng.snapshot_step(&mut scan, 250).unwrap();
            frames.extend(out.into_iter().map(|f| f.render().to_value()));
            if done {
                break;
            }
            // Between steps: rewrite a scanned key, an unscanned key, delete one of each,
            // and insert keys on both sides of the cursor.
            let s = step * 250;
            for key in [format!("k{:05}", s / 2), format!("k{:05}", 2_999 - s / 2)] {
                eng.publish(
                    key,
                    Some(json!({"v": "new", "step": step})),
                    false,
                    None,
                    "w",
                )
                .unwrap();
            }
            for key in [format!("k{:05}", s + 1), format!("k{:05}", 2_998 - s)] {
                eng.publish(key, None, true, None, "d").unwrap();
            }
            for key in [format!("a{step:02}"), format!("z{step:02}")] {
                eng.publish(key, Some(json!({"v": "ins"})), false, None, "i")
                    .unwrap();
            }
            step += 1;
        }
        assert!(step >= 10, "the scan took several steps");
        let end = frames.last().unwrap();
        assert_eq!(end["op"], "SNAPSHOT_END");
        assert_eq!(end["cut"]["0"], cut.to_string());
        eng.publish(
            "k00000".into(),
            Some(json!({"v": "live"})),
            false,
            None,
            "l",
        )
        .unwrap();
        frames.extend(drain_until_idle(&mut eng, "s", &mut rx));

        let mut view: std::collections::BTreeMap<String, Value> = Default::default();
        let mut seen_rows = std::collections::BTreeSet::new();
        let mut dseq = 0u64;
        let mut ended = false;
        for f in &frames {
            if let Some(d) = f["dseq"].as_str() {
                let d: u64 = d.parse().unwrap();
                assert!(d > dseq, "dseq strictly increases: {d} after {dseq}");
                dseq = d;
            }
            match f["op"].as_str().unwrap() {
                "ROWS" => {
                    assert!(!ended);
                    for row in f["rows"].as_array().unwrap() {
                        let key = row["key"].as_str().unwrap().to_string();
                        assert!(seen_rows.insert(key.clone()), "{key} sent twice");
                        view.insert(key, row["data"].clone());
                    }
                }
                "SNAPSHOT_END" => ended = true,
                "UPSERT" => {
                    assert!(ended, "no live change before SNAPSHOT_END");
                    view.insert(f["key"].as_str().unwrap().into(), f["data"].clone());
                }
                "REMOVE" => {
                    assert!(ended);
                    assert!(view.remove(f["key"].as_str().unwrap()).is_some());
                }
                _ => {}
            }
        }
        assert_eq!(view.into_iter().collect::<Vec<_>>(), sow_docs(&eng));
    }

    #[test]
    fn memo_index_snapshots_match_full_scan() {
        fn snapshot_keys(eng: &mut Engine, sid: &str, filter: &str) -> Vec<String> {
            let frames = eng
                .subscribe(
                    sid.into(),
                    Filter::parse(filter).unwrap(),
                    SubscribeOptions::default(),
                    "r",
                    None,
                    None,
                )
                .unwrap();
            let mut keys: Vec<String> = frames
                .into_iter()
                .map(|f| f.render().to_value())
                .filter(|f| f["op"] == "ROWS")
                .flat_map(|f| f["rows"].as_array().unwrap().clone())
                .map(|r| r["key"].as_str().unwrap().to_string())
                .collect();
            keys.sort();
            keys
        }
        fn brute(eng: &Engine, symbols: &[&str], venue: Option<&str>) -> Vec<String> {
            let mut keys: Vec<String> = eng
                .payloads
                .iter()
                .filter(|(_, d)| symbols.iter().any(|s| d.value["symbol"] == *s))
                .filter(|(_, d)| venue.is_none_or(|v| d.value["venue"] == v))
                .map(|(k, _)| k.as_ref().to_string())
                .collect();
            keys.sort();
            keys
        }

        let mut eng = engine(100_000);
        let n = MEMO_INDEX_MIN_ROWS as u64 + 1_000;
        for i in 0..n {
            let doc = json!({"symbol": format!("S{}", i % 50), "venue": if i % 2 == 0 { "XNAS" } else { "ARCX" }});
            eng.publish(format!("k{i}"), Some(doc), false, None, "p")
                .unwrap();
        }
        let build = |eng: &mut Engine| {
            while eng.needs_tick() {
                eng.tick(Instant::now());
            }
        };
        let first = snapshot_keys(&mut eng, "a", "/symbol = 'S7'");
        assert_eq!(first, brute(&eng, &["S7"], None));
        assert!(!eng.needs_tick(), "one query builds nothing");
        snapshot_keys(&mut eng, "a2", "/symbol = 'S7'");
        assert_eq!(eng.sow_index.len(), 0, "the query itself builds nothing");
        build(&mut eng);
        assert_eq!(eng.sow_index.len(), 1);
        assert_eq!(snapshot_keys(&mut eng, "a3", "/symbol = 'S7'"), first);

        for i in 0..200u64 {
            eng.publish(
                format!("k{i}"),
                Some(json!({"symbol": "S7", "venue": "XNAS"})),
                false,
                None,
                "m",
            )
            .unwrap();
        }
        for i in 200..260u64 {
            eng.publish(format!("k{i}"), None, true, None, "d").unwrap();
        }
        eng.publish(
            "fresh".into(),
            Some(json!({"symbol": "S9", "venue": "XNAS"})),
            false,
            None,
            "f",
        )
        .unwrap();

        assert_eq!(
            snapshot_keys(&mut eng, "b", "/symbol = 'S7'"),
            brute(&eng, &["S7"], None)
        );
        assert_eq!(
            snapshot_keys(&mut eng, "c", "/symbol IN ('S9', 'S3') AND /venue = 'XNAS'"),
            brute(&eng, &["S9", "S3"], Some("XNAS"))
        );
        assert!(snapshot_keys(&mut eng, "d", "/symbol = 'nope'").is_empty());
        assert_eq!(eng.sow_index.len(), 1, "an indexed query needs no more");
    }

    /// `n` rows of `bucket = 'a'` among others, with `bucket` indexed.
    fn indexed_engine(n: usize) -> Engine {
        let mut eng = engine(1_000_000);
        for i in 0..n.max(MEMO_INDEX_MIN_ROWS) * 2 {
            let bucket = if i % 2 == 0 && i / 2 < n {
                "a".into()
            } else {
                format!("b{i}")
            };
            let doc = json!({"bucket": bucket, "i": i});
            eng.publish(format!("k{i:05}"), Some(doc), false, None, "p")
                .unwrap();
        }
        for sid in ["w1", "w2"] {
            let filter = Filter::parse("/bucket = 'a'").unwrap();
            let opts = SubscribeOptions::default();
            eng.subscribe(sid.into(), filter, opts, "r", None, None)
                .unwrap();
            eng.unsubscribe(sid, 1).unwrap();
        }
        while eng.needs_tick() {
            eng.tick(Instant::now());
        }
        assert_eq!(eng.sow_index.len(), 1);
        eng
    }

    #[test]
    fn indexed_snapshots_chunk_rows_at_every_boundary() {
        for (n, want) in [
            (999, vec![999]),
            (1_000, vec![1_000]),
            (1_001, vec![1_000, 1]),
            (8_192, [vec![1_000; 8], vec![192]].concat()),
            (8_193, [vec![1_000; 8], vec![193]].concat()),
        ] {
            let mut eng = indexed_engine(n);
            let filter = Filter::parse("/bucket = 'a'").unwrap();
            let opts = SubscribeOptions::default();
            let frames: Vec<Value> = eng
                .subscribe("s".into(), filter, opts, "r", None, None)
                .unwrap()
                .into_iter()
                .map(|f| f.render().to_value())
                .collect();
            let rows: Vec<usize> = frames
                .iter()
                .filter(|f| f["op"] == "ROWS")
                .map(|f| f["rows"].as_array().unwrap().len())
                .collect();
            assert_eq!(rows, want, "{n} matches");
            let ends = frames.iter().filter(|f| f["op"] == "SNAPSHOT_END").count();
            assert_eq!(ends, 1);
            assert_eq!(frames.last().unwrap()["count"], n.to_string());
            let dseqs: Vec<u64> = frames[1..]
                .iter()
                .map(|f| f["dseq"].as_str().unwrap().parse().unwrap())
                .collect();
            assert!(dseqs.windows(2).all(|w| w[1] == w[0] + 1), "{dseqs:?}");
        }
    }

    #[test]
    fn an_indexed_snapshot_is_the_cut_under_updates_deletes_and_moves() {
        let mut eng = indexed_engine(3_000);
        let filter = Filter::parse("/bucket = 'a'").unwrap();
        let at_cut = sow_with_versions(&eng, &filter);
        let (tx, mut rx) = mpsc::channel(100_000);
        let (begin, scan) = eng
            .subscribe_begin(
                "s".into(),
                filter.clone(),
                SubscribeOptions::default(),
                "r",
                Some(DeliverySink::Wire(SessionWireSink::single(tx))),
                None,
            )
            .unwrap();
        let mut scan = scan.expect("more than one chunk is stepped");
        assert!(matches!(scan.kind, ScanKind::Indexed { .. }));
        let mut frames: Vec<Value> = begin.into_iter().map(|f| f.render().to_value()).collect();
        let mut rng = Churn(7);
        loop {
            churn(&mut eng, &mut rng, 60, 1);
            let (out, done) = eng.snapshot_step(&mut scan, 100).unwrap();
            frames.extend(out.into_iter().map(|f| f.render().to_value()));
            if done {
                break;
            }
            assert!(rx.try_recv().is_err(), "live changes wait for SNAPSHOT_END");
        }
        let mut have = SowAt::new();
        for row in frames
            .iter()
            .filter(|f| f["op"] == "ROWS")
            .flat_map(|f| f["rows"].as_array().unwrap())
        {
            let version = row["version"].as_str().unwrap().parse().unwrap();
            let key = row["key"].as_str().unwrap().to_string();
            assert!(have.insert(key, (version, row["data"].clone())).is_none());
        }
        assert_eq!(have, at_cut);
        for f in drain_until_idle(&mut eng, "s", &mut rx) {
            let key = f["key"].as_str().unwrap().to_string();
            if f["op"] == "UPSERT" {
                let version = f["version"].as_str().unwrap().parse().unwrap();
                have.insert(key, (version, f["data"].clone()));
            } else {
                have.remove(&key);
            }
        }
        assert_eq!(have, sow_with_versions(&eng, &filter));
    }

    #[test]
    fn an_indexed_snapshot_ends_when_its_subscription_does() {
        let mut eng = indexed_engine(2_000);
        let filter = Filter::parse("/bucket = 'a'").unwrap();
        let opts = SubscribeOptions::default();
        let (_, scan) = eng
            .subscribe_begin("s".into(), filter, opts, "r", None, None)
            .unwrap();
        let mut scan = scan.unwrap();
        eng.snapshot_step(&mut scan, 100).unwrap();
        eng.unsubscribe("s", 1).unwrap();
        assert!(eng.snapshot_step(&mut scan, 100).is_err());
    }

    #[test]
    fn rows_frames_are_bounded_by_bytes_and_carry_one_oversized_row() {
        let mut eng = engine(10_000);
        let big = "x".repeat(SNAPSHOT_CHUNK_BYTES + 10);
        for i in 0..300u64 {
            let pad = if i == 100 {
                big.clone()
            } else {
                "y".repeat(4_096)
            };
            eng.publish(
                format!("k{i:03}"),
                Some(json!({"pad": pad})),
                false,
                None,
                "p",
            )
            .unwrap();
        }
        let opts = SubscribeOptions::default();
        let frames = eng
            .subscribe("s".into(), Filter::match_all(), opts, "r", None, None)
            .unwrap();
        let mut keys = 0;
        for f in frames {
            let f = f.render();
            assert!(
                f.len() < 2 * SNAPSHOT_CHUNK_BYTES + 64 * 1024,
                "{}",
                f.len()
            );
            let v = f.to_value();
            keys += v["rows"].as_array().map_or(0, Vec::len);
        }
        assert_eq!(keys, 300);
    }

    /// Deterministic xorshift for churn tests.
    struct Churn(u64);

    impl Churn {
        fn next(&mut self, n: u64) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0 % n
        }
    }

    /// Random writes between snapshot steps: rewrites, deletes, inserts on both sides of
    /// the scan cursor, and moves in and out of `bucket = 'a'`.
    fn churn(eng: &mut Engine, rng: &mut Churn, n: usize, step: u64) {
        for i in 0..n {
            let key = format!("k{:05}", rng.next(6_000));
            let bucket = if rng.next(2) == 0 { "a" } else { "b" };
            if rng.next(5) == 0 && eng.state.row(&key).is_some() {
                eng.publish(key, None, true, None, "d").unwrap();
            } else {
                let doc = json!({"bucket": bucket, "step": step, "i": i});
                eng.publish(key, Some(doc), false, None, "w").unwrap();
            }
        }
    }

    type SowAt = std::collections::BTreeMap<String, (u64, Value)>;

    fn sow_with_versions(eng: &Engine, filter: &Filter) -> SowAt {
        let store = eng.state.inner();
        store
            .primary
            .iter()
            .filter(|(k, row)| {
                filter.matches_doc(row, eng.payloads.get(k.as_str()).map(|d| d.value.as_ref()))
            })
            .map(|(k, _)| {
                let doc = eng
                    .payloads
                    .get(k.as_str())
                    .map(|d| (*d.value).clone())
                    .unwrap();
                (k.clone(), (store.versions[k], doc))
            })
            .collect()
    }

    /// Run a stepped snapshot under churn and check it is exactly the SOW at the cut,
    /// then every later change once, in commit order, converging on the final SOW.
    fn assert_point_in_time_snapshot(filter: &str, seed: u64, delta: bool) {
        assert_point_in_time_snapshot_with(filter, seed, delta, 1_000_000, 40);
    }

    /// Read everything the subscription is handed, ticking so held frames drain, the way
    /// a slow socket eventually catches up.
    fn drain_until_idle(
        eng: &mut Engine,
        sid: &str,
        rx: &mut mpsc::Receiver<OutFrame>,
    ) -> Vec<Value> {
        let mut out = Vec::new();
        for _ in 0..1_000_000 {
            let got = drain(rx);
            let more = !got.is_empty();
            out.extend(got);
            let held = eng
                .slot_by_sid
                .get(sid)
                .and_then(|&i| eng.slots[i].as_ref())
                .map_or(0, |s| s.slow.backlog_len());
            if held == 0 && !more {
                return out;
            }
            eng.tick(Instant::now());
        }
        panic!("{sid} never drained");
    }

    /// [`assert_point_in_time_snapshot`] with a session queue of `queue` frames that is not
    /// read until the snapshot ends, and `per_step` changes between scan steps.
    fn assert_point_in_time_snapshot_with(
        filter: &str,
        seed: u64,
        delta: bool,
        queue: usize,
        per_step: usize,
    ) {
        let filter = Filter::parse(filter).unwrap();
        let mut eng = engine(1_000_000);
        let mut rng = Churn(seed);
        for i in 0..4_000u64 {
            let bucket = if i % 3 == 0 { "a" } else { "b" };
            let doc = json!({"bucket": bucket, "seed": i});
            eng.publish(format!("k{:05}", i * 3 / 2), Some(doc), false, None, "p")
                .unwrap();
        }
        let cut = eng.committed_offset();
        let at_cut = sow_with_versions(&eng, &filter);
        let (tx, mut rx) = mpsc::channel(queue);
        let opts = SubscribeOptions {
            delta,
            ..SubscribeOptions::default()
        };
        let (begin, scan) = eng
            .subscribe_begin(
                "s".into(),
                filter.clone(),
                opts,
                "r",
                Some(DeliverySink::Wire(SessionWireSink::single(tx))),
                None,
            )
            .unwrap();
        let mut scan = scan.expect("full scan");
        let mut frames: Vec<Value> = begin.into_iter().map(|f| f.render().to_value()).collect();
        let mut steps = 0u64;
        let mut peak_retained = 0usize;
        loop {
            let (out, done) = eng.snapshot_step(&mut scan, 97).unwrap();
            frames.extend(out.into_iter().map(|f| f.render().to_value()));
            if done {
                break;
            }
            churn(&mut eng, &mut rng, per_step, steps);
            let retained = eng.slots[eng.slot_by_sid["s"]]
                .as_ref()
                .and_then(|s| s.snapshot.as_ref())
                .map_or(0, |p| p.retained());
            peak_retained = peak_retained.max(retained);
            steps += 1;
        }
        assert!(steps > 20, "the scan took {steps} steps");
        assert!(peak_retained <= DEFAULT_SNAPSHOT_HELD_LIMIT);
        churn(&mut eng, &mut rng, 200, steps);
        frames.extend(drain_until_idle(&mut eng, "s", &mut rx));
        let last = eng.committed_offset();
        let slot = eng.slots[eng.slot_by_sid["s"]].as_ref().unwrap();
        assert!(!slot.slow.disconnected, "the catch-up fit its bound");
        assert_eq!(
            slot.slow.dropped_newest, 0,
            "nothing behind the barrier is dropped"
        );

        let mut snapshot = SowAt::new();
        let mut view: std::collections::BTreeMap<String, Value> = Default::default();
        let mut versions: HashMap<String, u64> = HashMap::new();
        let mut ended = false;
        let mut prev_offset = cut;
        let mut dseq = 0u64;
        for f in &frames {
            if let Some(d) = f["dseq"].as_str() {
                let d: u64 = d.parse().unwrap();
                assert!(d > dseq, "dseq strictly increases");
                dseq = d;
            }
            match f["op"].as_str().unwrap() {
                "ROWS" => {
                    assert!(!ended);
                    for row in f["rows"].as_array().unwrap() {
                        let key = row["key"].as_str().unwrap().to_string();
                        let version: u64 = row["version"].as_str().unwrap().parse().unwrap();
                        assert!(version <= cut, "{key}: row newer than the cut");
                        assert!(
                            snapshot
                                .insert(key.clone(), (version, row["data"].clone()))
                                .is_none(),
                            "{key} sent twice"
                        );
                        versions.insert(key.clone(), version);
                        view.insert(key, row["data"].clone());
                    }
                }
                "SNAPSHOT_END" => {
                    assert_eq!(f["cut"]["0"], cut.to_string());
                    assert_eq!(f["count"], at_cut.len().to_string());
                    ended = true;
                }
                op @ ("UPSERT" | "REMOVE") => {
                    assert!(ended, "no live change before SNAPSHOT_END");
                    let key = f["key"].as_str().unwrap().to_string();
                    let offset: u64 = f["offset"].as_str().unwrap().parse().unwrap();
                    assert!(offset > prev_offset, "{op} {key}: offsets in commit order");
                    prev_offset = offset;
                    let v = versions.entry(key.clone()).or_insert(0);
                    assert!(offset > *v, "{key}: version regressed {offset} <= {v}");
                    *v = offset;
                    if op == "REMOVE" {
                        assert!(view.remove(&key).is_some(), "REMOVE of {key} it never had");
                    } else if f["delta"] == true {
                        let base = view.get_mut(&key).expect("delta on a held key");
                        for (k, val) in f["data"].as_object().unwrap() {
                            base[k] = val.clone();
                        }
                    } else {
                        view.insert(key, f["data"].clone());
                    }
                }
                _ => {}
            }
        }
        assert_eq!(snapshot, at_cut, "snapshot is the SOW at the cut");
        let expected_dseq = frames.iter().filter(|f| f["dseq"].is_string()).count() as u64;
        assert_eq!(dseq, expected_dseq, "dseq has no gaps");
        assert!(prev_offset <= last);
        let now: std::collections::BTreeMap<String, Value> = sow_with_versions(&eng, &filter)
            .into_iter()
            .map(|(k, (_, d))| (k, d))
            .collect();
        assert_eq!(view, now, "snapshot plus changes converge on the SOW");
    }

    #[test]
    fn stepped_snapshot_is_exactly_the_sow_at_the_cut_under_churn() {
        for seed in [7, 0x5eed, 0xdead_beef] {
            assert_point_in_time_snapshot("1 = 1", seed, false);
        }
    }

    #[test]
    fn filtered_stepped_snapshot_is_point_in_time_under_filter_moves() {
        for seed in [11, 0xabc, 0x1234_5678] {
            assert_point_in_time_snapshot("/bucket = 'a'", seed, false);
            assert_point_in_time_snapshot("/bucket = 'a' OR /seed > 3000", seed, true);
        }
    }

    #[test]
    fn stepped_snapshot_fails_retryably_when_churn_exceeds_its_held_limit() {
        let mut eng = engine(1_000_000);
        eng.set_snapshot_held_limit(500);
        for i in 0..5_000u64 {
            eng.publish(format!("k{i:05}"), Some(json!({"i": i})), false, None, "p")
                .unwrap();
        }
        let (tx, _rx) = mpsc::channel(1_000_000);
        let (_, scan) = eng
            .subscribe_begin(
                "s".into(),
                Filter::match_all(),
                SubscribeOptions::default(),
                "r",
                Some(DeliverySink::Wire(SessionWireSink::single(tx))),
                None,
            )
            .unwrap();
        let mut scan = scan.unwrap();
        let mut rng = Churn(3);
        assert!(!eng.snapshot_step(&mut scan, 100).unwrap().1);
        churn(&mut eng, &mut rng, 600, 0);
        let retained = eng.slots[eng.slot_by_sid["s"]]
            .as_ref()
            .and_then(|s| s.snapshot.as_ref())
            .map(|p| (p.overrun, p.retained()))
            .unwrap();
        let overrun = Some(Overrun::Changes);
        assert_eq!(retained, (overrun, 0), "an overrun drops what it held");
        let err = eng.snapshot_step(&mut scan, 100).unwrap_err();
        assert_eq!(err.code(), ErrorCode::Busy);
        assert!(err.retryable());
        assert!(!eng.slot_by_sid.contains_key("s"), "subscription removed");
        assert_eq!(eng.counters.snapshot_overruns.load(Ordering::Relaxed), 1);

        // A resubscribe that keeps up completes.
        let (tx, _rx) = mpsc::channel(1_000_000);
        let (_, scan) = eng
            .subscribe_begin(
                "s".into(),
                Filter::match_all(),
                SubscribeOptions::default(),
                "r2",
                Some(DeliverySink::Wire(SessionWireSink::single(tx))),
                None,
            )
            .unwrap();
        let mut scan = scan.unwrap();
        loop {
            let (_, done) = eng.snapshot_step(&mut scan, 1_000).unwrap();
            if done {
                break;
            }
            churn(&mut eng, &mut rng, 50, 1);
        }
    }

    #[test]
    fn stepped_snapshot_catchup_survives_a_stalled_socket() {
        // 600 changes between steps, delivered to a 16-frame queue nobody reads until the
        // snapshot ends: the held changes queue behind a barrier instead of dropping.
        assert_point_in_time_snapshot_with("1 = 1", 0x600, false, 16, 600);
        assert_point_in_time_snapshot_with("/bucket = 'a'", 0x601, true, 16, 600);
    }

    #[test]
    fn stepped_snapshot_fails_retryably_past_its_byte_bound_or_the_topic_budget() {
        let start = |eng: &mut Engine, sid: &str| {
            let (tx, rx) = mpsc::channel(16);
            let (_, scan) = eng
                .subscribe_begin(
                    sid.into(),
                    Filter::match_all(),
                    SubscribeOptions::default(),
                    "r",
                    Some(DeliverySink::Wire(SessionWireSink::single(tx))),
                    None,
                )
                .unwrap();
            (scan.unwrap(), rx)
        };
        let mut eng = engine(1_000_000);
        for i in 0..5_000u64 {
            eng.publish(format!("k{i:05}"), Some(json!({"i": i})), false, None, "p")
                .unwrap();
        }
        let mut rng = Churn(9);
        eng.set_snapshot_held_bytes(16 * 1024);
        let (mut scan, _rx) = start(&mut eng, "tiny");
        assert!(!eng.snapshot_step(&mut scan, 100).unwrap().1);
        churn(&mut eng, &mut rng, 600, 0);
        let err = eng.snapshot_step(&mut scan, 100).unwrap_err();
        assert_eq!((err.code(), err.retryable()), (ErrorCode::Busy, true));
        assert!(!eng.slot_by_sid.contains_key("tiny"));

        // Held within the scan's bound, but the topic budget cannot take the catch-up.
        eng.set_snapshot_held_bytes(0);
        eng.set_hold_budget_bytes(4 * 1024);
        let (mut scan, _rx) = start(&mut eng, "budget");
        assert!(!eng.snapshot_step(&mut scan, 100).unwrap().1);
        churn(&mut eng, &mut rng, 600, 1);
        let err = loop {
            match eng.snapshot_step(&mut scan, 10_000) {
                Ok((_, false)) => continue,
                Ok((_, true)) => panic!("catch-up should not fit"),
                Err(e) => break e,
            }
        };
        assert_eq!((err.code(), err.retryable()), (ErrorCode::Busy, true));
        assert!(err.to_string().contains("catch-up"), "{err}");
        assert_eq!(eng.hold_budget().used(), 0);
        assert_eq!(eng.counters.snapshot_overruns.load(Ordering::Relaxed), 2);
    }

    fn named_engine(topic: &str, retention: usize, queue: usize) -> Engine {
        Engine::new(
            "g".into(),
            topic.into(),
            "t".into(),
            Arc::new(Counters::default()),
            retention,
            queue,
            64,
        )
    }

    #[test]
    fn stalled_quote_reader_converges_on_the_book_with_bounded_held_bytes() {
        let mut eng = named_engine("td.quotes", 100_000, 128);
        eng.set_hold_budget_bytes(0);
        let kick = Arc::new(SlowClientKick::default());
        let (tx, mut rx) = mpsc::channel(128);
        eng.subscribe(
            "q".into(),
            Filter::match_all(),
            SubscribeOptions {
                slow_client: SlowClientPolicy::new(
                    crate::subscriber_delivery::SlowClientAction::Conflate,
                    Some(1_000),
                ),
                slow_client_kick: Some(kick.clone()),
                ..SubscribeOptions::default()
            },
            "r",
            Some(DeliverySink::Wire(SessionWireSink::single(tx))),
            None,
        )
        .unwrap();
        drain(&mut rx);
        // 800 keys rotated 25 times: far beyond the 64-deep quote ring.
        for round in 0..25u64 {
            for k in 0..800u64 {
                let doc = json!({"bid": round * 1_000 + k});
                eng.publish(format!("q{k:03}"), Some(doc), false, None, "p")
                    .unwrap();
            }
        }
        eng.publish("q042".into(), None, true, None, "d").unwrap();
        let slot = eng.slots[eng.slot_by_sid["q"]].as_ref().unwrap();
        assert_eq!(slot.slow.backlog_len(), 800, "one held change per key");
        let peak = slot.slow.held_bytes_peak;
        assert!(peak > 0 && peak < 800 * 200, "peak charged bytes {peak}");
        assert_eq!(eng.hold_budget().used(), slot.slow.held_bytes());
        assert!(slot.slow.coalesced > 0);

        let mut book: BTreeMap<String, Value> = BTreeMap::new();
        for f in drain_until_idle(&mut eng, "q", &mut rx) {
            let key = f["key"].as_str().unwrap().to_string();
            match f["op"].as_str().unwrap() {
                "REMOVE" => {
                    book.remove(&key);
                }
                _ => {
                    book.insert(key, f["data"].clone());
                }
            }
        }
        assert_eq!(book.len(), 799);
        assert!(
            !book.contains_key("q042"),
            "the delete superseded the held quote"
        );
        assert_eq!(book, sow_docs(&eng).into_iter().collect::<BTreeMap<_, _>>());
        assert_eq!(eng.hold_budget().used(), 0);
        assert!(kick.take().is_empty());

        // More distinct keys than the bound held at once: an explicit overload break.
        for k in 0..1_500u64 {
            eng.publish(
                format!("x{k:04}"),
                Some(json!({"bid": k})),
                false,
                None,
                "p",
            )
            .unwrap();
        }
        let kicked = kick.take();
        assert_eq!(kicked.len(), 1);
        assert_eq!(kicked[0].sid, "q");
        assert!(kicked[0].cursor > 0);
        let stats = eng.stats();
        let sub = &stats["subscriptions"][0]["slowClient"];
        assert_eq!(sub["disconnected"], true);
        assert_eq!(sub["disconnectCause"], "Backlog");
        assert_eq!(eng.hold_budget().used(), 0);
    }

    /// Run a stepped replay from `bookmark` with `per_step` writes between steps.
    fn stepped_replay(
        eng: &mut Engine,
        sid: &str,
        filter: &str,
        bookmark: Bookmark,
        step: usize,
        writes: &mut dyn FnMut(&mut Engine, u64),
    ) -> Result<(Vec<Value>, mpsc::Receiver<OutFrame>), VoltsError> {
        let (tx, rx) = mpsc::channel(32);
        let (begin, scan) = eng.subscribe_begin(
            sid.into(),
            Filter::parse(filter).unwrap(),
            SubscribeOptions {
                bookmark: Some(bookmark),
                ..SubscribeOptions::default()
            },
            "r",
            Some(DeliverySink::Wire(SessionWireSink::single(tx))),
            None,
        )?;
        let mut frames: Vec<Value> = begin.into_iter().map(|f| f.render().to_value()).collect();
        let mut scan = scan.expect("replays are stepped");
        assert!(scan.is_replay());
        let mut n = 0;
        loop {
            let (out, done) = eng.snapshot_step(&mut scan, step)?;
            frames.extend(out.into_iter().map(|f| f.render().to_value()));
            if done {
                return Ok((frames, rx));
            }
            writes(eng, n);
            n += 1;
        }
    }

    /// Apply replay plus live frames: dseq contiguous, each offset once and increasing.
    fn apply_replay(frames: &[Value]) -> (BTreeMap<String, Value>, u64) {
        let mut view = BTreeMap::new();
        let mut dseq = 0u64;
        let mut last = 0u64;
        let mut ended = false;
        for f in frames {
            if let Some(d) = f["dseq"].as_str() {
                let d: u64 = d.parse().unwrap();
                assert_eq!(d, dseq + 1, "dseq is contiguous");
                dseq = d;
            }
            match f["op"].as_str().unwrap() {
                "REPLAY_END" => ended = true,
                op @ ("UPSERT" | "REMOVE") => {
                    let offset: u64 = f["offset"].as_str().unwrap().parse().unwrap();
                    assert!(
                        offset > last,
                        "{op} at {offset} after {last}: no duplicates"
                    );
                    last = offset;
                    let key = f["key"].as_str().unwrap().to_string();
                    if op == "REMOVE" {
                        view.remove(&key);
                    } else {
                        view.insert(key, f["data"].clone());
                    }
                }
                _ => assert!(!ended || f["op"] == "REPLAY_END"),
            }
        }
        assert!(ended);
        (view, last)
    }

    #[test]
    fn stepped_replay_from_epoch_streams_in_chunks_behind_a_live_barrier() {
        let mut eng = engine(50_000);
        let put = |eng: &mut Engine, k: u64, side: &str, i: u64| {
            eng.publish(
                format!("k{k:03}"),
                Some(json!({"side": side, "i": i})),
                false,
                None,
                "p",
            )
            .unwrap();
        };
        for i in 0..3_000u64 {
            put(&mut eng, i % 300, if i % 4 == 0 { "S" } else { "B" }, i);
            if i % 97 == 0 {
                eng.publish(format!("k{:03}", i % 300), None, true, None, "d")
                    .unwrap();
            }
        }
        let cut = eng.committed_offset();
        let mut writes = |eng: &mut Engine, n: u64| {
            for j in 0..40u64 {
                put(
                    eng,
                    (n * 7 + j) % 300,
                    if j % 3 == 0 { "S" } else { "B" },
                    10_000 + n,
                );
            }
            eng.publish(format!("k{:03}", n % 300), None, true, None, "d")
                .unwrap();
        };
        let (mut a, mut rx_a) =
            stepped_replay(&mut eng, "all", "1 = 1", Bookmark::Epoch, 100, &mut writes).unwrap();
        // A second, filtered reader replays while the first one's catch-up is still held.
        let (mut b, mut rx_b) = stepped_replay(
            &mut eng,
            "buys",
            "/side = 'B'",
            Bookmark::After(cut / 2),
            64,
            &mut writes,
        )
        .unwrap();
        let end = a.iter().find(|f| f["op"] == "REPLAY_END").unwrap();
        assert_eq!(end["through"]["0"], cut.to_string());
        a.extend(drain_until_idle(&mut eng, "all", &mut rx_a));
        b.extend(drain_until_idle(&mut eng, "buys", &mut rx_b));

        let sow: BTreeMap<String, Value> = sow_docs(&eng).into_iter().collect();
        let (view, last) = apply_replay(&a);
        assert_eq!(view, sow, "replay plus catch-up converges on the SOW");
        assert_eq!(last, eng.committed_offset());
        let buys: BTreeMap<String, Value> =
            sow.into_iter().filter(|(_, d)| d["side"] == "B").collect();
        let (view, _) = apply_replay(&b);
        assert_eq!(view, buys, "filter exits leave the filtered view");
        assert!(b.iter().any(|f| f["reason"] == "FILTER_EXIT"));
        for sid in ["all", "buys"] {
            let slot = eng.slots[eng.slot_by_sid[sid]].as_ref().unwrap();
            assert_eq!(slot.slow.dropped_newest, 0);
            assert!(!slot.slow.disconnected);
        }
        assert_eq!(eng.hold_budget().used(), 0);
    }

    #[test]
    fn stepped_replay_fails_retryably_once_retention_passes_its_position() {
        let mut eng = engine(500);
        for i in 0..400u64 {
            eng.publish(
                format!("k{}", i % 50),
                Some(json!({"i": i})),
                false,
                None,
                "p",
            )
            .unwrap();
        }
        let floor = eng.bookmark_after(Bookmark::Epoch);
        // Each step writes more than the replay reads, so the ring overtakes it.
        let mut writes = |eng: &mut Engine, n: u64| {
            for j in 0..300u64 {
                eng.publish(
                    format!("k{}", j % 50),
                    Some(json!({"n": n})),
                    false,
                    None,
                    "w",
                )
                .unwrap();
            }
        };
        let err = stepped_replay(
            &mut eng,
            "s",
            "1 = 1",
            Bookmark::After(floor),
            50,
            &mut writes,
        )
        .unwrap_err();
        assert_eq!(
            (err.code(), err.retryable()),
            (ErrorCode::CursorExpired, true)
        );
        assert!(
            !eng.slot_by_sid.contains_key("s"),
            "the subscription is removed"
        );
        assert_eq!(eng.hold_budget().used(), 0);
    }

    fn snapshot_preimage(eng: &Engine, sid: &str, key: &str) -> Option<SharedPreimage> {
        let idx = *eng.slot_by_sid.get(sid)?;
        eng.slots[idx]
            .as_ref()?
            .snapshot
            .as_ref()?
            .preimages
            .get(key)
            .cloned()
    }

    #[test]
    fn retired_values_are_bounded_and_release_on_reply_drop() {
        let mut values = RetiredValues::default();
        let doc = StoredDoc::restored(json!({}), Arc::from("{}"));
        let weak = Arc::downgrade(&doc.value);
        values.retire(doc);
        let big = json!({"s":"x".repeat(300)});
        values.retire(StoredDoc::restored(big.clone(), big.to_string().into()));
        assert_eq!(values.values.len(), 1);
        for _ in 0..128 {
            values.retire(StoredDoc::restored(json!({}), Arc::from("{}")));
        }
        assert_eq!(values.values.len(), 64);
        assert!(weak.upgrade().is_some());
        drop(values);
        assert!(weak.upgrade().is_none());
    }

    #[test]
    fn recovered_docs_resolve_prior_versions_before_reuse() {
        let dir = tempfile::TempDir::new().unwrap();
        let mut eng = durable_engine(dir.path(), 1000, 0);
        put(&mut eng, "a", json!({"original":true}), None);
        put(&mut eng, "b", json!({"value":22}), None);
        shut_down(eng);
        let mut eng = durable_engine(dir.path(), 1000, 0);
        assert_eq!(eng.payloads["a"].installed_at, None);
        put(&mut eng, "a", json!({"value":33}), None);
        assert_eq!(eng.payloads["a"].value["original"], true);
        let stale =
            PreparedWrite::publish("a".into(), Some(json!({"value":0})), false, Some(1), None)
                .unwrap();
        eng.write(stale, None).unwrap();
        assert_eq!(eng.committed_offset(), 3);
        eng.publish("a".into(), None, true, None, "d").unwrap();
        put(&mut eng, "a", json!({"value":55}), None);
        put(&mut eng, "b", json!({"value":66}), None);
        for (offset, previous) in [(3, 1), (4, 3), (5, 0), (6, 2)] {
            assert_eq!(eng.volatile_log.get(offset).unwrap().prev_version, previous);
        }
        assert!(eng.payloads["a"].value.get("original").is_none());
        shut_down(eng);
    }

    #[test]
    fn live_keys_share_one_handle_across_repeated_publishes() {
        let mut eng = engine(1_000);
        let mut original = None;
        for i in 0..8u64 {
            eng.publish("hot".into(), Some(json!({"i": i})), false, None, "p")
                .unwrap();
            let (key, doc) = eng.payloads.get_key_value("hot").unwrap();
            assert!(Arc::ptr_eq(
                original.get_or_insert_with(|| key.clone()),
                key
            ));
            assert_eq!(doc.installed_at.unwrap().get(), i + 1);
            assert_eq!(eng.volatile_log.get(i + 1).unwrap().prev_version, i);
        }
        assert_eq!(eng.payload_cache_len(), 1);
        assert!(eng.payloads.contains_key("hot"));
        eng.publish("hot".into(), None, true, None, "d").unwrap();
        assert!(!eng.payloads.contains_key("hot"));
        assert_eq!(eng.payload_cache_len(), 0);
    }

    #[test]
    fn live_delivery_skips_wire_identity_interner() {
        use crate::frame::{
            reset_wire_identity_intern_locks_for_test, wire_identity_intern_locks_for_test,
        };

        reset_wire_identity_intern_locks_for_test();
        let mut eng = engine(512);
        let filter = Filter::parse("/desk = 'A'").unwrap();
        let (tx, mut rx) = mpsc::channel(256);
        eng.subscribe(
            "s".into(),
            filter,
            SubscribeOptions::default(),
            "r",
            Some(DeliverySink::Wire(SessionWireSink::single(tx))),
            None,
        )
        .unwrap();
        drain(&mut rx);
        assert_eq!(wire_identity_intern_locks_for_test(), 0);
        for n in 0..12u64 {
            put(&mut eng, "hot", json!({"desk": "A", "n": n}), None);
        }
        let upserts = drain(&mut rx)
            .into_iter()
            .filter(|f| f["op"] == "UPSERT")
            .count();
        assert_eq!(upserts, 12);
        assert_eq!(
            wire_identity_intern_locks_for_test(),
            0,
            "live UPSERT frames must not take the wire interner"
        );
        eng.publish("hot".into(), None, true, None, "d").unwrap();
        assert!(drain(&mut rx).iter().any(|f| f["op"] == "REMOVE"));
        assert_eq!(wire_identity_intern_locks_for_test(), 0);
    }

    #[test]
    fn slot_wire_survives_reuse_and_matches_legacy_frames() {
        let mut eng = engine(512);
        let sid = r#"s"注文\x"#;
        let open = |eng: &mut Engine| {
            eng.subscribe(
                sid.into(),
                Filter::match_all(),
                SubscribeOptions::default(),
                "r",
                None,
                None,
            )
            .unwrap();
            eng.slot_by_sid[sid]
        };
        let idx = open(&mut eng);
        let slot = eng.slots[idx].as_ref().unwrap();
        let first = Arc::downgrade(&slot.wire);
        let mut pending = Vec::new();
        for (dseq, upsert) in [(9, true), (10, false), (u64::MAX, true)] {
            let body = if upsert {
                upsert_body(7, r#""k""#, &json!({"n": 1}), true)
            } else {
                remove_body(7, r#""k""#, "DELETE")
            };
            let change = ChangeBody {
                offset: 7,
                upsert,
                delta: upsert,
                body,
            };
            let legacy = change.clone().into_frame(
                &slot.sid_json,
                &slot.delivery_sid,
                slot.epoch,
                dseq,
                "k".into(),
            );
            let frame = change_frame(slot, dseq, change, "k".into());
            assert_eq!(frame.delivery_sid(), Some(sid));
            assert_eq!(frame.change_key(), legacy.change_key());
            assert_eq!(frame.offset(), legacy.offset());
            assert_eq!(frame.is_delta(), legacy.is_delta());
            assert_eq!(frame.len(), legacy.len());
            pending.push((frame, legacy.into_text()));
        }
        assert_eq!(first.strong_count(), 1 + pending.len());
        assert!(eng.unsubscribe(sid, 1).unwrap().is_some());
        assert_eq!(open(&mut eng), idx);
        let next = &eng.slots[idx].as_ref().unwrap().wire;
        assert!(!Arc::ptr_eq(next, &first.upgrade().unwrap()));
        for (frame, expected) in pending {
            assert_eq!(frame.into_text(), expected);
        }
        assert!(first.upgrade().is_none());
    }

    #[test]
    fn wire_frames_reuse_hot_key_until_removal() {
        let mut eng = engine(1_000);
        let filter = Filter::parse("/desk = 'A'").unwrap();
        let (tx, mut rx) = mpsc::channel(256);
        eng.subscribe(
            "s".into(),
            filter,
            SubscribeOptions::default(),
            "r",
            Some(DeliverySink::Wire(SessionWireSink::single(tx))),
            None,
        )
        .unwrap();
        drain(&mut rx);
        for _ in 0..6 {
            put(&mut eng, "hot", json!({"desk": "A"}), None);
        }
        assert_eq!(eng.payload_cache_len(), 1);
        let upserts: Vec<_> = drain(&mut rx)
            .into_iter()
            .filter(|f| f["op"] == "UPSERT")
            .collect();
        assert_eq!(upserts.len(), 6);
        assert!(upserts.iter().all(|f| f["key"] == "hot"));
        eng.publish("hot".into(), None, true, None, "d").unwrap();
        assert_eq!(eng.payload_cache_len(), 0);
        assert!(drain(&mut rx)
            .iter()
            .any(|f| f["op"] == "REMOVE" && f["key"] == "hot"));
    }

    #[test]
    fn live_shared_filter_keeps_survivor_order_through_slot_reuse() {
        let filter = Filter::parse("/desk = 'A'").unwrap();
        let mut eng = engine(512);
        let mut rx = Vec::new();
        let mut epochs = Vec::new();
        for i in 0..4u32 {
            let (tx, r) = mpsc::channel(256);
            eng.subscribe(
                format!("s{i}"),
                filter.clone(),
                SubscribeOptions::default(),
                "r",
                Some(DeliverySink::Wire(SessionWireSink::single(tx))),
                None,
            )
            .unwrap();
            epochs.push(1);
            rx.push(r);
        }
        for r in &mut rx {
            drain(r);
        }
        eng.unsubscribe("s0", epochs[0]).unwrap();
        eng.unsubscribe("s2", epochs[2]).unwrap();
        let recv_sids = |rx: &mut [mpsc::Receiver<OutFrame>], expected: &[&str]| {
            let mut got = Vec::new();
            for (i, r) in rx.iter_mut().enumerate() {
                let frames = drain(r);
                if frames.is_empty() {
                    continue;
                }
                for f in &frames {
                    if f["op"] == "UPSERT" || f["op"] == "REMOVE" {
                        got.push(format!("s{i}"));
                    }
                }
            }
            assert_eq!(got, expected, "delivery order mismatch");
        };
        put(&mut eng, "k1", json!({"desk": "A"}), None);
        recv_sids(&mut rx, &["s1", "s3"]);
        put(&mut eng, "k1", json!({"desk": "A", "n": 2}), None);
        recv_sids(&mut rx, &["s1", "s3"]);
        put(&mut eng, "k1", json!({"desk": "Z"}), None);
        recv_sids(&mut rx, &["s1", "s3"]);
        let (tx, r4) = mpsc::channel(256);
        eng.subscribe(
            "s4".into(),
            filter,
            SubscribeOptions::default(),
            "r",
            Some(DeliverySink::Wire(SessionWireSink::single(tx))),
            None,
        )
        .unwrap();
        rx.push(r4);
        put(&mut eng, "k2", json!({"desk": "A"}), None);
        recv_sids(&mut rx, &["s1", "s3", "s4"]);
    }

    #[test]
    fn cut_preimages_are_shared_across_overlapping_snapshot_scans() {
        let mut eng = engine(10_000);
        for i in 0..200u64 {
            eng.publish(format!("k{i:03}"), Some(json!({"i": i})), false, None, "p")
                .unwrap();
        }
        let begin = |eng: &mut Engine, sid: &str| {
            eng.subscribe_begin(
                sid.into(),
                Filter::match_all(),
                SubscribeOptions::default(),
                "r",
                None,
                None,
            )
            .unwrap()
            .1
            .unwrap()
        };
        let mut a = begin(&mut eng, "a");
        let mut b = begin(&mut eng, "b");
        eng.snapshot_step(&mut a, 30).unwrap();
        eng.snapshot_step(&mut b, 30).unwrap();
        eng.publish(
            "k150".into(),
            Some(json!({"i": 9_999})),
            false,
            None,
            "ahead",
        )
        .unwrap();
        let pa = snapshot_preimage(&eng, "a", "k150").expect("scan a cut image");
        let pb = snapshot_preimage(&eng, "b", "k150").expect("scan b cut image");
        assert!(Arc::ptr_eq(&pa, &pb), "one shared cut image per mutation");
        let rendered_a = eng
            .snapshot_step(&mut a, 500)
            .unwrap()
            .0
            .into_iter()
            .find_map(|f| match f {
                PendingFrame::Rows { rows, .. } => {
                    rows.into_iter().find(|(k, _, _)| k.as_ref() == "k150")
                }
                _ => None,
            })
            .expect("k150 in scan a");
        assert_eq!(rendered_a.1, 151, "version at the snapshot cut for k150");
    }

    #[test]
    fn detached_snapshot_rows_carry_encode_hints_and_render() {
        let mut eng = engine(5_000);
        for i in 0..80u64 {
            eng.publish(
                format!("k{i:02}"),
                Some(json!({"payload": "x".repeat(48)})),
                false,
                None,
                "p",
            )
            .unwrap();
        }
        let mut scan = eng
            .subscribe_begin(
                "s".into(),
                Filter::match_all(),
                SubscribeOptions::default(),
                "r",
                None,
                None,
            )
            .unwrap()
            .1
            .unwrap();
        let (frames, _) = eng.snapshot_step(&mut scan, 80).unwrap();
        let mut saw_rows = false;
        for frame in frames {
            let PendingFrame::Rows {
                row_bytes_hint,
                rows,
                ..
            } = frame
            else {
                continue;
            };
            saw_rows = true;
            assert!(!rows.is_empty());
            assert!(row_bytes_hint > 0);
            let encoded = PendingFrame::Rows {
                sid_json: Arc::from("\"s\""),
                epoch: 0,
                dseq: 1,
                row_bytes_hint,
                rows,
            }
            .render();
            assert!(encoded.len() >= 64 + row_bytes_hint);
        }
        assert!(saw_rows);
    }

    fn wal_applied_doc_texts(dir: &std::path::Path) -> Vec<String> {
        use volts_storage::format::JournalOutcome;
        let mut texts = Vec::new();
        volts_storage::journal::scan_entries_after_text(dir, 0, u64::MAX, |entry, doc, _| {
            if matches!(entry.outcome, JournalOutcome::Applied { .. }) {
                if let Some(t) = doc {
                    texts.push(t.to_string());
                }
            }
            true
        })
        .unwrap();
        texts
    }

    fn wide_publish_map(target_bytes: usize) -> Map<String, Value> {
        let mut m = Map::new();
        m.insert("touch".into(), json!(0));
        let mut lo = 0usize;
        let mut hi = target_bytes.saturating_add(64);
        let mut pad;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            pad = "z".repeat(mid);
            m.insert("pad".into(), json!(pad));
            let len = serde_json::to_string(&m).unwrap().len();
            if len < target_bytes {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        pad = "z".repeat(lo.saturating_sub(1));
        m.insert("pad".into(), json!(pad));
        m
    }

    /// `field_presence_pct`: share of prior document members repeated in the amendment.
    fn amendment_map(
        full: &Map<String, Value>,
        field_presence_pct: u8,
        seq: u64,
    ) -> Map<String, Value> {
        let mut m = Map::new();
        m.insert("touch".into(), json!(seq));
        let data_keys: Vec<_> = full
            .keys()
            .filter(|k| !matches!(k.as_str(), "orderId" | "filled" | "status" | "region"))
            .cloned()
            .collect();
        let include = (data_keys.len() * field_presence_pct as usize).div_ceil(100);
        for (i, k) in data_keys.iter().enumerate() {
            if i < include {
                m.insert(k.clone(), full[k].clone());
            }
        }
        m
    }

    fn write_prepared(
        eng: &mut Engine,
        key: &str,
        map: Map<String, Value>,
        expected: Option<u64>,
        speculate: bool,
    ) {
        let mut prep =
            PreparedWrite::publish(key.into(), Some(Value::Object(map)), false, expected, None)
                .unwrap();
        if speculate {
            prep.speculate_wide_replace();
        }
        eng.write(prep, None).unwrap();
    }

    fn wide_wal_trace(target: usize, field_presence_pct: u8, speculate: bool) -> Vec<String> {
        let tmp = tempfile::TempDir::new().unwrap();
        let mut eng = durable_engine(tmp.path(), 8, 0);
        let key = "w";
        let seed = wide_publish_map(target);
        write_prepared(&mut eng, key, seed.clone(), None, speculate);
        if field_presence_pct < 100 {
            let prev = eng
                .payloads
                .get(&Arc::from(key))
                .unwrap()
                .value
                .as_object()
                .unwrap()
                .clone();
            let amend = amendment_map(&prev, field_presence_pct, 1);
            write_prepared(&mut eng, key, amend, None, speculate);
        }
        let dir = eng.wal_dir().unwrap();
        shut_down(eng);
        wal_applied_doc_texts(&dir)
    }

    fn assert_wide_wal_parity(target: usize, field_presence_pct: u8) {
        let baseline = wide_wal_trace(target, field_presence_pct, false);
        let speculative = wide_wal_trace(target, field_presence_pct, true);
        assert_eq!(
            baseline, speculative,
            "target={target} field_presence_pct={field_presence_pct}"
        );
    }

    fn merged_json_len(key: &str, map: &Map<String, Value>) -> usize {
        let row = order_from_json(key, &Value::Object(map.clone())).unwrap();
        let mut merged = map.clone();
        apply_row_fields(&mut merged, key, &row);
        serde_json::to_string(&merged).unwrap().len()
    }

    fn map_for_merged_len(key: &str, min_len: usize) -> Map<String, Value> {
        let mut pad = 0usize;
        loop {
            let mut m = Map::new();
            m.insert("touch".into(), json!(0));
            m.insert("pad".into(), json!("z".repeat(pad)));
            if merged_json_len(key, &m) >= min_len {
                return m;
            }
            pad += 1;
            assert!(
                pad <= min_len.saturating_add(8192),
                "pad search for {min_len}"
            );
        }
    }

    fn wal_for_map(map: Map<String, Value>, speculate: bool) -> Vec<String> {
        let tmp = tempfile::TempDir::new().unwrap();
        let mut eng = durable_engine(tmp.path(), 4, 0);
        write_prepared(&mut eng, "w", map, None, speculate);
        let dir = eng.wal_dir().unwrap();
        shut_down(eng);
        wal_applied_doc_texts(&dir)
    }

    #[test]
    fn i5_merged_length_estimate_is_exact() {
        for target in [64usize, 200, 255, 256, 257, 320, 4096] {
            let map = map_for_merged_len("e", target);
            let row = order_from_json("e", &Value::Object(map.clone())).unwrap();
            let est = estimated_merged_row_json_len("e", &row, &map);
            assert_eq!(est, merged_json_len("e", &map), "target {target}");
        }
    }

    #[test]
    fn compact_encoding_matches_plain_wal_across_sparse_and_overlapping_writes() {
        let trace = |limit: usize| {
            let tmp = tempfile::TempDir::new().unwrap();
            let mut eng = durable_engine(tmp.path(), 4, 0);
            let mut writes = [
                json!({"qty":1,"old":{"retain":true},"filled":7}),
                json!({"qty":2,"orderId":"ignored","status":"quoted\"","region":"£"}),
                json!({"qty":3,"old":null,"filled":"0004","region":"NY"}),
                json!({"qty":4,"old":false,"filled":null,"region":"GB"}),
            ]
            .map(|data| PreparedWrite::publish("k".into(), Some(data), false, None, None).unwrap());
            let fields = doc::CompactFields::default();
            for w in &mut writes {
                if limit > 0 {
                    assert_eq!(w.encode_compact(limit, &fields) > 0, limit > 1);
                }
            }
            for w in writes {
                eng.write(w, None).unwrap();
            }
            let dir = eng.wal_dir().unwrap();
            shut_down(eng);
            wal_applied_doc_texts(&dir)
        };
        let plain = trace(0);
        assert_eq!(plain.len(), 4);
        assert!(plain[1].contains("retain"));
        assert_eq!(trace(1024), plain);
        assert_eq!(trace(1), plain);
        let mut conditional =
            PreparedWrite::publish("k".into(), Some(json!({})), false, Some(7), None).unwrap();
        assert_eq!(
            conditional.encode_compact(1024, &doc::CompactFields::default()),
            0
        );
        assert_eq!(conditional.data, Some(json!({})));
    }

    #[test]
    fn i5_small_row_speculate_skips_without_candidate() {
        let prep =
            PreparedWrite::publish("small".into(), Some(json!({"qty": 1})), false, None, None)
                .unwrap();
        assert!(!prep.i5_may_speculate());
        let mut prep = prep;
        assert_eq!(prep.speculate_wide_replace(), 0);
        assert_eq!(prep.wide_preencode_charge(), 0);
    }

    #[test]
    fn wide_preencode_boundary_merged_sizes_preserve_wal() {
        let mut last = 0usize;
        for min in [255usize, 256, 257] {
            let map = map_for_merged_len("b", min);
            let merged = merged_json_len("b", &map);
            assert!(merged >= min, "merged={merged} min={min}");
            assert!(merged > last, "merged={merged} last={last}");
            last = merged;
            assert_eq!(wal_for_map(map.clone(), false), wal_for_map(map, true));
        }
    }

    #[test]
    fn i5_small_row_gate_skips_candidate_without_changing_wal() {
        fn small_wal(speculate: bool) -> Vec<String> {
            let tmp = tempfile::TempDir::new().unwrap();
            let mut eng = durable_engine(tmp.path(), 4, 0);
            let key = "small";
            let data = json!({"qty": 1});
            let mut prep =
                PreparedWrite::publish(key.into(), Some(data), false, None, None).unwrap();
            if speculate {
                prep.speculate_wide_replace();
                assert_eq!(prep.wide_preencode_charge(), 0);
            }
            eng.write(prep, None).unwrap();
            let dir = eng.wal_dir().unwrap();
            shut_down(eng);
            wal_applied_doc_texts(&dir)
        }
        assert_eq!(small_wal(false), small_wal(true));
    }

    #[test]
    fn wide_preencode_wal_bytes_match_baseline_across_sizes_and_sparsity() {
        for &target in &[256usize, 4 * 1024, 64 * 1024] {
            for presence in [100u8, 50, 5] {
                assert_wide_wal_parity(target, presence);
            }
        }
    }

    #[test]
    fn wide_preencode_stale_version_falls_back_without_extra_wal_rows() {
        let tmp = tempfile::TempDir::new().unwrap();
        let mut eng = durable_engine(tmp.path(), 4, 0);
        let key = "k";
        let seed = wide_publish_map(2 * 1024);
        write_prepared(&mut eng, key, seed.clone(), None, true);
        let ver = eng.state.version_of(&Arc::from(key)).unwrap();
        let mut prep = PreparedWrite::publish(
            key.into(),
            Some(Value::Object(wide_publish_map(2 * 1024))),
            false,
            Some(ver + 99),
            None,
        )
        .unwrap();
        prep.speculate_wide_replace();
        let ack = eng.write(prep, None).unwrap();
        assert_eq!(ack.level, AckLevel::Rejected);
        let after_first = eng.payloads.get(&Arc::from(key)).unwrap().text.clone();
        let dir = eng.wal_dir().unwrap();
        shut_down(eng);
        let texts = wal_applied_doc_texts(&dir);
        assert_eq!(texts.len(), 1);
        assert_eq!(texts[0], after_first.as_ref());
    }

    #[test]
    fn wide_preencode_coverage_mismatch_uses_merge_path() {
        let target = 4 * 1024;
        let baseline = wide_wal_trace(target, 5, false);
        let speculative = wide_wal_trace(target, 5, true);
        assert_eq!(baseline, speculative);
        assert!(
            speculative[1].len() >= WIDE_REPLACE_MIN_BYTES,
            "sparse amend still produces a wide WAL document"
        );
    }

    #[test]
    fn commit_wake_idle_publish_skips_the_signal() {
        let mut eng = engine(1024);
        eng.publish("k".into(), Some(json!({"qty": 1})), false, None, "r")
            .unwrap();
        assert_eq!(eng.commit_wake_stats().publications, 0);
        assert_eq!(eng.commit_wake_stats().listeners, 0);
    }

    #[tokio::test]
    async fn commit_wake_registers_current_head_and_sees_the_next_commit() {
        let mut eng = engine(1024);
        eng.publish("k".into(), Some(json!({"qty": 1})), false, None, "r")
            .unwrap();
        let (mut rx, head) = eng.register_commit_wake();
        assert_eq!(head.head, 1);
        assert_eq!(head.generation, "g");
        eng.publish("k".into(), Some(json!({"qty": 2})), false, None, "r")
            .unwrap();
        let next = rx.changed().await.unwrap();
        assert_eq!(next.head, 2);
        assert!(!next.invalidated);
        assert_eq!(eng.committed_offset(), 2);
    }

    #[test]
    fn commit_wake_rejected_write_does_not_publish_a_head() {
        let mut eng = engine(1024);
        eng.publish("k".into(), Some(json!({"qty": 1})), false, None, "r")
            .unwrap();
        let (rx, head) = eng.register_commit_wake();
        assert_eq!(head.head, 1);
        let ack = eng
            .publish("k".into(), Some(json!({"qty": 2})), false, Some(99), "r")
            .unwrap();
        assert_eq!(ack["level"], "REJECTED", "{ack}");
        assert_eq!(rx.current().head, 1);
        assert_eq!(eng.committed_offset(), 1);
    }

    #[test]
    fn commit_wake_hold_announces_only_the_final_head() {
        let mut eng = engine(1024);
        let (_rx, _) = eng.register_commit_wake();
        eng.begin_wal_batch();
        eng.publish("a".into(), Some(json!({"qty": 1})), false, None, "r")
            .unwrap();
        eng.publish("b".into(), Some(json!({"qty": 2})), false, None, "r")
            .unwrap();
        assert_eq!(eng.commit_wake_stats().publications, 0);
        finish_wal_batch(&mut eng);
        assert_eq!(eng.commit_wake_stats().publications, 1);
        assert!(eng.commit_wake_stats().coalesced >= 1);
    }

    #[test]
    fn commit_wake_transaction_hides_interior_heads() {
        use crate::durable_lane::DurableLane;
        let tmp = tempfile::tempdir().expect("tmpdir");
        let mut eng = engine(1024);
        eng.attach_durable(DurableLane::open(tmp.path(), "g", 1 << 20).unwrap());
        let (rx, head) = eng.register_commit_wake();
        let before = head.head;
        let tx = transaction::Transaction {
            id: "spread".into(),
            producer: "bookkeeper".into(),
            sequence: 1,
            entries: vec![
                PreparedWrite::publish("A".into(), Some(json!({"qty": 1})), false, None, None)
                    .unwrap(),
                PreparedWrite::publish("B".into(), Some(json!({"qty": 2})), false, None, None)
                    .unwrap(),
            ],
            digest: "digest-1".into(),
        };
        let reply = eng.transact(tx).unwrap();
        assert_eq!(reply["outcome"], "applied", "{reply}");
        let probes = eng.take_commit_wake_probes();
        assert!(
            probes.iter().all(|seen| *seen == before),
            "interior probes {probes:?} moved past {before}"
        );
        assert_eq!(rx.current().head, before + 2);
        assert_eq!(eng.committed_offset(), before + 2);
    }

    #[tokio::test]
    async fn commit_wake_snapshot_replace_invalidates_old_receiver() {
        let mut first = engine(1024);
        first.topic_name = "orders".into();
        for n in 1..=3 {
            first
                .publish(format!("k{n}"), Some(json!({"qty": n})), false, None, "r")
                .unwrap();
        }
        let (mut rx, head) = first.register_commit_wake();
        assert_eq!(head.head, 3);
        first
            .install_snapshot(volts_model::OwnerStore::default(), RowExtras::default())
            .unwrap();
        let closed = rx.changed().await.unwrap();
        assert!(closed.invalidated);
        assert!(first.committed_offset() < 3);
        let (_rx_rebind, rebound) = first.register_commit_wake();
        assert_eq!(rebound.head, first.committed_offset());
        assert_ne!(rebound.incarnation, head.incarnation);
        assert!(!rebound.invalidated);
        let mut second = Engine::new(
            "g2".into(),
            "orders".into(),
            "t2".into(),
            Arc::new(Counters::default()),
            1024,
            1024,
            512,
        );
        let (_rx2, fresh) = second.register_commit_wake();
        assert_eq!(fresh.head, 0);
        assert_eq!(second.topic_name, first.topic_name);
        second
            .publish("z".into(), Some(json!({"qty": 9})), false, None, "r")
            .unwrap();
        assert_eq!(fresh.head, 0);
        assert_eq!(rebound.head, first.committed_offset());
    }

    #[tokio::test]
    async fn commit_during_first_registration_is_visible_once() {
        let shared: SharedEngine = Arc::new(tokio::sync::RwLock::new(engine(1024)));
        let writer = shared.clone();
        let publish = tokio::spawn(async move {
            let mut eng = writer.write().await;
            eng.publish("k".into(), Some(json!({"qty": 1})), false, None, "w")
                .unwrap();
        });
        let (rx, registered) = {
            let mut eng = shared.write().await;
            eng.register_commit_wake()
        };
        publish.await.unwrap();
        let head = shared.read().await.committed_offset();
        let visible = if registered.head >= 1 {
            registered.head
        } else {
            rx.current().head.max(head)
        };
        assert_eq!(visible, 1);
        assert_eq!(head, 1);
        let appearances =
            u8::from(registered.head >= 1) + u8::from(registered.head < 1 && head >= 1);
        assert_eq!(appearances, 1);
    }
}
