//! Primary-to-replica WAL shipping with leader epochs and fencing.
//!
//! A replica opens one WebSocket to the primary's admin port. The primary announces its
//! topics; for each, the replica answers with the offset it already holds and the primary
//! streams applied journal entries after it, or first a checkpoint snapshot when its WAL
//! no longer reaches back that far. The replica applies entries at the primary's offsets
//! (writing its own WAL), serves subscriptions and bookmark replay, rejects writes with
//! `NOT_LEADER`, and is promoted by `POST /admin/v1/replication/promote` or, when
//! configured, after the primary has been unreachable for a while.
//!
//! **Epochs.** Every broker persists a leader-epoch history (`replication_epoch.json` in its
//! data dir): each epoch with the first offset it wrote per topic. A primary starts at
//! epoch 1; promotion appends `epoch + 1`, starting at each topic's next offset, before the
//! replica accepts a write. Replication frames carry the sender's epoch, and a replica
//! refuses a primary whose epoch is older than its own. A broker rejoining as a replica
//! whose log runs past the point where a newer epoch began (writes it accepted as a stale
//! primary) re-seeds those topics from the new primary's checkpoint instead of streaming
//! on top of diverged entries.
//!
//! **Fencing.** A promoted replica keeps contacting its old primary until it delivers
//! `REPL_FENCE` with the new epoch. A fenced broker persists the fence, rejects writes and
//! new sessions with `NOT_LEADER` (with the new leader's URL), closes client sessions, and
//! stops feeding replicas, which redirect to the new leader. If the old primary already
//! carries a fence of the same or a newer epoch from a different leader, the promoted
//! replica fences itself instead, so two promotions of one primary resolve to one writer.
//! Clients report the highest epoch they have seen in `HELLO`, and a broker behind it
//! refuses them. Without a quorum, a primary cut off from its replicas and from every
//! client that saw the new epoch can still accept writes until the fence reaches it;
//! synchronous acknowledgement keeps it from acknowledging any of them.
//!
//! **Durability.** Every change to the epoch record (promotion, fence, adopted history,
//! pending re-seeds) is written to a temp file, fsynced, renamed and the directory fsynced
//! before it takes effect in memory. A promotion whose epoch cannot be persisted is refused.
//! A fence that cannot be persisted still stops writes in memory, but is answered with
//! `accepted: false` and an `error`, so the new leader keeps retrying instead of trusting a
//! fence that a restart would forget.
//!
//! **Unknown ownership.** A broker whose `replication_epoch.json` is corrupt, unreadable,
//! inconsistent, or missing from a data dir that already holds journal data (or that cannot
//! persist its startup epoch) starts read-only: it serves reads but rejects writes with
//! `NOT_LEADER`, does not feed replicas and does not auto-promote. It takes writes again only
//! after a persisted fence from a leader, history adopted from a primary, or an operator
//! promotion with an explicit `epoch` above every epoch the cluster has used.
//!
//! **Acknowledgement.** Asynchronous replication can lose acknowledged writes if
//! the primary fails before shipping them. With `--replication-sync-ack`, a
//! journaled publish waits for one eligible replica to report at least `WRITTEN`
//! at its offset. The replica may still need to sync the file. A publisher that
//! receives `REPLICATION_TIMEOUT` must reconcile a write already applied locally.
//!
//! **Bookmarks.** Only the leader accepts `BOOKMARK_ACK`. Once it sent the entries they cover,
//! the primary sends its whole named-bookmark set (`REPL_BOOKMARKS`) and from then on what
//! changed in it (`REPL_BOOKMARK_CHANGES`, to replicas whose ack says they take them); the
//! replica makes its own set match, fsyncs it and answers `REPL_BOOKMARKS_ACK`. In
//! sync-ack mode a bookmark is acknowledged only after a replica confirmed both it and the
//! entries it covers, so `MOST_RECENT` on a promoted replica resumes strictly after it.
//! Replicas journal entries at the primary's commit times, so timestamp bookmarks
//! resolve the same way after failover.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::Json;
use futures_util::stream::SplitStream;
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
use tokio_tungstenite::tungstenite::Message as ClientMessage;
use tracing::{error, info, warn};
use volts_storage::extras::RowExtras;
use volts_storage::format::JournalEntry;
use volts_storage::journal::{WalGap, WalTailer};
use volts_storage::ReceiptLevel;

use crate::ack_stream::{AckStream, StreamReceipt};
use crate::bookmarks::BookmarkUpdate;
use crate::checkpoint_policy::{maybe_checkpoint_lane, CheckpointWhen};
use crate::durable_lane::DurableLane;
use crate::replica_lag::{
    BatchPlan, ReplicaLagRow, ReplicaLagSummary, ReplicaProgress, StreamCursor, DEFAULT_STALL_AFTER,
};
use crate::server::AppState;
use crate::topic_registry::TopicRegistry;

const POLL_EVERY: Duration = Duration::from_millis(2);
const HEADS_EVERY: Duration = Duration::from_millis(250);
/// Topics whose next batch is read from disk at the same time, per replica. Each batch read
/// waits in memory until the replica takes it.
const READS_AT_ONCE: usize = 4;
/// Parallel cold topic engine opens on follower reconnect (S28).
const TOPIC_OPENS_AT_ONCE: usize = 4;
/// Maximum bytes per incremental snapshot chunk (S17).
const SNAPSHOT_CHUNK_BYTES: usize = 256 * 1024;
/// Coherent bookmark wait index capacity before falling back to full rescans (S26).
const COHERENT_WAIT_CAP: usize = 8192;
/// Force a full follower progress reconciliation after this many head rounds (S27).
const PROGRESS_RECONCILE_EVERY: u32 = 64;

/// The primary sends heads every [`HEADS_EVERY`]; silence this long means it is gone.
const PRIMARY_SILENCE: Duration = Duration::from_secs(2);
const MAX_MESSAGE_BYTES: usize = 1 << 30;
/// Retry interval for delivering a fence to the old primary after promotion.
const FENCE_RETRY: Duration = Duration::from_millis(500);
/// What a sync-ack confirmation guarantees; see [`ReplicaProgress::written`].
const SYNC_ACK_LEVEL: &str = "written";
const EPOCH_FILE: &str = "replication_epoch.json";

#[derive(Debug, Clone)]
pub struct ReplicationConfig {
    /// Primary admin endpoint, e.g. `ws://10.0.0.5:9100`.
    pub primary: String,
    /// Promote automatically once the primary has been unreachable this long. Without a
    /// quorum this can split-brain if the primary is only partitioned away; fencing then
    /// stops the old primary once the new one reaches it.
    pub promote_after: Option<Duration>,
}

/// First offset each topic wrote in one leader epoch, and the node that led it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EpochStart {
    pub epoch: u64,
    #[serde(default)]
    pub leader: Option<String>,
    #[serde(default)]
    pub starts: BTreeMap<String, u64>,
}

/// A newer leader that fenced this broker off.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Fence {
    pub epoch: u64,
    #[serde(default)]
    pub leader_ws: Option<String>,
    #[serde(default)]
    pub leader_admin: Option<String>,
    /// Node id of the leader that opened `epoch`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub leader_node: Option<String>,
}

/// Whether this broker may serve reads and writes on its topics.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    rename_all = "camelCase",
    tag = "state",
    rename_all_fields = "camelCase"
)]
pub enum ServingState {
    /// All topics that are not otherwise quarantined are readable and writable (when leader).
    Serving,
    /// A newer leader fenced this broker; writes stay rejected until history is re-verified.
    Fenced,
    /// Diverged topics await a replacement checkpoint; reads on them return `NOT_SERVING`.
    ReseedPending {
        topics: BTreeSet<String>,
        #[serde(default)]
        target_offsets: BTreeMap<String, u64>,
    },
}

impl Default for ServingState {
    fn default() -> Self {
        Self::Serving
    }
}

/// Typed refusal when promotion is blocked by outstanding re-seeds (V02).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PromotionRefused {
    pub reason: &'static str,
    pub pending_topics: Vec<String>,
}

/// Persisted leader-epoch state (`replication_epoch.json`).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct EpochRecord {
    /// Stable id of this broker's data dir, naming the leader of each epoch it opened.
    #[serde(default)]
    node: String,
    #[serde(default)]
    history: Vec<EpochStart>,
    #[serde(default)]
    fenced: Option<Fence>,
    /// Topics whose local log diverged from the primary's and await a snapshot re-seed.
    #[serde(default)]
    reseed: BTreeSet<String>,
    #[serde(default)]
    serving_state: ServingState,
}

impl EpochRecord {
    fn sync_serving_from_legacy(&mut self) {
        match &self.serving_state {
            ServingState::ReseedPending {
                topics,
                target_offsets,
            } => {
                self.reseed.clone_from(topics);
                let _ = target_offsets;
            }
            ServingState::Fenced => {}
            ServingState::Serving if !self.reseed.is_empty() => {
                self.serving_state = ServingState::ReseedPending {
                    topics: self.reseed.clone(),
                    target_offsets: BTreeMap::new(),
                };
            }
            ServingState::Serving => {}
        }
        if let ServingState::ReseedPending { topics, .. } = &self.serving_state {
            self.reseed.clone_from(topics);
        }
    }

    fn enter_reseed(&mut self, topics: impl IntoIterator<Item = String>) {
        let mut merged = match &self.serving_state {
            ServingState::ReseedPending { topics, .. } => topics.clone(),
            _ => BTreeSet::new(),
        };
        merged.extend(topics);
        let target_offsets = match &self.serving_state {
            ServingState::ReseedPending { target_offsets, .. } => target_offsets.clone(),
            _ => BTreeMap::new(),
        };
        self.reseed.clone_from(&merged);
        self.serving_state = ServingState::ReseedPending {
            topics: merged,
            target_offsets,
        };
    }

    fn finish_reseed_topic(&mut self, topic: &str, durable_offset: u64) {
        self.reseed.remove(topic);
        if let ServingState::ReseedPending {
            topics,
            target_offsets,
        } = &mut self.serving_state
        {
            topics.remove(topic);
            target_offsets.insert(topic.to_string(), durable_offset);
            if topics.is_empty() {
                self.serving_state = ServingState::Serving;
            }
        }
    }

    fn set_fenced_serving(&mut self) {
        self.serving_state = ServingState::Fenced;
    }

    fn clear_fence_serving_if_done(&mut self) {
        if self.fenced.is_none() && self.reseed.is_empty() {
            self.serving_state = ServingState::Serving;
        }
    }

    fn epoch(&self) -> u64 {
        self.history.last().map_or(0, |e| e.epoch)
    }

    /// Why this record cannot be trusted, if it is internally inconsistent.
    fn inconsistency(&self) -> Option<String> {
        if !self.history.is_empty() && self.node.is_empty() {
            return Some("epoch history without a node id".into());
        }
        if self.history.windows(2).any(|w| w[1].epoch <= w[0].epoch) {
            return Some("epoch history is not strictly increasing".into());
        }
        None
    }
}

/// Load the epoch record at `path`. The second value says why leader ownership is unknown:
/// the file is corrupt, unreadable or inconsistent, or it is missing although `has_data`.
fn load_record(path: &std::path::Path, has_data: bool) -> (EpochRecord, Option<String>) {
    match std::fs::read(path) {
        Ok(bytes) => {
            let why = match serde_json::from_slice::<EpochRecord>(&bytes) {
                Ok(mut rec) => {
                    rec.sync_serving_from_legacy();
                    match rec.inconsistency() {
                        None => return (rec, None),
                        Some(why) => why,
                    }
                }
                Err(e) => e.to_string(),
            };
            let keep = path.with_extension("json.corrupt");
            let kept = std::fs::copy(path, &keep).is_ok();
            let why = if kept {
                format!(
                    "{EPOCH_FILE} is corrupt ({why}); copy kept at {}",
                    keep.display()
                )
            } else {
                format!("{EPOCH_FILE} is corrupt ({why})")
            };
            (EpochRecord::default(), Some(why))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let why = has_data.then(|| {
                format!("{EPOCH_FILE} is missing from a data dir that holds journal data")
            });
            (EpochRecord::default(), why)
        }
        Err(e) => (
            EpochRecord::default(),
            Some(format!("{EPOCH_FILE} is unreadable: {e}")),
        ),
    }
}

/// Whether `data_dir` already holds a broker's journal (default topic or any other topic).
fn holds_journal_data(data_dir: &std::path::Path) -> bool {
    data_dir.join("partition").exists() || data_dir.join("topics").exists()
}

/// A promotion that did not happen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PromoteError {
    /// Not allowed in the current state (unknown ownership without an explicit epoch, or an
    /// explicit epoch that is not above the current one).
    Refused(String),
    /// The new epoch could not be persisted; nothing changed.
    Persist(String),
}

impl std::fmt::Display for PromoteError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refused(why) | Self::Persist(why) => f.write_str(why),
        }
    }
}

/// First offset of `topic` written in an epoch newer than `known`. A broker that knew only
/// `known` and holds entries at or after it wrote them itself, so they diverge from
/// `history`. Topics missing from an epoch's starts did not exist then: offset 1.
fn fork_offset(history: &[EpochStart], known: u64, topic: &str) -> Option<u64> {
    history
        .iter()
        .find(|e| e.epoch > known)
        .map(|e| e.starts.get(topic).copied().unwrap_or(1))
}

#[derive(Debug, Default, Clone, Copy)]
struct TopicLag {
    applied: u64,
    primary_head: u64,
}

/// One replica connection on this primary and the topic streams it follows.
#[derive(Default)]
struct ReplicaConn {
    /// The replica's node id, once it named itself in `REPL_FROM`.
    node: Option<String>,
    streams: BTreeMap<String, Arc<StreamCursor>>,
}

/// `acks`: per-batch confirmations, which replicas send only to a sync-ack primary.
fn stream_json(cursor: &StreamCursor, row: Option<&ReplicaLagRow>, acks: bool) -> Value {
    let reported = cursor.progress();
    let sent = cursor.sent();
    let mut v = json!(reported);
    v["sent"] = json!(sent);
    v["unsentEntries"] = json!(row.map_or(0, |r| r.head.saturating_sub(sent)));
    v["unconfirmedEntries"] = json!(acks.then_some(sent.saturating_sub(reported.applied)));
    if let Some(r) = row {
        v["head"] = json!(r.head);
        v["lagEntries"] = json!(r.replica_lag_entries);
        v["lagBytes"] = json!(r.replica_lag_bytes);
        v["ackLevel"] = json!(r.replica_ack_level);
        v["lastAckAgeMs"] = json!(r.replica_last_ack_age_ms);
        v["state"] = json!(r.state);
        v["batchEntries"] = json!(r.batch_entries);
        v["batchBytes"] = json!(r.batch_bytes);
        v["batchBytesLimit"] = json!(r.batch_bytes_limit);
    }
    v
}

#[derive(Default)]
struct SyncStats {
    confirmed: AtomicU64,
    timeouts: AtomicU64,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct StreamFrontiers {
    applied: u64,
    written: u64,
    synced: u64,
}

impl StreamFrontiers {
    fn merge_progress(&mut self, p: ReplicaProgress) {
        self.applied = self.applied.max(p.applied);
        self.written = self.written.max(p.written);
        self.synced = self.synced.max(p.synced);
    }

    fn satisfies(&self, offset: u64, level: ReceiptLevel) -> bool {
        let at = match level {
            ReceiptLevel::Durable => self.synced,
            ReceiptLevel::Written => self.written,
            ReceiptLevel::Applied => self.applied,
            ReceiptLevel::Received => 0,
        };
        offset <= at && ReceiptLevel::satisfies(self.level_at(offset), level)
    }

    fn level_at(&self, offset: u64) -> ReceiptLevel {
        if offset <= self.synced {
            ReceiptLevel::Durable
        } else if offset <= self.written {
            ReceiptLevel::Written
        } else if offset <= self.applied {
            ReceiptLevel::Applied
        } else {
            ReceiptLevel::Received
        }
    }
}

#[derive(Debug, Default)]
struct ReplicaSession {
    streams: HashMap<AckStream, StreamFrontiers>,
    quorum_eligible: bool,
}

#[derive(Debug)]
struct CoherentWait {
    topic: String,
    data_offset: u64,
    bookmark_version: u64,
    data_required: ReceiptLevel,
    wake: watch::Sender<()>,
}

#[derive(Default)]
struct CoherentWaitRegistry {
    waits: Vec<CoherentWait>,
    by_topic: HashMap<String, Vec<usize>>,
    overflow: bool,
}

impl CoherentWaitRegistry {
    fn register(
        &mut self,
        topic: String,
        data_offset: u64,
        bookmark_version: u64,
        data_required: ReceiptLevel,
    ) -> watch::Receiver<()> {
        let (wake, rx) = watch::channel(());
        if self.waits.len() >= COHERENT_WAIT_CAP {
            self.overflow = true;
            return rx;
        }
        let idx = self.waits.len();
        self.by_topic.entry(topic.clone()).or_default().push(idx);
        self.waits.push(CoherentWait {
            topic,
            data_offset,
            bookmark_version,
            data_required,
            wake,
        });
        rx
    }

    fn remove(&mut self, idx: usize) {
        if idx >= self.waits.len() {
            return;
        }
        self.waits.swap_remove(idx);
        self.rebuild_index();
    }

    fn rebuild_index(&mut self) {
        self.by_topic.clear();
        for (i, w) in self.waits.iter().enumerate() {
            self.by_topic.entry(w.topic.clone()).or_default().push(i);
        }
    }
}

pub struct ReplicationState {
    config: Option<ReplicationConfig>,
    /// Synchronous acknowledgement timeout; `None` is asynchronous replication.
    sync_timeout: Option<Duration>,
    promoted: AtomicBool,
    /// Set while a promotion is cutting over; the follower stops applying entries.
    promoting: AtomicBool,
    fenced: AtomicBool,
    /// A fence applied in memory whose persistence failed (writes stay rejected; the fence
    /// was not confirmed to its leader).
    unpersisted_fence: parking_lot::Mutex<Option<Fence>>,
    /// Why leader ownership is unknown; writes are rejected until it is resolved.
    ownership_unknown: parking_lot::Mutex<Option<String>>,
    connected: AtomicBool,
    replicas_connected: AtomicUsize,
    /// Progress of every connected replica, by connection.
    replica_streams: parking_lot::Mutex<BTreeMap<u64, ReplicaConn>>,
    /// A behind replica that acknowledges no progress this long is stalled.
    stall_after: Duration,
    last_contact: parking_lot::Mutex<Option<Instant>>,
    primary_ws: parking_lot::Mutex<Option<String>>,
    /// Admin endpoint currently followed (the configured primary, or a leader it named).
    follow_target: parking_lot::Mutex<Option<String>>,
    last_error: parking_lot::Mutex<Option<String>>,
    fence_status: parking_lot::Mutex<Option<String>>,
    topics: parking_lot::Mutex<BTreeMap<String, TopicLag>>,
    record: parking_lot::Mutex<EpochRecord>,
    record_path: Option<PathBuf>,
    client_ws: String,
    admin_ws: String,
    /// Presented to the primary's admin listener on the replication stream.
    admin_token: parking_lot::Mutex<Option<crate::auth::AdminToken>>,
    promote_tx: watch::Sender<bool>,
    fence_tx: watch::Sender<bool>,
    /// Per-stream best receipt among quorum-eligible replicas (legacy wait helpers).
    confirmed: parking_lot::Mutex<HashMap<AckStream, watch::Sender<StreamReceipt>>>,
    replica_sessions: parking_lot::Mutex<HashMap<u64, ReplicaSession>>,
    next_replica_id: AtomicU64,
    /// Replicas removed from durable quorums after a local WAL flush failure.
    pub replica_quorum_fenced: AtomicU64,
    /// Wakes replica senders right after a commit (sync-ack mode). A watch
    /// (not `Notify::notify_waiters`) so a commit that lands while a sender
    /// is busy shipping the previous batch is not lost until the poll tick.
    appended: watch::Sender<u64>,
    /// Changes with every receipt a replica reports and when a replica stops counting.
    receipts: watch::Sender<u64>,
    sync_stats: SyncStats,
    /// Highest bookmark-store version a replica confirmed it persisted.
    bookmarks_confirmed: watch::Sender<u64>,
    /// Replica side: the leader's bookmark-store version last mirrored here.
    bookmarks_applied: AtomicU64,
    coherent_waits: parking_lot::Mutex<CoherentWaitRegistry>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FenceReply {
    pub accepted: bool,
    pub epoch: u64,
    pub leader_ws: Option<String>,
    pub leader_admin: Option<String>,
    /// Set when the fence could not be persisted; `accepted` is then `false`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl ReplicationState {
    pub fn new(
        config: Option<ReplicationConfig>,
        sync_timeout: Option<Duration>,
        client_ws: String,
        admin_ws: String,
        data_dir: Option<&std::path::Path>,
    ) -> Self {
        let record_path = data_dir.map(|d| d.join(EPOCH_FILE));
        let (mut record, mut unknown) = match (&record_path, data_dir) {
            (Some(p), Some(d)) => load_record(p, holds_journal_data(d)),
            _ => (EpochRecord::default(), None),
        };
        if let Some(why) = &unknown {
            error!(reason = %why, "leader ownership unknown; starting read-only");
        }
        let fenced = record.fenced.is_some();
        let mut state_record_needs_save = false;
        if record.node.is_empty() {
            record.node = uuid::Uuid::new_v4().to_string();
            state_record_needs_save = unknown.is_none();
        }
        // A broker that takes writes without having been promoted opens its own epoch, unless
        // it led the newest one (a restarted primary). Topics without a recorded start count
        // from offset 1, so replicas holding data from the previous epoch re-seed.
        let led_last = record
            .history
            .last()
            .is_some_and(|e| e.leader.as_deref() == Some(record.node.as_str()));
        if config.is_none() && !led_last && unknown.is_none() {
            let epoch = record.epoch() + 1;
            record.history.push(EpochStart {
                epoch,
                leader: Some(record.node.clone()),
                starts: BTreeMap::new(),
            });
            state_record_needs_save = true;
        }
        if state_record_needs_save {
            if let Err(e) = Self::write_record(record_path.as_deref(), &record) {
                error!(error = %e, "persist leader epoch; starting read-only");
                unknown = Some(format!("could not persist the startup epoch: {e}"));
            }
        }
        record.sync_serving_from_legacy();
        if fenced && !matches!(record.serving_state, ServingState::Fenced) {
            record.set_fenced_serving();
        }
        Self {
            follow_target: parking_lot::Mutex::new(config.as_ref().map(|c| c.primary.clone())),
            config,
            sync_timeout,
            promoted: AtomicBool::new(false),
            promoting: AtomicBool::new(false),
            fenced: AtomicBool::new(fenced),
            unpersisted_fence: parking_lot::Mutex::new(None),
            ownership_unknown: parking_lot::Mutex::new(unknown),
            connected: AtomicBool::new(false),
            replicas_connected: AtomicUsize::new(0),
            replica_streams: parking_lot::Mutex::new(BTreeMap::new()),
            stall_after: DEFAULT_STALL_AFTER,
            last_contact: parking_lot::Mutex::new(None),
            primary_ws: parking_lot::Mutex::new(None),
            last_error: parking_lot::Mutex::new(None),
            fence_status: parking_lot::Mutex::new(None),
            topics: parking_lot::Mutex::new(BTreeMap::new()),
            record: parking_lot::Mutex::new(record),
            record_path,
            client_ws,
            admin_ws,
            admin_token: parking_lot::Mutex::new(None),
            promote_tx: watch::channel(false).0,
            fence_tx: watch::channel(fenced).0,
            confirmed: parking_lot::Mutex::new(HashMap::new()),
            replica_sessions: parking_lot::Mutex::new(HashMap::new()),
            next_replica_id: AtomicU64::new(1),
            replica_quorum_fenced: AtomicU64::new(0),
            appended: watch::channel(0).0,
            receipts: watch::channel(0).0,
            sync_stats: SyncStats::default(),
            bookmarks_confirmed: watch::channel(0).0,
            bookmarks_applied: AtomicU64::new(0),
            coherent_waits: parking_lot::Mutex::new(CoherentWaitRegistry::default()),
        }
    }

    fn wake_coherent_for_topic(&self, topic: &str) {
        let mut reg = self.coherent_waits.lock();
        if reg.overflow {
            drop(reg);
            self.notify_receipts();
            return;
        }
        let Some(idxs) = reg.by_topic.get(topic).cloned() else {
            return;
        };
        let mut done = Vec::new();
        for i in idxs {
            let Some(w) = reg.waits.get(i) else {
                continue;
            };
            if self.any_replica_covers_bookmark(
                &w.topic,
                w.data_offset,
                w.bookmark_version,
                w.data_required,
            ) {
                let _ = w.wake.send(());
                done.push(i);
            }
        }
        for i in done.into_iter().rev() {
            reg.remove(i);
        }
    }

    fn wake_coherent_bookmarks(&self) {
        let mut reg = self.coherent_waits.lock();
        if reg.overflow {
            drop(reg);
            self.notify_receipts();
            return;
        }
        let mut done = Vec::new();
        for (i, w) in reg.waits.iter().enumerate() {
            if self.any_replica_covers_bookmark(
                &w.topic,
                w.data_offset,
                w.bookmark_version,
                w.data_required,
            ) {
                let _ = w.wake.send(());
                done.push(i);
            }
        }
        for i in done.into_iter().rev() {
            reg.remove(i);
        }
    }

    /// A connected replica that is behind and acknowledges no progress for `after` is
    /// reported as stalled.
    pub fn set_stall_after(&mut self, after: Duration) {
        self.stall_after = after;
    }

    #[doc(hidden)]
    pub fn register_replica(&self) -> u64 {
        let id = self.next_replica_id.fetch_add(1, Ordering::Relaxed);
        self.replica_sessions.lock().insert(
            id,
            ReplicaSession {
                quorum_eligible: true,
                ..ReplicaSession::default()
            },
        );
        id
    }

    fn unregister_replica(&self, id: u64) {
        self.replica_sessions.lock().remove(&id);
        self.notify_receipts();
    }

    fn fence_replica_from_quorum(&self, id: u64) {
        let mut guard = self.replica_sessions.lock();
        if let Some(s) = guard.get_mut(&id) {
            if s.quorum_eligible {
                s.quorum_eligible = false;
                self.replica_quorum_fenced.fetch_add(1, Ordering::Relaxed);
                drop(guard);
                self.notify_receipts();
            }
        }
    }

    fn best_frontiers(&self, stream: &AckStream) -> StreamFrontiers {
        self.replica_sessions
            .lock()
            .values()
            .filter(|s| s.quorum_eligible)
            .filter_map(|s| s.streams.get(stream).copied())
            .fold(StreamFrontiers::default(), |mut acc, f| {
                acc.applied = acc.applied.max(f.applied);
                acc.written = acc.written.max(f.written);
                acc.synced = acc.synced.max(f.synced);
                acc
            })
    }

    fn best_receipt(&self, stream: &AckStream) -> StreamReceipt {
        let f = self.best_frontiers(stream);
        let offset = f.written.max(f.applied);
        StreamReceipt {
            offset,
            level: f.level_at(offset),
        }
    }

    pub(crate) fn any_replica_confirms(
        &self,
        stream: &AckStream,
        offset: u64,
        required: ReceiptLevel,
    ) -> bool {
        self.replica_sessions.lock().values().any(|s| {
            s.quorum_eligible
                && s.streams
                    .get(stream)
                    .is_some_and(|f| f.satisfies(offset, required))
        })
    }

    fn session_covers_bookmark(
        s: &ReplicaSession,
        topic: &str,
        data_offset: u64,
        bookmark_version: u64,
        data_required: ReceiptLevel,
    ) -> bool {
        if !s.quorum_eligible {
            return false;
        }
        let data = s
            .streams
            .get(&AckStream::data_topic(topic))
            .copied()
            .unwrap_or_default();
        let bm = s
            .streams
            .get(&AckStream::Bookmarks)
            .copied()
            .unwrap_or_default();
        data.satisfies(data_offset, data_required)
            && bm.satisfies(bookmark_version, ReceiptLevel::Written)
    }

    fn any_replica_covers_bookmark(
        &self,
        topic: &str,
        data_offset: u64,
        bookmark_version: u64,
        data_required: ReceiptLevel,
    ) -> bool {
        self.replica_sessions.lock().values().any(|s| {
            Self::session_covers_bookmark(s, topic, data_offset, bookmark_version, data_required)
        })
    }

    /// Whether this broker currently follows a primary (configured and not promoted).
    pub fn is_replica(&self) -> bool {
        self.config.is_some() && !self.promoted.load(Ordering::SeqCst)
    }

    /// Whether a newer leader fenced this broker off.
    pub fn is_fenced(&self) -> bool {
        self.fenced.load(Ordering::SeqCst)
    }

    /// Current leader epoch (0 for a replica that has not met a primary yet).
    pub fn epoch(&self) -> u64 {
        self.record.lock().epoch()
    }

    pub fn primary_ws(&self) -> Option<String> {
        self.primary_ws.lock().clone()
    }

    /// Advisory concurrent publishing is limited to standalone brokers.
    pub(crate) fn standalone(&self) -> bool {
        self.config.is_none()
            && self.sync_timeout.is_none()
            && self.replicas_connected.load(Ordering::SeqCst) == 0
    }

    pub fn sync_ack(&self) -> Option<Duration> {
        self.sync_timeout
    }

    /// Receiver that flips to `true` when this broker is fenced.
    pub fn subscribe_fence(&self) -> watch::Receiver<bool> {
        self.fence_tx.subscribe()
    }

    /// Why leader ownership is unknown (writes rejected until a verified promotion or fence).
    pub fn ownership_unknown(&self) -> Option<String> {
        self.ownership_unknown.lock().clone()
    }

    /// Whether a topic's SOW reads must be refused while a replacement snapshot is pending.
    pub fn topic_reads_quarantined(&self, topic: &str) -> bool {
        let rec = self.record.lock();
        matches!(
            &rec.serving_state,
            ServingState::ReseedPending { topics, .. } if topics.contains(topic)
        )
    }

    /// Outstanding re-seed topics block promotion (V02).
    pub fn reseed_pending(&self) -> bool {
        !self.record.lock().reseed.is_empty()
    }

    /// Admin-visible refusal when promotion is blocked by re-seed state.
    pub fn promotion_refusal(&self) -> Option<PromotionRefused> {
        let rec = self.record.lock();
        if rec.reseed.is_empty() {
            return None;
        }
        Some(PromotionRefused {
            reason: "reseed_pending",
            pending_topics: rec.reseed.iter().cloned().collect(),
        })
    }

    pub fn serving_state(&self) -> ServingState {
        self.record.lock().serving_state.clone()
    }

    /// Whether this broker must reject writes: replica, fenced, ownership unknown, or re-seed.
    pub fn writes_blocked(&self) -> bool {
        self.is_fenced()
            || self.is_replica()
            || self.ownership_unknown.lock().is_some()
            || self.reseed_pending()
    }

    /// The newest fence in force, persisted or applied in memory only.
    fn fence_record(&self) -> Option<Fence> {
        let persisted = self.record.lock().fenced.clone();
        let volatile = self.unpersisted_fence.lock().clone();
        match (persisted, volatile) {
            (Some(p), Some(v)) if v.epoch > p.epoch => Some(v),
            (p, v) => p.or(v),
        }
    }

    /// Role reported to clients: `primary`, `replica`, `fenced` or `read_only` (leader
    /// ownership unknown).
    pub fn role(&self) -> &'static str {
        if self.is_fenced() {
            "fenced"
        } else if self.is_replica() {
            "replica"
        } else if self.ownership_unknown.lock().is_some() {
            "read_only"
        } else {
            "primary"
        }
    }

    /// Client URL of the broker that takes writes, as far as this broker knows.
    pub fn leader_ws(&self) -> Option<String> {
        if let Some(f) = self.fence_record() {
            return f.leader_ws;
        }
        if self.is_replica() {
            return self.primary_ws();
        }
        if self.ownership_unknown.lock().is_some() {
            return None;
        }
        Some(self.client_ws.clone())
    }

    /// `NOT_LEADER` for a write this broker must not take (replica, fenced, or ownership
    /// unknown).
    pub fn write_rejection(&self, rid: &str) -> Option<Value> {
        if !self.writes_blocked() {
            return None;
        }
        let unknown = self.ownership_unknown();
        let (message, epoch) = match (self.fence_record(), unknown) {
            (Some(f), _) => (format!("fenced by leader epoch {}", f.epoch), f.epoch),
            (None, _) if self.is_replica() => {
                ("replica; publish to the primary".to_string(), self.epoch())
            }
            (None, Some(why)) => (
                format!("leader ownership unknown ({why}); awaiting a verified promotion or fence"),
                self.epoch(),
            ),
            (None, None) => ("not the leader".to_string(), self.epoch()),
        };
        Some(json!({
            "op": "ERROR",
            "rid": rid,
            "code": "NOT_LEADER",
            "retryable": true,
            "leaderWs": self.leader_ws(),
            "epoch": epoch,
            "message": message,
        }))
    }

    /// `NOT_LEADER` for a client that has already seen a newer epoch than this broker's.
    pub fn stale_for_client(&self, rid: &str, client_epoch: u64) -> Option<Value> {
        let epoch = self.epoch();
        (client_epoch > epoch).then(|| {
            json!({
                "op": "ERROR",
                "rid": rid,
                "code": "NOT_LEADER",
                "retryable": true,
                "leaderWs": Value::Null,
                "epoch": epoch,
                "message": format!("broker epoch {epoch} is behind client epoch {client_epoch}"),
            })
        })
    }

    /// Atomically replace the record at `path`: temp file, fsync, rename, fsync the directory.
    fn write_record(path: Option<&std::path::Path>, record: &EpochRecord) -> std::io::Result<()> {
        let Some(path) = path else {
            return Ok(());
        };
        let tmp = path.with_extension("json.tmp");
        let bytes = serde_json::to_vec_pretty(record).map_err(std::io::Error::other)?;
        {
            use std::io::Write;
            let mut f = std::fs::File::create(&tmp)?;
            f.write_all(&bytes)?;
            f.sync_all()?;
        }
        std::fs::rename(&tmp, path)?;
        if let Some(dir) = path.parent() {
            volts_storage::checkpoint::sync_dir(dir)?;
        }
        Ok(())
    }

    /// Apply `f` to a copy of the record, persist it, and only then make it current. On a
    /// persistence failure the in-memory record is unchanged.
    fn update_record(&self, f: impl FnOnce(&mut EpochRecord)) -> std::io::Result<()> {
        let mut rec = self.record.lock();
        let mut next = rec.clone();
        f(&mut next);
        Self::write_record(self.record_path.as_deref(), &next)?;
        *rec = next;
        Ok(())
    }

    /// Stop following and make every topic writable under a new leader epoch, persisted
    /// before any write is accepted. Then fence the old primary in the background.
    ///
    /// `epoch` is an operator-verified epoch above every epoch the cluster has used; it is
    /// required when leader ownership is unknown, which also lets a read-only primary
    /// resume writes.
    pub async fn promote(
        self: &Arc<Self>,
        topics: &Arc<TopicRegistry>,
        epoch: Option<u64>,
    ) -> Result<bool, PromoteError> {
        if self.is_fenced() {
            return Ok(false);
        }
        if let Some(refused) = self.promotion_refusal() {
            return Err(PromoteError::Refused(format!(
                "promotion refused while re-seeding topics: {}",
                refused.pending_topics.join(", ")
            )));
        }
        let unknown = self.ownership_unknown();
        if unknown.is_none() && !self.is_replica() {
            return Ok(false);
        }
        if let (Some(why), None) = (&unknown, epoch) {
            return Err(PromoteError::Refused(format!(
                "leader ownership is unknown ({why}); promote with an explicit epoch above \
                 every epoch this cluster has used"
            )));
        }
        if self.promoting.swap(true, Ordering::SeqCst) {
            return Ok(false);
        }
        let mut starts = BTreeMap::new();
        for topic in topics.list_topics().await {
            let Some(eng) = topics.existing(Some(&topic)) else {
                continue;
            };
            let next = eng.read().await.committed_offset() + 1;
            starts.insert(topic, next);
        }
        let opened = {
            let mut rec = self.record.lock();
            let current = rec.epoch();
            let next_epoch = epoch.unwrap_or(current + 1);
            if next_epoch <= current {
                Err(PromoteError::Refused(format!(
                    "epoch {next_epoch} is not above the current epoch {current}"
                )))
            } else {
                let mut next = rec.clone();
                next.history.push(EpochStart {
                    epoch: next_epoch,
                    leader: Some(rec.node.clone()),
                    starts,
                });
                match Self::write_record(self.record_path.as_deref(), &next) {
                    Ok(()) => {
                        *rec = next;
                        Ok(next_epoch)
                    }
                    Err(e) => Err(PromoteError::Persist(format!(
                        "persist leader epoch {next_epoch}: {e}"
                    ))),
                }
            }
        };
        let epoch = match opened {
            Ok(epoch) => epoch,
            Err(e) => {
                self.promoting.store(false, Ordering::SeqCst);
                return Err(e);
            }
        };
        *self.ownership_unknown.lock() = None;
        if self.config.is_some() {
            self.promoted.store(true, Ordering::SeqCst);
            let _ = self.promote_tx.send(true);
        }
        topics.set_follower(false).await;
        self.promoting.store(false, Ordering::SeqCst);
        info!(epoch, "promoted to primary");
        if let Some(target) = self.follow_target.lock().clone() {
            let fence = Fence {
                epoch,
                leader_ws: Some(self.client_ws.clone()),
                leader_admin: Some(self.admin_ws.clone()),
                leader_node: Some(self.record.lock().node.clone()),
            };
            tokio::spawn(run_fencer(self.clone(), topics.clone(), target, fence));
        }
        Ok(true)
    }

    /// Apply a fence from a leader of `req.epoch`. Accepted when it is newer than this
    /// broker's epoch and any fence it already holds (or repeats that fence); otherwise the
    /// reply names the epoch and leader that win.
    pub async fn fence(&self, req: Fence, topics: &TopicRegistry) -> FenceReply {
        let reply = {
            let rec = self.record.lock();
            let follows_leader = req.leader_node.is_some()
                && rec
                    .history
                    .last()
                    .is_some_and(|e| e.epoch == req.epoch && e.leader == req.leader_node);
            match &rec.fenced {
                // Already replicating from that leader's epoch: nothing left to fence.
                None if follows_leader => Some((self.accepted(&req), false)),
                Some(f) if *f == req => Some((self.accepted(f), false)),
                Some(f) if f.epoch >= req.epoch => Some((
                    FenceReply {
                        accepted: false,
                        epoch: f.epoch,
                        leader_ws: f.leader_ws.clone(),
                        leader_admin: f.leader_admin.clone(),
                        error: None,
                    },
                    false,
                )),
                // Leader URLs are filled in below: `leader_ws` takes the record lock held here.
                None if req.epoch <= rec.epoch() => Some((
                    FenceReply {
                        accepted: false,
                        epoch: rec.epoch(),
                        leader_ws: None,
                        leader_admin: None,
                        error: None,
                    },
                    true,
                )),
                _ => None,
            }
        };
        if let Some((mut reply, stale)) = reply {
            if stale {
                reply.leader_ws = self.leader_ws();
                reply.leader_admin = if self.is_replica() {
                    self.follow_target.lock().clone()
                } else {
                    Some(self.admin_ws.clone())
                };
            }
            return reply;
        }
        match self.apply_fence(req.clone(), topics).await {
            Ok(()) => self.accepted(&req),
            Err(e) => FenceReply {
                accepted: false,
                epoch: req.epoch,
                leader_ws: req.leader_ws,
                leader_admin: req.leader_admin,
                error: Some(e),
            },
        }
    }

    fn accepted(&self, f: &Fence) -> FenceReply {
        FenceReply {
            accepted: true,
            epoch: f.epoch,
            leader_ws: f.leader_ws.clone(),
            leader_admin: f.leader_admin.clone(),
            error: None,
        }
    }

    /// Persist `fence`, then stop taking writes. If it cannot be persisted, writes stop
    /// anyway (in memory only) and the error is returned so the fence is not confirmed.
    async fn apply_fence(&self, fence: Fence, topics: &TopicRegistry) -> Result<(), String> {
        let epoch = fence.epoch;
        let persisted = self.update_record(|rec| {
            rec.fenced = Some(fence.clone());
            rec.set_fenced_serving();
        });
        match &persisted {
            Ok(()) => {
                warn!(
                    epoch,
                    leader = fence.leader_ws.as_deref().unwrap_or("unknown"),
                    "fenced by a newer leader; rejecting writes"
                );
                *self.unpersisted_fence.lock() = None;
                *self.ownership_unknown.lock() = None;
            }
            Err(e) => {
                error!(
                    epoch,
                    error = %e,
                    "could not persist fence; rejecting writes without confirming it"
                );
                *self.unpersisted_fence.lock() = Some(fence);
            }
        }
        self.fenced.store(true, Ordering::SeqCst);
        topics.set_follower(true).await;
        let _ = self.fence_tx.send(true);
        persisted.map_err(|e| format!("persist fence at epoch {epoch}: {e}"))
    }

    /// Adopt a primary's epoch history (after this replica checked its log against it).
    /// A fence older than the adopted epoch no longer applies. Persisted first; on failure
    /// nothing changes in memory.
    fn adopt_history(
        &self,
        history: Vec<EpochStart>,
        reseed: &BTreeSet<String>,
    ) -> std::io::Result<()> {
        let epoch = history.last().map_or(0, |e| e.epoch);
        self.update_record(|rec| {
            if history.len() >= rec.history.len() {
                rec.history = history;
            }
            if !reseed.is_empty() {
                rec.enter_reseed(reseed.iter().cloned());
            }
            if rec.fenced.as_ref().is_some_and(|f| f.epoch <= epoch) {
                rec.fenced = None;
                rec.clear_fence_serving_if_done();
            }
        })?;
        *self.ownership_unknown.lock() = None;
        {
            let mut volatile = self.unpersisted_fence.lock();
            if volatile.as_ref().is_some_and(|f| f.epoch <= epoch) {
                *volatile = None;
            }
        }
        if self.is_fenced() && self.fence_record().is_none() {
            self.fenced.store(false, Ordering::SeqCst);
            let _ = self.fence_tx.send(false);
        }
        Ok(())
    }

    fn may_apply(&self) -> bool {
        self.is_replica() && !self.promoting.load(Ordering::SeqCst)
    }

    fn notify_receipts(&self) {
        self.receipts.send_modify(|n| *n = n.wrapping_add(1));
    }

    /// Wake replica senders after a commit (sync-ack mode only).
    pub fn notify_appended(&self) {
        self.appended.send_modify(|n| *n = n.wrapping_add(1));
    }

    /// Record what replica `id` reports, and release sync-ack writers waiting for one
    /// replica to have the offset in its journal. What is only applied confirms nothing.
    fn replica_reported(&self, id: u64, topic: &str, progress: ReplicaProgress) {
        let cursor = self
            .replica_streams
            .lock()
            .get(&id)
            .and_then(|c| c.streams.get(topic).cloned());
        if let Some(cursor) = cursor {
            cursor.acknowledge(progress);
        }
        self.confirm_progress(id, topic, progress);
    }

    fn confirm_progress(&self, id: u64, topic: &str, progress: ReplicaProgress) {
        self.confirm_session_progress(id, AckStream::data_topic(topic), progress);
        self.wake_coherent_for_topic(topic);
    }

    /// Replica `id` asked for `topic` from `progress`; any earlier stream of it is replaced.
    fn open_stream(
        &self,
        id: u64,
        node: Option<String>,
        topic: &str,
        progress: ReplicaProgress,
    ) -> Arc<StreamCursor> {
        let cursor = Arc::new(StreamCursor::new(progress));
        if let Some(conn) = self.replica_streams.lock().get_mut(&id) {
            if node.is_some() {
                conn.node = node;
            }
            conn.streams.insert(topic.to_string(), cursor.clone());
        }
        cursor
    }

    /// Backlog of every connected replica on every stream it follows, read now.
    pub fn replica_lag(&self) -> ReplicaLagSummary {
        let epoch = self.epoch();
        let streams: Vec<(u64, Option<String>, String, Arc<StreamCursor>)> = self
            .replica_streams
            .lock()
            .iter()
            .flat_map(|(id, c)| {
                c.streams
                    .iter()
                    .map(|(t, s)| (*id, c.node.clone(), t.clone(), s.clone()))
            })
            .collect();
        let rows = streams
            .into_iter()
            .filter_map(|(id, node, topic, cursor)| {
                let b = cursor.backlog(self.stall_after)?;
                Some(ReplicaLagRow::new(id, node, epoch, &topic, &cursor, b))
            })
            .collect();
        ReplicaLagSummary::from_rows(rows)
    }

    fn publish_stream_receipt(&self, stream: AckStream, receipt: StreamReceipt) {
        let mut map = self.confirmed.lock();
        let tx = map
            .entry(stream)
            .or_insert_with(|| watch::channel(receipt).0);
        tx.send_if_modified(|v| {
            let newer = receipt.offset > v.offset
                || (receipt.offset == v.offset && receipt.level > v.level);
            if newer {
                *v = receipt;
            }
            newer
        });
    }

    fn confirm_session_progress(
        &self,
        replica_id: u64,
        stream: AckStream,
        progress: ReplicaProgress,
    ) {
        {
            let mut sessions = self.replica_sessions.lock();
            let Some(s) = sessions.get_mut(&replica_id) else {
                return;
            };
            if !s.quorum_eligible {
                return;
            }
            let slot = s.streams.entry(stream.clone()).or_default();
            slot.merge_progress(progress);
        }
        let best = self.best_receipt(&stream);
        self.publish_stream_receipt(stream, best);
        self.notify_receipts();
    }

    fn confirm_stream(&self, replica_id: u64, stream: AckStream, offset: u64, level: ReceiptLevel) {
        let progress = ReplicaProgress {
            applied: offset,
            written: if ReceiptLevel::satisfies(level, ReceiptLevel::Written) {
                offset
            } else {
                0
            },
            synced: if ReceiptLevel::satisfies(level, ReceiptLevel::Durable) {
                offset
            } else {
                0
            },
        };
        self.confirm_session_progress(replica_id, stream.clone(), progress);
        if matches!(stream, AckStream::Bookmarks) {
            self.wake_coherent_bookmarks();
        }
    }

    #[doc(hidden)]
    pub fn confirm(&self, replica_id: u64, topic: &str, offset: u64, level: ReceiptLevel) {
        self.confirm_stream(replica_id, AckStream::data_topic(topic), offset, level);
        self.wake_coherent_for_topic(topic);
    }

    /// In synchronous mode, wait for one eligible replica to confirm the
    /// requested level through `offset`. With synchronous confirmation disabled,
    /// this returns immediately and conveys no evidence of remote progress.
    pub async fn await_replicated(
        &self,
        topic: &str,
        offset: u64,
        required: ReceiptLevel,
    ) -> Result<(), String> {
        let Some(timeout) = self.sync_timeout else {
            return Ok(());
        };
        let stream = AckStream::data_topic(topic);
        let mut rx = {
            let mut map = self.confirmed.lock();
            map.entry(stream.clone())
                .or_insert_with(|| watch::channel(self.best_receipt(&stream)).0)
                .subscribe()
        };
        if self.any_replica_confirms(&stream, offset, required) {
            self.sync_stats.confirmed.fetch_add(1, Ordering::Relaxed);
            return Ok(());
        }
        if self.replicas_connected.load(Ordering::SeqCst) == 0 {
            self.sync_stats.timeouts.fetch_add(1, Ordering::Relaxed);
            return Err(format!(
                "applied locally at offset {offset}; no replica is connected to confirm it"
            ));
        }
        let reached = tokio::time::timeout(timeout, async {
            loop {
                if self.any_replica_confirms(&stream, offset, required) {
                    return true;
                }
                if rx.changed().await.is_err() {
                    return false;
                }
            }
        })
        .await;
        match reached {
            Ok(true) => {
                self.sync_stats.confirmed.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
            _ => {
                self.sync_stats.timeouts.fetch_add(1, Ordering::Relaxed);
                Err(format!(
                    "applied locally at offset {offset}; no replica confirmed {required:?} within {} ms",
                    timeout.as_millis()
                ))
            }
        }
    }

    #[doc(hidden)]
    pub fn confirm_bookmarks(&self, replica_id: u64, version: u64, level: ReceiptLevel) {
        self.confirm_stream(replica_id, AckStream::Bookmarks, version, level);
        self.bookmarks_confirmed.send_if_modified(|v| {
            let newer = version > *v;
            if newer {
                *v = version;
            }
            newer
        });
    }

    /// Wait for one eligible replica to cover both the data and the bookmark.
    /// Combining the best position from two replicas could acknowledge a
    /// cursor on a node that has yet to receive the records it covers.
    pub async fn await_coherent_bookmark(
        &self,
        topic: &str,
        data_offset: u64,
        bookmark_version: u64,
        data_required: ReceiptLevel,
    ) -> Result<(), String> {
        let Some(timeout) = self.sync_timeout else {
            return Ok(());
        };
        if self.any_replica_covers_bookmark(topic, data_offset, bookmark_version, data_required) {
            return Ok(());
        }
        if self.replicas_connected.load(Ordering::SeqCst) == 0 {
            self.sync_stats.timeouts.fetch_add(1, Ordering::Relaxed);
            return Err("bookmark persisted locally; no replica is connected to confirm it".into());
        }
        let mut rx = self.coherent_waits.lock().register(
            topic.to_string(),
            data_offset,
            bookmark_version,
            data_required,
        );
        let mut global = self.receipts.subscribe();
        let reached = tokio::time::timeout(timeout, async {
            loop {
                if self.any_replica_covers_bookmark(
                    topic,
                    data_offset,
                    bookmark_version,
                    data_required,
                ) {
                    return true;
                }
                tokio::select! {
                    changed = rx.changed() => {
                        if changed.is_err() {
                            return false;
                        }
                    }
                    g = global.changed() => {
                        if g.is_err() {
                            return false;
                        }
                    }
                }
            }
        })
        .await;
        match reached {
            Ok(true) => Ok(()),
            _ => {
                self.sync_stats.timeouts.fetch_add(1, Ordering::Relaxed);
                Err(format!(
                    "bookmark persisted locally; no eligible replica confirmed data and bookmarks within {} ms",
                    timeout.as_millis()
                ))
            }
        }
    }

    /// Wait until a replica confirms it persisted bookmark-store `version` (sync-ack mode).
    pub async fn await_bookmarks(&self, version: u64) -> Result<(), String> {
        let Some(timeout) = self.sync_timeout else {
            return Ok(());
        };
        let mut rx = self.bookmarks_confirmed.subscribe();
        if *rx.borrow() >= version {
            return Ok(());
        }
        if self.replicas_connected.load(Ordering::SeqCst) == 0 {
            self.sync_stats.timeouts.fetch_add(1, Ordering::Relaxed);
            return Err("bookmark persisted locally; no replica is connected to confirm it".into());
        }
        self.appended.send_modify(|n| *n = n.wrapping_add(1));
        let reached = tokio::time::timeout(timeout, rx.wait_for(|v| *v >= version)).await;
        match reached {
            Ok(Ok(_)) => Ok(()),
            _ => {
                self.sync_stats.timeouts.fetch_add(1, Ordering::Relaxed);
                Err(format!(
                    "bookmark persisted locally; no replica confirmed it within {} ms",
                    timeout.as_millis()
                ))
            }
        }
    }

    /// Entries of one topic that a replica is missing, at worst: this broker's own on a
    /// replica, head minus acknowledged offset of each replica stream on a primary.
    pub fn lag_entries_max(&self) -> u64 {
        let own = self
            .topics
            .lock()
            .values()
            .map(|l| l.primary_head.saturating_sub(l.applied))
            .max()
            .unwrap_or(0);
        own.max(self.replica_lag().replica_lag_entries_max)
    }

    pub fn status(&self) -> Value {
        let unknown = self.ownership_unknown();
        let role = if self.is_fenced() {
            "fenced"
        } else {
            match (&self.config, self.promoted.load(Ordering::SeqCst)) {
                (None, _) if unknown.is_some() => "read_only",
                (None, _) => "primary",
                (Some(_), false) => "replica",
                (Some(_), true) => "promoted",
            }
        };
        let unpersisted_fence = self.unpersisted_fence.lock().clone();
        let topics: BTreeMap<String, Value> = self
            .topics
            .lock()
            .iter()
            .map(|(t, lag)| {
                (
                    t.clone(),
                    json!({
                        "appliedOffset": lag.applied,
                        "primaryHead": lag.primary_head,
                        "lagEntries": lag.primary_head.saturating_sub(lag.applied),
                    }),
                )
            })
            .collect();
        let since_contact = self
            .last_contact
            .lock()
            .map(|t| t.elapsed().as_millis() as u64);
        let rec = self.record.lock().clone();
        let lag = self.replica_lag();
        json!({
            "role": role,
            "epoch": rec.epoch(),
            "epochHistory": rec.history,
            "fencedBy": self.fence_record(),
            "fenceUnpersisted": unpersisted_fence.is_some(),
            "ownership": if unknown.is_some() { "unknown" } else { "verified" },
            "ownershipUnknown": unknown,
            "pendingReseed": rec.reseed,
            "servingState": rec.serving_state,
            "promotionRefused": self.promotion_refusal(),
            "primary": self.config.as_ref().map(|c| c.primary.clone()),
            "following": self.follow_target.lock().clone(),
            "primaryWs": self.primary_ws(),
            "connected": self.connected.load(Ordering::SeqCst),
            "msSinceContact": since_contact,
            "autoPromoteAfterMs": self
                .config
                .as_ref()
                .and_then(|c| c.promote_after)
                .map(|d| d.as_millis() as u64),
            "syncAck": self.sync_timeout.map(|t| json!({
                "timeoutMs": t.as_millis() as u64,
                "level": SYNC_ACK_LEVEL,
                "requiredReplicas": 1,
                "confirmedBatches": self.sync_stats.confirmed.load(Ordering::Relaxed),
                "timeouts": self.sync_stats.timeouts.load(Ordering::Relaxed),
                "replicaQuorumFenced": self.replica_quorum_fenced.load(Ordering::Relaxed),
            })),
            "fencing": self.fence_status.lock().clone(),
            "replicasConnected": self.replicas_connected.load(Ordering::SeqCst),
            "replicas": self.replicas_json(&lag),
            "replicaLag": {
                "entriesMax": lag.replica_lag_entries_max,
                "bytesMax": lag.replica_lag_bytes_max,
                "lastAckAgeMsMax": lag.replica_last_ack_age_ms_max,
                "stalled": lag.replicas_stalled,
                "stallAfterMs": self.stall_after.as_millis() as u64,
            },
            "bookmarks": {
                "confirmedVersion": *self.bookmarks_confirmed.borrow(),
                "appliedVersion": self.bookmarks_applied.load(Ordering::Relaxed),
            },
            "lastError": self.last_error.lock().clone(),
            "topics": topics,
        })
    }

    fn replicas_json(&self, lag: &ReplicaLagSummary) -> Vec<Value> {
        let acks = self.sync_timeout.is_some();
        self.replica_streams
            .lock()
            .iter()
            .map(|(id, conn)| {
                let topics: BTreeMap<_, _> = conn
                    .streams
                    .iter()
                    .map(|(t, s)| {
                        let row = lag.rows.iter().find(|r| r.replica == *id && &r.topic == t);
                        (t, stream_json(s, row, acks))
                    })
                    .collect();
                json!({"id": id, "node": conn.node, "topics": topics})
            })
            .collect()
    }

    /// Replication summary for `/readyz`: stalled replicas are listed, never hidden.
    pub fn readiness(&self) -> Value {
        let lag = self.replica_lag();
        let stalled: Vec<&ReplicaLagRow> = lag
            .rows
            .iter()
            .filter(|r| r.state == crate::replica_lag::LagState::Stalled)
            .collect();
        json!({
            "role": self.role(),
            "epoch": self.epoch(),
            "replicasConnected": self.replicas_connected.load(Ordering::SeqCst),
            "replicasStalled": lag.replicas_stalled,
            "replicaLagEntriesMax": lag.replica_lag_entries_max,
            "stalled": stalled,
        })
    }

    pub fn set_admin_token(&self, token: Option<crate::auth::AdminToken>) {
        *self.admin_token.lock() = token;
    }

    fn data_dir(&self) -> Option<&std::path::Path> {
        self.record_path.as_deref()?.parent()
    }

    /// Test hook (`VOLTS_REPL_HOLD_RESEED=1`): block until `reseed-hold.release` exists in the data dir.
    pub(crate) async fn wait_for_test_reseed_hold_release(&self) {
        if std::env::var_os("VOLTS_REPL_HOLD_RESEED").is_none() {
            return;
        }
        let Some(dir) = self.data_dir() else {
            return;
        };
        let release = dir.join("reseed-hold.release");
        while !release.exists() {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    fn touch(&self) {
        *self.last_contact.lock() = Some(Instant::now());
    }

    fn set_error(&self, err: impl Into<String>) {
        let err = err.into();
        warn!(error = %err, "replication");
        *self.last_error.lock() = Some(err);
    }
}

fn stream_url(admin: &str) -> String {
    format!("{}/replication/v1/stream", admin.trim_end_matches('/'))
}

type ClientWs =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn connect(url: &str, token: Option<&crate::auth::AdminToken>) -> Result<ClientWs, String> {
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    let mut request = url
        .into_client_request()
        .map_err(|e| format!("connect {url}: {e}"))?;
    if let Some(token) = token {
        let value = token
            .authorization()
            .parse()
            .map_err(|_| format!("connect {url}: admin token is not a valid header value"))?;
        request.headers_mut().insert(
            tokio_tungstenite::tungstenite::http::header::AUTHORIZATION,
            value,
        );
    }
    let ws_config = tokio_tungstenite::tungstenite::protocol::WebSocketConfig {
        max_message_size: Some(MAX_MESSAGE_BYTES),
        max_frame_size: Some(MAX_MESSAGE_BYTES),
        ..Default::default()
    };
    tokio_tungstenite::connect_async_with_config(request, Some(ws_config), true)
        .await
        .map(|(s, _)| s)
        .map_err(|e| format!("connect {url}: {e}"))
}

/// Deliver `fence` to the old primary at `target` until it is accepted, or until the old
/// primary shows a fence that outranks this leader (then this broker steps down).
async fn run_fencer(
    repl: Arc<ReplicationState>,
    topics: Arc<TopicRegistry>,
    target: String,
    fence: Fence,
) {
    let url = stream_url(&target);
    while !repl.is_fenced() {
        let token = repl.admin_token.lock().clone();
        match fence_once(&url, &fence, token.as_ref()).await {
            Ok(FenceReplyMsg {
                error: Some(err), ..
            }) => {
                *repl.fence_status.lock() =
                    Some(format!("{target} could not persist the fence: {err}"));
            }
            Ok(reply) if reply.accepted => {
                info!(target, epoch = fence.epoch, "old primary fenced");
                *repl.fence_status.lock() =
                    Some(format!("fenced {target} at epoch {}", fence.epoch));
                return;
            }
            Ok(reply) if reply.epoch >= fence.epoch => {
                *repl.fence_status.lock() = Some(format!(
                    "{target} is held by epoch {}; stepping down",
                    reply.epoch
                ));
                let step_down = Fence {
                    epoch: reply.epoch,
                    leader_ws: reply.leader_ws,
                    leader_admin: reply.leader_admin,
                    leader_node: None,
                };
                if let Err(e) = repl.apply_fence(step_down, &topics).await {
                    repl.set_error(e);
                }
                return;
            }
            Ok(reply) => {
                *repl.fence_status.lock() =
                    Some(format!("{target} refused fence: epoch {}", reply.epoch));
            }
            Err(e) => *repl.fence_status.lock() = Some(format!("fencing {target}: {e}")),
        }
        tokio::time::sleep(FENCE_RETRY).await;
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FenceReplyMsg {
    accepted: bool,
    epoch: u64,
    #[serde(default)]
    leader_ws: Option<String>,
    #[serde(default)]
    leader_admin: Option<String>,
    #[serde(default)]
    error: Option<String>,
}

async fn fence_once(
    url: &str,
    fence: &Fence,
    token: Option<&crate::auth::AdminToken>,
) -> Result<FenceReplyMsg, String> {
    let socket = tokio::time::timeout(Duration::from_secs(2), connect(url, token))
        .await
        .map_err(|_| format!("connect {url}: timeout"))??;
    let (mut tx, mut rx) = socket.split();
    let mut msg = serde_json::to_value(fence).map_err(|e| e.to_string())?;
    msg["op"] = json!("REPL_FENCE");
    tx.send(ClientMessage::Text(msg.to_string()))
        .await
        .map_err(|e| e.to_string())?;
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        let next = tokio::time::timeout(left, rx.next())
            .await
            .map_err(|_| "no fence reply".to_string())?;
        let Some(Ok(ClientMessage::Text(text))) = next else {
            return Err("stream closed before fence reply".into());
        };
        if text.contains("\"REPL_FENCED\"") {
            let _ = tx.send(ClientMessage::Close(None)).await;
            return serde_json::from_str(&text).map_err(|e| e.to_string());
        }
    }
}

// ---------------------------------------------------------------------------
// Primary side
// ---------------------------------------------------------------------------

pub async fn replication_stream(
    ws: WebSocketUpgrade,
    State(state): State<AppState>,
) -> impl IntoResponse {
    ws.max_message_size(MAX_MESSAGE_BYTES)
        .on_upgrade(move |socket| serve_replica(socket, state))
}

pub async fn replication_status(State(state): State<AppState>) -> Json<Value> {
    Json(state.replication.status())
}

#[derive(Deserialize, Default)]
pub struct PromoteBody {
    /// Operator-verified epoch to open; required while leader ownership is unknown.
    epoch: Option<u64>,
}

/// Promote this broker. `409` when refused, `503` when the new epoch could not be
/// persisted (nothing changed).
pub async fn replication_promote(
    State(state): State<AppState>,
    body: Option<Json<PromoteBody>>,
) -> (StatusCode, Json<Value>) {
    let epoch = body.and_then(|b| b.0.epoch);
    match state.replication.promote(&state.topics, epoch).await {
        Ok(promoted) => (
            StatusCode::OK,
            Json(json!({ "promoted": promoted, "status": state.replication.status() })),
        ),
        Err(e) => {
            let code = match e {
                PromoteError::Refused(_) => StatusCode::CONFLICT,
                PromoteError::Persist(_) => StatusCode::SERVICE_UNAVAILABLE,
            };
            let body = json!({
                "promoted": false,
                "error": e.to_string(),
                "promotionRefused": state.replication.promotion_refusal(),
                "status": state.replication.status(),
            });
            (code, Json(body))
        }
    }
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct FenceBody {
    epoch: Option<u64>,
    leader_ws: Option<String>,
    leader_admin: Option<String>,
}

/// Operator fence: stop taking writes in favor of a leader of `epoch` (default: one past
/// this broker's epoch, i.e. a manual step-down). `200` only once the fence is persisted;
/// `503` when it could not be (writes are rejected in memory, the fence is not confirmed).
pub async fn replication_fence(
    State(state): State<AppState>,
    body: Option<Json<FenceBody>>,
) -> (StatusCode, Json<Value>) {
    let body = body.map(|b| b.0).unwrap_or_default();
    let fence = Fence {
        epoch: body.epoch.unwrap_or_else(|| state.replication.epoch() + 1),
        leader_ws: body.leader_ws,
        leader_admin: body.leader_admin,
        leader_node: None,
    };
    let reply = state.replication.fence(fence, &state.topics).await;
    let code = if reply.error.is_some() {
        StatusCode::SERVICE_UNAVAILABLE
    } else {
        StatusCode::OK
    };
    let body = json!({ "reply": reply, "status": state.replication.status() });
    (code, Json(body))
}

/// A replica that follows at least one topic; unregistered when its connection ends.
struct ReplicaGuard {
    repl: Arc<ReplicationState>,
    id: u64,
}

impl ReplicaGuard {
    fn register(repl: &Arc<ReplicationState>) -> Self {
        let id = repl.register_replica();
        repl.replica_streams
            .lock()
            .insert(id, ReplicaConn::default());
        repl.replicas_connected.fetch_add(1, Ordering::SeqCst);
        Self {
            repl: repl.clone(),
            id,
        }
    }
}

impl Drop for ReplicaGuard {
    fn drop(&mut self) {
        self.repl.replicas_connected.fetch_sub(1, Ordering::SeqCst);
        self.repl.replica_streams.lock().remove(&self.id);
        self.repl.unregister_replica(self.id);
    }
}

#[derive(Deserialize)]
#[serde(tag = "op")]
enum ReplicaRequest {
    #[serde(rename = "REPL_FROM")]
    From {
        topic: String,
        after: u64,
        /// Re-seed from a checkpoint even if the WAL reaches back to `after`.
        #[serde(default)]
        snapshot: bool,
        /// Whether the replica journals this topic. Replicas older than this field do not
        /// say, which counts as no.
        #[serde(default)]
        durable: bool,
        #[serde(default)]
        transactions: bool,
        /// The replica's node id, reported with its lag.
        #[serde(default)]
        node: Option<String>,
    },
    #[serde(rename = "REPL_ACK")]
    Ack {
        topic: String,
        /// Applied offset.
        offset: u64,
        /// The receipt reached at `offset`.
        #[serde(default)]
        level: Option<String>,
        #[serde(default)]
        written: Option<u64>,
        #[serde(default)]
        synced: Option<u64>,
    },
    #[serde(rename = "REPL_BOOKMARKS_ACK")]
    BookmarksAck {
        version: u64,
        /// The replica can take `REPL_BOOKMARK_CHANGES`.
        #[serde(default)]
        changes: bool,
    },
    #[serde(rename = "REPL_QUORUM_FENCE")]
    QuorumFence,
    #[serde(rename = "REPL_FENCE")]
    Fence(Fence),
}

async fn send_json(socket: &mut WebSocket, value: &Value) -> bool {
    socket.send(Message::Text(value.to_string())).await.is_ok()
}

fn fenced_error(repl: &ReplicationState) -> Value {
    let f = repl.fence_record();
    json!({
        "op": "REPL_ERROR",
        "topic": "",
        "code": "FENCED",
        "message": "this broker was fenced by a newer leader",
        "epoch": f.as_ref().map(|f| f.epoch),
        "leaderAdmin": f.and_then(|f| f.leader_admin),
    })
}

/// One topic being sent to one replica.
struct TopicStream {
    topic: String,
    /// Head, tail cursor and acknowledged offset, shared with metrics and status.
    cursor: Arc<StreamCursor>,
    /// Lent to the read in progress.
    tail: Option<WalTailer>,
    /// Told apart from an earlier stream of the same topic whose read is still running.
    id: u64,
}

impl TopicStream {
    fn head(&self) -> u64 {
        self.cursor.lane().map_or(0, |l| l.written_through())
    }

    fn sent(&self) -> u64 {
        self.cursor.sent()
    }

    fn unsent(&self) -> u64 {
        self.head().saturating_sub(self.sent())
    }
}

/// The outcome of reading one stream's next batch.
struct TopicBatch {
    stream: u64,
    tail: WalTailer,
    plan: BatchPlan,
    entries: u64,
    /// The `REPL_ENTRIES` message; `None` when there was nothing to send.
    message: Result<Option<String>, WalGap>,
}

/// Read the next batch of a stream as `plan` says (blocking unless the plan is inline).
fn read_batch(
    stream: u64,
    topic: &str,
    epoch: u64,
    mut tail: WalTailer,
    plan: BatchPlan,
    transactions: bool,
) -> TopicBatch {
    let mut message = String::new();
    let result = if transactions {
        tail.poll_atomic_batch(topic, epoch, plan.max_entries, plan.max_bytes, &mut message)
    } else {
        tail.poll_repl_envelope(topic, epoch, plan.max_entries, plan.max_bytes, &mut message)
    };
    let (entries, message) = match result {
        Ok(0) => (0, Ok(None)),
        Ok(taken) => (taken, Ok(Some(message))),
        Err(gap) => (0, Err(gap)),
    };
    TopicBatch {
        stream,
        tail,
        plan,
        entries,
        message,
    }
}

/// A bookmark update waiting until the entries its bookmarks cover were sent.
struct HeldBookmarks {
    update: BookmarkUpdate,
    /// Offset each topic has to be sent through.
    after: BTreeMap<String, u64>,
}

impl HeldBookmarks {
    fn new(update: BookmarkUpdate, streams: &[TopicStream], generation: &str) -> Self {
        let mut after = BTreeMap::new();
        let streams: BTreeMap<_, _> = streams.iter().map(|s| (&s.topic, s)).collect();
        for (topic, bookmarks) in &update.topics {
            let newest = bookmarks
                .values()
                .filter(|b| b.generation == generation)
                .map(|b| b.offset)
                .max();
            let Some(newest) = newest else {
                continue;
            };
            if let Some(s) = streams.get(topic) {
                after.insert(topic.clone(), newest.min(s.head()));
            }
        }
        Self { update, after }
    }

    fn ready(&self, streams: &[TopicStream]) -> bool {
        streams.iter().all(|s| {
            self.after
                .get(&s.topic)
                .is_none_or(|after| s.sent() >= *after)
        })
    }
}

/// Per-stream scheduling for pipelined replica WAL reads (S3).
///
/// Queue keys are monotonic stream IDs (not vector indices) so compaction cannot enqueue
/// stale slots. At most one outstanding read per stream via explicit states.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StreamScheduleState {
    Idle,
    Queued,
    Reading,
}

struct StreamReadScheduler {
    id_slot: HashMap<u64, usize>,
    state: HashMap<u64, StreamScheduleState>,
    ready: VecDeque<u64>,
}

impl StreamReadScheduler {
    fn new() -> Self {
        Self {
            id_slot: HashMap::new(),
            state: HashMap::new(),
            ready: VecDeque::new(),
        }
    }

    /// Rebuild the stream-id → slot map after `retain`, topic replacement, or bulk changes.
    fn rebuild(&mut self, streams: &[TopicStream]) {
        self.id_slot.clear();
        for (i, s) in streams.iter().enumerate() {
            self.id_slot.insert(s.id, i);
        }
        self.state.retain(|id, _| self.id_slot.contains_key(id));
        for &id in self.id_slot.keys() {
            self.state.entry(id).or_insert(StreamScheduleState::Idle);
        }
        self.ready.retain(|id| {
            self.id_slot.contains_key(id)
                && self.state.get(id) == Some(&StreamScheduleState::Queued)
        });
    }

    /// After `Vec::swap_remove(at)`: update the slot of the element that moved into `at`.
    fn on_swap_remove(&mut self, streams: &[TopicStream], removed_id: u64, at: usize) {
        self.id_slot.remove(&removed_id);
        self.state.remove(&removed_id);
        self.ready.retain(|id| *id != removed_id);
        if at < streams.len() {
            let moved_id = streams[at].id;
            self.id_slot.insert(moved_id, at);
        }
    }

    fn slot(&self, stream_id: u64) -> Option<usize> {
        self.id_slot.get(&stream_id).copied()
    }

    fn is_scheduled(&self, stream_id: u64) -> bool {
        matches!(
            self.state.get(&stream_id),
            Some(StreamScheduleState::Queued | StreamScheduleState::Reading)
        )
    }

    /// O(1) enqueue when the stream is idle and already has a tail to read from.
    fn enqueue_if_idle(&mut self, stream_id: u64) {
        if self.state.get(&stream_id) != Some(&StreamScheduleState::Idle) {
            return;
        }
        self.state.insert(stream_id, StreamScheduleState::Queued);
        self.ready.push_back(stream_id);
    }

    /// Drop every queued stream id and rediscover topics with backlog (matches legacy turn scan).
    fn periodic_rescan(&mut self, streams: &[TopicStream]) {
        self.ready.clear();
        for s in streams {
            if s.tail.is_some() && s.unsent() > 0 {
                let id = s.id;
                match self
                    .state
                    .get(&id)
                    .copied()
                    .unwrap_or(StreamScheduleState::Idle)
                {
                    StreamScheduleState::Idle => {
                        self.state.insert(id, StreamScheduleState::Queued);
                        self.ready.push_back(id);
                    }
                    StreamScheduleState::Queued => self.ready.push_back(id),
                    StreamScheduleState::Reading => {}
                }
            }
        }
    }

    fn sync_append_wake(&mut self, streams: &[TopicStream]) {
        for s in streams {
            if s.tail.is_some() && s.unsent() > 0 && !self.is_scheduled(s.id) {
                self.enqueue_if_idle(s.id);
            }
        }
    }

    fn pop_ready(&mut self, streams: &[TopicStream]) -> Option<(u64, usize)> {
        while let Some(id) = self.ready.pop_front() {
            let Some(slot) = self.slot(id) else {
                self.state.remove(&id);
                continue;
            };
            let Some(s) = streams.get(slot) else {
                self.state.remove(&id);
                continue;
            };
            if s.id != id {
                self.state.remove(&id);
                continue;
            }
            if self.state.get(&id) != Some(&StreamScheduleState::Queued) {
                continue;
            }
            self.state.insert(id, StreamScheduleState::Reading);
            return Some((id, slot));
        }
        None
    }

    fn defer_queued(&mut self, stream_id: u64) {
        if self.state.get(&stream_id) == Some(&StreamScheduleState::Reading) {
            self.state.insert(stream_id, StreamScheduleState::Queued);
        }
        self.ready.push_back(stream_id);
    }

    fn begin_reading(&mut self, stream_id: u64) {
        self.state.insert(stream_id, StreamScheduleState::Reading);
    }

    fn on_read_finished(&mut self, stream_id: u64) {
        if self.id_slot.contains_key(&stream_id) {
            self.state.insert(stream_id, StreamScheduleState::Idle);
        } else {
            self.state.remove(&stream_id);
        }
    }
}

async fn serve_replica(mut socket: WebSocket, state: AppState) {
    let repl = state.replication.clone();
    let hello = {
        let rec = repl.record.lock();
        json!({
            "op": "REPL_HELLO",
            "generation": state.generation,
            "ws": repl.client_ws,
            "epoch": rec.epoch(),
            "history": rec.history,
            "syncAck": repl.sync_timeout.is_some(),
            "transactions": state.transactions,
            "fenced": rec.fenced,
            "ownershipUnknown": repl.ownership_unknown.lock().clone(),
        })
    };
    if !send_json(&mut socket, &hello).await {
        return;
    }
    let mut registered: Option<ReplicaGuard> = None;
    let mut fence_rx = repl.subscribe_fence();
    let mut streams: Vec<TopicStream> = Vec::new();
    let mut next_stream = 0;
    let mut reads: JoinSet<TopicBatch> = JoinSet::new();
    // Where the search for the next stream to read starts, so each gets its turn.
    let mut turn = 0;
    let mut schedule = StreamReadScheduler::new();
    // A stream just sent a batch and has another to read.
    let mut more = false;
    let mut announced: Vec<String> = Vec::new();
    let mut last_heads = Instant::now() - HEADS_EVERY;
    let mut bookmarks_sent: Option<u64> = None;
    let mut takes_bookmark_changes = false;
    let mut held_bookmarks: Option<HeldBookmarks> = None;
    let mut appended_rx = repl.appended.subscribe();
    let mut poll = tokio::time::interval(POLL_EVERY);
    poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let sync = repl.sync_timeout.is_some();
    let transactions = state.transactions;
    loop {
        let mut batch = None;
        tokio::select! {
            msg = socket.recv() => {
                let text = match msg {
                    Some(Ok(Message::Text(t))) => t,
                    Some(Ok(Message::Ping(_) | Message::Pong(_) | Message::Binary(_))) => continue,
                    _ => return,
                };
                let Ok(req) = serde_json::from_str::<ReplicaRequest>(&text) else {
                    continue;
                };
                match req {
                    ReplicaRequest::Fence(fence) => {
                        let reply = repl.fence(fence, &state.topics).await;
                        let mut msg = serde_json::to_value(&reply).unwrap_or_default();
                        msg["op"] = json!("REPL_FENCED");
                        if !send_json(&mut socket, &msg).await {
                            return;
                        }
                    }
                    _ if repl.is_fenced() => {
                        if !send_json(&mut socket, &fenced_error(&repl)).await {
                            return;
                        }
                    }
                    _ if repl.ownership_unknown().is_some() => {
                        let msg = json!({
                            "op": "REPL_ERROR",
                            "topic": "",
                            "code": "OWNERSHIP_UNKNOWN",
                            "message": "this broker's leader ownership is unknown",
                        });
                        if !send_json(&mut socket, &msg).await {
                            return;
                        }
                    }
                    ReplicaRequest::Ack { topic, offset, level, written, synced } => {
                        if let Some(replica) = &registered {
                            let level = level.as_deref().and_then(ReceiptLevel::parse_wire);
                            let at = |need| if level >= Some(need) { offset } else { 0 };
                            let progress = ReplicaProgress {
                                applied: offset,
                                written: written.unwrap_or(at(ReceiptLevel::Written)),
                                synced: synced.unwrap_or(at(ReceiptLevel::Durable)),
                            };
                            repl.replica_reported(replica.id, &topic, progress);
                        }
                    }
                    ReplicaRequest::BookmarksAck { version, changes } => {
                        takes_bookmark_changes = changes;
                        if let Some(replica) = &registered {
                            repl.confirm_bookmarks(replica.id, version, ReceiptLevel::Written);
                        }
                    }
                    ReplicaRequest::QuorumFence => {
                        if let Some(replica) = &registered {
                            repl.fence_replica_from_quorum(replica.id);
                        }
                    }
                    ReplicaRequest::From { topic, after, snapshot, durable, transactions, node } => {
                        if state.transactions && (!transactions || !durable) {
                            let msg = json!({"op":"REPL_ERROR","topic":topic,"code":"REPL_TXN_REQUIRED",
                                "message":"upgrade the durable replica and enable --transactions before following"});
                            let _ = send_json(&mut socket, &msg).await;
                            return;
                        }
                        if sync && !durable {
                            // Its confirmations could not mean what a sync-ack promises.
                            let msg = json!({
                                "op": "REPL_ERROR",
                                "topic": topic,
                                "code": "REPLICA_NOT_DURABLE",
                                "message": "sync-ack needs a replica that journals this topic: \
                                    start it with --data-dir (and upgrade it before the primary)",
                            });
                            if !send_json(&mut socket, &msg).await {
                                return;
                            }
                            continue;
                        }
                        let replica =
                            registered.get_or_insert_with(|| ReplicaGuard::register(&repl));
                        let progress = if snapshot {
                            ReplicaProgress::default()
                        } else {
                            let written = if durable { after } else { 0 };
                            ReplicaProgress { applied: after, written, synced: 0 }
                        };
                        let cursor = repl.open_stream(replica.id, node, &topic, progress);
                        if !snapshot {
                            repl.confirm_progress(replica.id, &topic, progress);
                        }
                        match start_topic(&mut socket, &state, &topic, after, snapshot).await {
                            Ok(Some((lane, tail))) => {
                                cursor.start(lane, tail.last_offset());
                                streams.retain(|s| s.topic != topic);
                                schedule.rebuild(&streams);
                                let idx = streams.len();
                                let stream_id = next_stream;
                                next_stream += 1;
                                streams.push(TopicStream {
                                    topic,
                                    cursor,
                                    tail: Some(tail),
                                    id: stream_id,
                                });
                                schedule.rebuild(&streams);
                                if streams[idx].unsent() > 0 {
                                    schedule.enqueue_if_idle(stream_id);
                                }
                            }
                            Ok(None) => {}
                            Err(()) => return,
                        }
                    }
                }
            }
            changed = fence_rx.changed() => {
                if changed.is_err() || *fence_rx.borrow() {
                    let _ = send_json(&mut socket, &fenced_error(&repl)).await;
                    return;
                }
                continue;
            }
            Some(read) = reads.join_next() => match read {
                Ok(read) => batch = Some(read),
                Err(e) => {
                    repl.set_error(format!("reading a batch for a replica: {e}"));
                    return;
                }
            },
            _ = appended_rx.changed(), if sync && !streams.is_empty() => {}
            _ = poll.tick() => {}
            _ = std::future::ready(()), if more => {}
        }
        if repl.is_fenced() || repl.ownership_unknown().is_some() {
            if batch.is_some() {
                // Its entries would be missing from what follows; the replica asks again.
                return;
            }
            continue;
        }
        let epoch = repl.epoch();
        if last_heads.elapsed() >= HEADS_EVERY {
            last_heads = Instant::now();
            let topics = state.topics.list_topics().await;
            if topics != announced {
                let msg = json!({"op": "REPL_TOPICS", "topics": topics, "epoch": epoch});
                if !send_json(&mut socket, &msg).await {
                    return;
                }
                announced = topics;
            }
            let mut heads = serde_json::Map::new();
            for s in &streams {
                heads.insert(s.topic.clone(), json!(s.head()));
            }
            let msg = json!({"op": "REPL_HEAD", "heads": heads, "epoch": epoch});
            if !send_json(&mut socket, &msg).await {
                return;
            }
        }
        let mut ready: Vec<TopicBatch> = batch.into_iter().collect();
        if turn % 16 == 0 {
            schedule.periodic_rescan(&streams);
        }
        if sync && more {
            schedule.sync_append_wake(&streams);
        }
        while ready.len() < READS_AT_ONCE {
            let Some((stream_id, at)) = schedule.pop_ready(&streams) else {
                break;
            };
            let s = &mut streams[at];
            debug_assert_eq!(s.id, stream_id);
            let Some(backlog) = s.cursor.backlog(repl.stall_after) else {
                schedule.on_read_finished(stream_id);
                continue;
            };
            if backlog.unsent == 0 || s.tail.is_none() {
                schedule.on_read_finished(stream_id);
                continue;
            }
            let plan = backlog.plan();
            if !plan.inline && reads.len() + ready.len() >= READS_AT_ONCE {
                schedule.defer_queued(stream_id);
                continue;
            }
            let Some(tail) = s.tail.take() else {
                schedule.on_read_finished(stream_id);
                continue;
            };
            if plan.inline {
                schedule.on_read_finished(stream_id);
                ready.push(read_batch(
                    stream_id,
                    &s.topic,
                    epoch,
                    tail,
                    plan,
                    transactions,
                ));
            } else {
                let topic = s.topic.clone();
                reads.spawn_blocking(move || {
                    read_batch(stream_id, &topic, epoch, tail, plan, transactions)
                });
                turn = at + 1;
            }
        }
        for i in 0..streams.len() {
            let at = (turn + i) % streams.len();
            let stream_id = streams[at].id;
            if schedule.is_scheduled(stream_id) {
                continue;
            }
            let s = &mut streams[at];
            let Some(backlog) = s.cursor.backlog(repl.stall_after) else {
                continue;
            };
            if backlog.unsent == 0 || s.tail.is_none() || reads.len() + ready.len() >= READS_AT_ONCE
            {
                continue;
            }
            let plan = backlog.plan();
            let Some(tail) = s.tail.take() else { continue };
            if plan.inline {
                ready.push(read_batch(
                    stream_id,
                    &s.topic,
                    epoch,
                    tail,
                    plan,
                    transactions,
                ));
            } else if reads.len() < READS_AT_ONCE {
                let topic = s.topic.clone();
                schedule.begin_reading(stream_id);
                reads.spawn_blocking(move || {
                    read_batch(stream_id, &topic, epoch, tail, plan, transactions)
                });
            } else {
                s.tail = Some(tail);
            }
        }
        let mut progressed = false;
        for batch in ready {
            let Some(at) = streams.iter().position(|s| s.id == batch.stream) else {
                schedule.on_read_finished(batch.stream);
                continue;
            };
            let s = &mut streams[at];
            schedule.on_read_finished(batch.stream);
            match batch.message {
                Ok(message) => {
                    let bytes = message.as_ref().map_or(0, |m| m.len() as u64);
                    s.cursor
                        .sent_batch(batch.tail.last_offset(), batch.entries, bytes, batch.plan);
                    s.tail = Some(batch.tail);
                    if let Some(message) = message {
                        progressed = true;
                        if socket.send(Message::Text(message)).await.is_err() {
                            return;
                        }
                    }
                    if s.unsent() > 0 && s.tail.is_some() {
                        schedule.enqueue_if_idle(batch.stream);
                    }
                }
                Err(gap) => {
                    // Equal positions denote a blocked envelope, never a gap
                    // that fetching the same lease again could repair.
                    if gap.earliest == gap.needed {
                        let msg = json!({"op":"REPL_ERROR","topic":s.topic,
                            "code":"REPL_TXN_BOUNDARY","message":"unable to ship a complete transaction"});
                        let _ = send_json(&mut socket, &msg).await;
                        return;
                    }
                    info!(
                        topic = s.topic,
                        needed = gap.needed,
                        earliest = gap.earliest,
                        "replica behind WAL floor; sending snapshot"
                    );
                    let after = gap.needed.saturating_sub(1);
                    match start_topic(&mut socket, &state, &s.topic, after, false).await {
                        Ok(Some((lane, tail))) => {
                            s.cursor.start(lane, tail.last_offset());
                            s.tail = Some(tail);
                            if s.unsent() > 0 {
                                schedule.enqueue_if_idle(batch.stream);
                            }
                        }
                        Ok(None) => {
                            let removed_id = batch.stream;
                            streams.swap_remove(at);
                            schedule.on_swap_remove(&streams, removed_id, at);
                        }
                        Err(()) => return,
                    }
                }
            }
        }
        more = progressed && streams.iter().any(|s| s.tail.is_some() && s.unsent() > 0);
        if registered.is_none() {
            continue;
        }
        if held_bookmarks.is_none() && bookmarks_sent != Some(state.bookmarks.version()) {
            let since = bookmarks_sent.filter(|_| takes_bookmark_changes);
            let update = state.bookmarks.export(since);
            held_bookmarks = Some(HeldBookmarks::new(update, &streams, &state.generation));
        }
        if let Some(HeldBookmarks { update, .. }) =
            held_bookmarks.take_if(|held| held.ready(&streams))
        {
            let mut msg = json!({
                "op": "REPL_BOOKMARKS",
                "epoch": epoch,
                "version": update.version,
                "topics": update.topics,
            });
            if let Some(since) = update.since {
                msg["op"] = json!("REPL_BOOKMARK_CHANGES");
                msg["since"] = json!(since);
            }
            if !send_json(&mut socket, &msg).await {
                return;
            }
            bookmarks_sent = Some(update.version);
        }
    }
}

/// Begin streaming `topic` after `after`, sending a checkpoint first when the WAL no longer
/// reaches back to `after + 1` or the replica asked to be re-seeded (`force_snapshot`;
/// a checkpoint is taken if none exists). `Ok(None)`: the topic cannot be replicated (the
/// replica is told why); `Err`: the connection is gone.
async fn start_topic(
    socket: &mut WebSocket,
    state: &AppState,
    topic: &str,
    after: u64,
    force_snapshot: bool,
) -> Result<Option<(Arc<DurableLane>, WalTailer)>, ()> {
    let refuse = |message: String| json!({"op": "REPL_ERROR", "topic": topic, "message": message});
    let eng = match state.topics.engine_for(Some(topic)).await {
        Ok(eng) => eng,
        Err(e) => {
            let msg = refuse(e.to_string());
            return send_json(socket, &msg).await.then_some(None).ok_or(());
        }
    };
    let (dir, lane) = {
        let g = eng.read().await;
        (g.wal_dir(), g.durable_lane().cloned())
    };
    let (Some(dir), Some(lane)) = (dir, lane) else {
        let msg = refuse("topic is not durable on the primary".into());
        return send_json(socket, &msg).await.then_some(None).ok_or(());
    };
    let earliest = volts_storage::journal::earliest_offset(&dir).unwrap_or(1);
    if !force_snapshot && earliest <= after + 1 {
        return Ok(Some((lane, WalTailer::new(dir, after))));
    }
    let policy = state.checkpoint_policy.clone();
    let (load_dir, load_lane) = (dir.clone(), lane.clone());
    let snapshot = tokio::task::spawn_blocking(move || {
        if let Ok(Some(body)) = volts_storage::partition::load_newest_snapshot(&load_dir) {
            return Ok(Some(body));
        }
        maybe_checkpoint_lane(&load_lane, &policy, CheckpointWhen::Always)
            .map_err(|e| volts_storage::partition::DurableError::Io(std::io::Error::other(e)))?;
        volts_storage::partition::load_newest_snapshot(&load_dir)
    })
    .await;
    let body = match snapshot {
        Ok(Ok(Some(body))) => body,
        other => {
            let msg = refuse(format!("no checkpoint to bootstrap from: {other:?}"));
            return send_json(socket, &msg).await.then_some(None).ok_or(());
        }
    };
    let cut = body.cut_offset;
    let epoch = state.replication.epoch();
    let extras = body.extras.unwrap_or_default();
    let payload = serde_json::to_string(&json!({
        "cut": cut,
        "store": &body.store,
        "extras": &extras,
    }))
    .map_err(|_| ())?;
    if payload.len() <= SNAPSHOT_CHUNK_BYTES {
        let msg = json!({
            "op": "REPL_SNAPSHOT",
            "topic": topic,
            "epoch": epoch,
            "cut": cut,
            "store": body.store,
            "extras": extras,
        });
        if !send_json(socket, &msg).await {
            return Err(());
        }
    } else {
        let snap_id = format!("{topic}-{cut}");
        let chunks: Vec<&str> = payload
            .as_bytes()
            .chunks(SNAPSHOT_CHUNK_BYTES)
            .map(|c| std::str::from_utf8(c).expect("checkpoint json is utf-8"))
            .collect();
        let begin = json!({
            "op": "REPL_SNAPSHOT_BEGIN",
            "topic": topic,
            "epoch": epoch,
            "snapId": snap_id,
            "cut": cut,
            "chunks": chunks.len(),
        });
        if !send_json(socket, &begin).await {
            return Err(());
        }
        for (index, piece) in chunks.iter().enumerate() {
            let msg = json!({
                "op": "REPL_SNAPSHOT_CHUNK",
                "topic": topic,
                "epoch": epoch,
                "snapId": snap_id,
                "index": index,
                "payload": piece,
            });
            if !send_json(socket, &msg).await {
                return Err(());
            }
        }
        let end = json!({
            "op": "REPL_SNAPSHOT_END",
            "topic": topic,
            "epoch": epoch,
            "snapId": snap_id,
            "cut": cut,
        });
        if !send_json(socket, &end).await {
            return Err(());
        }
    }
    Ok(Some((lane, WalTailer::new(dir, cut))))
}

// ---------------------------------------------------------------------------
// Replica side
// ---------------------------------------------------------------------------

// Each message is decoded straight into its own struct once `op` is known: serde's
// internally tagged enums buffer content and then cannot read the store's numeric map keys.
#[allow(dead_code)]
enum PrimaryMessage {
    Hello {
        generation: String,
        ws: String,
        epoch: u64,
        history: Vec<EpochStart>,
        sync_ack: bool,
        transactions: bool,
        fenced: Option<Fence>,
        ownership_unknown: Option<String>,
    },
    Topics {
        topics: Vec<String>,
    },
    Head {
        heads: BTreeMap<String, u64>,
    },
    Entries {
        topic: String,
        epoch: u64,
        entries: Vec<JournalEntry>,
        atomic: bool,
    },
    Snapshot {
        topic: String,
        epoch: u64,
        store: Box<volts_model::OwnerStore>,
        extras: RowExtras,
    },
    SnapshotBegin {
        topic: String,
        epoch: u64,
        snap_id: String,
        cut: u64,
        chunks: usize,
    },
    SnapshotChunk {
        topic: String,
        epoch: u64,
        snap_id: String,
        index: usize,
        payload: String,
    },
    SnapshotEnd {
        topic: String,
        epoch: u64,
        snap_id: String,
        cut: u64,
    },
    Error {
        topic: String,
        message: String,
        code: Option<String>,
        leader_admin: Option<String>,
    },
    Bookmarks {
        epoch: u64,
        update: BookmarkUpdate,
    },
}

fn parse_primary(text: &str) -> Result<PrimaryMessage, serde_json::Error> {
    #[derive(Deserialize)]
    struct Op<'a> {
        #[serde(borrow)]
        op: &'a str,
    }
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Hello {
        generation: String,
        ws: String,
        #[serde(default)]
        epoch: u64,
        #[serde(default)]
        history: Vec<EpochStart>,
        #[serde(default)]
        sync_ack: bool,
        #[serde(default)]
        transactions: bool,
        #[serde(default)]
        fenced: Option<Fence>,
        #[serde(default)]
        ownership_unknown: Option<String>,
    }
    #[derive(Deserialize)]
    struct Topics {
        topics: Vec<String>,
    }
    #[derive(Deserialize)]
    struct Head {
        heads: BTreeMap<String, u64>,
    }
    #[derive(Deserialize)]
    struct Entries {
        topic: String,
        #[serde(default)]
        epoch: u64,
        entries: Vec<JournalEntry>,
    }
    #[derive(Deserialize)]
    struct Snapshot {
        topic: String,
        #[serde(default)]
        epoch: u64,
        store: volts_model::OwnerStore,
        extras: RowExtras,
    }
    #[derive(Deserialize)]
    struct Bookmarks {
        #[serde(default)]
        epoch: u64,
        version: u64,
        #[serde(default)]
        since: Option<u64>,
        topics: crate::bookmarks::BookmarkTopics,
    }
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Error {
        topic: String,
        message: String,
        #[serde(default)]
        code: Option<String>,
        #[serde(default)]
        leader_admin: Option<String>,
    }
    Ok(match serde_json::from_str::<Op>(text)?.op {
        "REPL_HELLO" => {
            let m: Hello = serde_json::from_str(text)?;
            PrimaryMessage::Hello {
                generation: m.generation,
                ws: m.ws,
                epoch: m.epoch,
                history: m.history,
                sync_ack: m.sync_ack,
                transactions: m.transactions,
                fenced: m.fenced,
                ownership_unknown: m.ownership_unknown,
            }
        }
        "REPL_TOPICS" => PrimaryMessage::Topics {
            topics: serde_json::from_str::<Topics>(text)?.topics,
        },
        "REPL_HEAD" => PrimaryMessage::Head {
            heads: serde_json::from_str::<Head>(text)?.heads,
        },
        op @ ("REPL_ENTRIES" | "REPL_TXN") => {
            let m: Entries = serde_json::from_str(text)?;
            PrimaryMessage::Entries {
                topic: m.topic,
                epoch: m.epoch,
                entries: m.entries,
                atomic: op == "REPL_TXN",
            }
        }
        "REPL_SNAPSHOT" => {
            let m: Snapshot = serde_json::from_str(text)?;
            PrimaryMessage::Snapshot {
                topic: m.topic,
                epoch: m.epoch,
                store: Box::new(m.store),
                extras: m.extras,
            }
        }
        "REPL_SNAPSHOT_BEGIN" => {
            #[derive(Deserialize)]
            #[serde(rename_all = "camelCase")]
            struct Begin {
                topic: String,
                epoch: u64,
                snap_id: String,
                cut: u64,
                chunks: usize,
            }
            let m: Begin = serde_json::from_str(text)?;
            PrimaryMessage::SnapshotBegin {
                topic: m.topic,
                epoch: m.epoch,
                snap_id: m.snap_id,
                cut: m.cut,
                chunks: m.chunks,
            }
        }
        "REPL_SNAPSHOT_CHUNK" => {
            #[derive(Deserialize)]
            #[serde(rename_all = "camelCase")]
            struct Chunk {
                topic: String,
                epoch: u64,
                snap_id: String,
                index: usize,
                payload: String,
            }
            let m: Chunk = serde_json::from_str(text)?;
            PrimaryMessage::SnapshotChunk {
                topic: m.topic,
                epoch: m.epoch,
                snap_id: m.snap_id,
                index: m.index,
                payload: m.payload,
            }
        }
        "REPL_SNAPSHOT_END" => {
            #[derive(Deserialize)]
            #[serde(rename_all = "camelCase")]
            struct End {
                topic: String,
                epoch: u64,
                snap_id: String,
                cut: u64,
            }
            let m: End = serde_json::from_str(text)?;
            PrimaryMessage::SnapshotEnd {
                topic: m.topic,
                epoch: m.epoch,
                snap_id: m.snap_id,
                cut: m.cut,
            }
        }
        "REPL_BOOKMARKS" | "REPL_BOOKMARK_CHANGES" => {
            let m: Bookmarks = serde_json::from_str(text)?;
            PrimaryMessage::Bookmarks {
                epoch: m.epoch,
                update: BookmarkUpdate {
                    version: m.version,
                    since: m.since,
                    topics: m.topics,
                },
            }
        }
        "REPL_ERROR" => {
            let m: Error = serde_json::from_str(text)?;
            PrimaryMessage::Error {
                topic: m.topic,
                message: m.message,
                code: m.code,
                leader_admin: m.leader_admin,
            }
        }
        other => {
            return Err(serde::de::Error::custom(format!("unknown op {other}")));
        }
    })
}

/// Follow the configured primary (or the leader it redirects to) until promoted.
pub fn spawn_follower(state: AppState) {
    let Some(cfg) = state.replication.config.clone() else {
        return;
    };
    tokio::spawn(async move {
        let repl = state.replication.clone();
        let mut promoted = repl.promote_tx.subscribe();
        let started = Instant::now();
        while repl.is_replica() {
            let target = repl
                .follow_target
                .lock()
                .clone()
                .unwrap_or_else(|| cfg.primary.clone());
            let url = stream_url(&target);
            let token = repl.admin_token.lock().clone();
            match connect(&url, token.as_ref()).await {
                Ok(socket) => {
                    repl.connected.store(true, Ordering::SeqCst);
                    repl.touch();
                    tokio::select! {
                        res = follow_session(socket, &state) => {
                            if let Err(e) = res {
                                repl.set_error(e);
                            }
                        }
                        _ = promoted.changed() => {}
                    }
                    repl.connected.store(false, Ordering::SeqCst);
                }
                Err(e) => repl.set_error(e),
            }
            if !repl.is_replica() {
                break;
            }
            if let Some(after) = cfg.promote_after {
                let silent = repl
                    .last_contact
                    .lock()
                    .map_or(started.elapsed(), |t| t.elapsed());
                if silent >= after && !repl.is_fenced() {
                    warn!(
                        silent_ms = silent.as_millis() as u64,
                        "primary unreachable; promoting"
                    );
                    match repl.promote(&state.topics, None).await {
                        Ok(true) => break,
                        Ok(false) => {}
                        Err(e) => repl.set_error(e.to_string()),
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    });
}

struct SnapshotAssembly {
    topic: String,
    chunks: usize,
    parts: Vec<Option<String>>,
}

struct Session {
    /// Epoch of the primary this session follows.
    epoch: u64,
    /// Epoch this replica knew before the session; entries it holds past the start of a
    /// newer epoch diverged.
    known_epoch: u64,
    history: Vec<EpochStart>,
    send_acks: bool,
    adopted: bool,
    following: BTreeSet<String>,
    /// Progress last sent with a head, per topic.
    reported: HashMap<String, ReplicaProgress>,
    /// The leader's bookmark version this session has brought the replica to.
    bookmarks: Option<u64>,
    /// Topics whose follower progress changed since the last report (S27).
    dirty_progress: BTreeSet<String>,
    heads_seen: u32,
    snapshot: Option<SnapshotAssembly>,
}

/// This replica's progress on a topic, once its journal batch has ended.
fn progress_of(
    applied: u64,
    lane: Option<&Arc<crate::durable_lane::DurableLane>>,
) -> ReplicaProgress {
    match lane {
        Some(lane) => ReplicaProgress {
            applied,
            written: applied,
            synced: lane.wal_sync_stats().synced_through,
        },
        None => ReplicaProgress {
            applied,
            ..Default::default()
        },
    }
}

async fn send_progress(
    tx: &mut (impl SinkExt<ClientMessage, Error = impl std::fmt::Display> + Unpin),
    topic: &str,
    p: ReplicaProgress,
) -> Result<(), String> {
    let level = match p.applied {
        n if n <= p.synced => ReceiptLevel::Durable,
        n if n <= p.written => ReceiptLevel::Written,
        _ => ReceiptLevel::Applied,
    };
    let ack = json!({"op": "REPL_ACK", "topic": topic, "offset": p.applied,
        "level": level.wire_name(), "written": p.written, "synced": p.synced});
    tx.send(ClientMessage::Text(ack.to_string()))
        .await
        .map_err(|e| e.to_string())
}

/// Read and parse the primary's messages, one ahead of the one being applied. Ends after the
/// first error.
async fn read_primary(
    mut rx: SplitStream<ClientWs>,
    repl: Arc<ReplicationState>,
    out: mpsc::Sender<Result<PrimaryMessage, String>>,
) {
    loop {
        let msg = match tokio::time::timeout(PRIMARY_SILENCE, rx.next()).await {
            Err(_) => Err("primary silent".into()),
            Ok(None | Some(Ok(ClientMessage::Close(_)))) => Err("primary closed the stream".into()),
            Ok(Some(Err(e))) => Err(format!("stream: {e}")),
            Ok(Some(Ok(ClientMessage::Text(text)))) => {
                repl.touch();
                parse_primary_message(text).await
            }
            Ok(Some(Ok(_))) => continue,
        };
        let failed = msg.is_err();
        if out.send(msg).await.is_err() || failed {
            return;
        }
    }
}

async fn parse_primary_message(text: String) -> Result<PrimaryMessage, String> {
    let parsed = if text.len() > 1 << 20 {
        tokio::task::spawn_blocking(move || parse_primary(&text))
            .await
            .map_err(|e| e.to_string())?
    } else {
        parse_primary(&text)
    };
    parsed.map_err(|e| format!("bad message from primary: {e}"))
}

async fn follow_session(socket: ClientWs, state: &AppState) -> Result<(), String> {
    let repl = &state.replication;
    let (mut tx, rx) = socket.split();
    let mut session: Option<Session> = None;
    let (parsed_tx, mut parsed_rx) = mpsc::channel(1);
    let mut reader = tokio::task::JoinSet::new();
    reader.spawn(read_primary(rx, repl.clone(), parsed_tx));
    loop {
        let Some(msg) = parsed_rx.recv().await else {
            return Err("primary stream reader stopped".into());
        };
        let msg = msg?;
        if !matches!(msg, PrimaryMessage::Hello { .. }) && session.is_none() {
            return Err("primary sent data before REPL_HELLO".into());
        }
        match msg {
            PrimaryMessage::Hello {
                generation,
                ws,
                epoch,
                history,
                sync_ack,
                transactions,
                fenced,
                ownership_unknown,
            } => {
                if transactions && !state.transactions {
                    return Err("primary requires transaction-aware journal replication".into());
                }
                if let Some(why) = ownership_unknown {
                    return Err(format!("primary's leader ownership is unknown: {why}"));
                }
                if generation != state.generation {
                    return Err(format!(
                        "generation mismatch: primary {generation}, replica {}",
                        state.generation
                    ));
                }
                if let Some(f) = fenced {
                    if let Some(leader) = f.leader_admin.clone() {
                        *repl.follow_target.lock() = Some(leader);
                    }
                    return Err(format!(
                        "primary was fenced by epoch {}; following {}",
                        f.epoch,
                        f.leader_admin
                            .as_deref()
                            .unwrap_or("its successor once known")
                    ));
                }
                let known_epoch = repl.epoch();
                if epoch < known_epoch {
                    return Err(format!(
                        "stale primary: its epoch {epoch} is behind this replica's {known_epoch}"
                    ));
                }
                *repl.primary_ws.lock() = Some(ws);
                session = Some(Session {
                    epoch,
                    known_epoch,
                    history,
                    send_acks: sync_ack,
                    adopted: false,
                    following: BTreeSet::new(),
                    reported: HashMap::new(),
                    bookmarks: None,
                    dirty_progress: BTreeSet::new(),
                    heads_seen: 0,
                    snapshot: None,
                });
            }
            PrimaryMessage::Topics { topics } => {
                let s = session.as_mut().expect("hello first");
                let mut diverged = BTreeSet::new();
                let mut new_topics: Vec<String> = topics
                    .into_iter()
                    .filter(|t| !s.following.contains(t))
                    .collect();
                new_topics.sort();
                let history = s.history.clone();
                let known_epoch = s.known_epoch;
                let node = repl.record.lock().node.clone();
                let mut opens = JoinSet::new();
                let mut queue: VecDeque<String> = new_topics.into();
                let mut plans = BTreeMap::new();
                while !queue.is_empty() || !opens.is_empty() {
                    while opens.len() < TOPIC_OPENS_AT_ONCE && !queue.is_empty() {
                        let topic = queue.pop_front().expect("nonempty");
                        let state = state.clone();
                        opens.spawn(async move {
                            let eng = state
                                .topics
                                .engine_for(Some(&topic))
                                .await
                                .map_err(|e| e.to_string())?;
                            let (committed, durable) = {
                                let mut g = eng.write().await;
                                g.set_follower(true);
                                (g.committed_offset(), g.durable_lane().is_some())
                            };
                            Ok::<_, String>((topic, committed, durable))
                        });
                    }
                    let Some(result) = opens.join_next().await else {
                        break;
                    };
                    let (topic, committed, durable) = result.map_err(|e| e.to_string())??;
                    let fork = fork_offset(&history, known_epoch, &topic);
                    let reseed = repl.record.lock().reseed.contains(&topic)
                        || fork.is_some_and(|f| committed >= f);
                    plans.insert(topic.clone(), (committed, durable, reseed));
                }
                for (topic, (committed, durable, reseed)) in plans {
                    if reseed {
                        warn!(
                            topic,
                            committed,
                            "local log diverged from the primary; re-seeding from its checkpoint"
                        );
                        diverged.insert(topic.clone());
                    }
                    repl.topics.lock().entry(topic.clone()).or_default().applied = committed;
                    let req = json!({
                        "op": "REPL_FROM",
                        "transactions":state.transactions,
                        "topic": topic,
                        "after": if reseed { 0 } else { committed },
                        "snapshot": reseed,
                        "durable": durable,
                        "node": node.clone(),
                    });
                    tx.send(ClientMessage::Text(req.to_string()))
                        .await
                        .map_err(|e| e.to_string())?;
                    s.following.insert(topic);
                }
                if !s.adopted {
                    repl.adopt_history(s.history.clone(), &diverged)
                        .map_err(|e| format!("persist adopted epoch history: {e}"))?;
                    s.adopted = true;
                    if !diverged.is_empty() {
                        repl.wait_for_test_reseed_hold_release().await;
                    }
                } else if !diverged.is_empty() {
                    repl.update_record(|rec| rec.enter_reseed(diverged.iter().cloned()))
                        .map_err(|e| format!("persist pending re-seed: {e}"))?;
                }
            }
            PrimaryMessage::Head { heads } => {
                {
                    let mut lag = repl.topics.lock();
                    for (topic, head) in heads {
                        lag.entry(topic).or_default().primary_head = head;
                    }
                }
                let s = session.as_mut().expect("hello first");
                s.heads_seen = s.heads_seen.saturating_add(1);
                let full = s.heads_seen % PROGRESS_RECONCILE_EVERY == 0;
                let report: Vec<String> = if full {
                    s.following.iter().cloned().collect()
                } else if s.dirty_progress.is_empty() {
                    Vec::new()
                } else {
                    s.dirty_progress.iter().cloned().collect()
                };
                for topic in report {
                    let Some(eng) = state.topics.existing(Some(&topic)) else {
                        continue;
                    };
                    let (applied, lane) = {
                        let g = eng.read().await;
                        (g.committed_offset(), g.durable_lane().cloned())
                    };
                    let progress = progress_of(applied, lane.as_ref());
                    if s.reported.get(&topic) == Some(&progress) {
                        s.dirty_progress.remove(&topic);
                        continue;
                    }
                    send_progress(&mut tx, &topic, progress).await?;
                    s.reported.insert(topic.clone(), progress);
                    s.dirty_progress.remove(&topic);
                }
            }
            PrimaryMessage::Entries {
                topic,
                epoch,
                entries,
                atomic,
            } => {
                let s = session.as_ref().expect("hello first");
                if epoch != s.epoch {
                    return Err(format!(
                        "{topic}: entries from epoch {epoch} on a session at epoch {}",
                        s.epoch
                    ));
                }
                let eng = state
                    .topics
                    .engine_for(Some(&topic))
                    .await
                    .map_err(|e| e.to_string())?;
                let mut g = eng.write_owned().await;
                if !repl.may_apply() {
                    return Err("promotion in progress".into());
                }
                if atomic {
                    if !state.transactions {
                        return Err("unexpected transaction on a legacy replica".into());
                    }
                    let owner = tokio::task::spawn_blocking(move || {
                        g.install_replica_transaction(entries)?;
                        Ok::<_, &'static str>(g)
                    })
                    .await
                    .map_err(|e| e.to_string())?;
                    g = owner.map_err(|e| format!("{topic}: transaction install failed: {e}"))?;
                } else {
                    if entries
                        .iter()
                        .any(|entry| entry.request_digest.starts_with("txn1:"))
                    {
                        return Err("transaction member outside an atomic envelope".into());
                    }
                    g.begin_wal_batch();
                    let mut applied_all = Ok(());
                    for entry in entries {
                        if let Err(e) = g.apply_replicated_owned(entry) {
                            applied_all = Err(format!("{topic}: {e}"));
                            break;
                        }
                    }
                    let install = g.end_wal_batch();
                    applied_all?;
                    let written = match install {
                        None => Ok(None),
                        Some(handle) => crate::engine::Engine::finish_wal_install(handle).await,
                    };
                    if written.is_err() {
                        let fence = json!({"op": "REPL_QUORUM_FENCE"});
                        let _ = tx.send(ClientMessage::Text(fence.to_string())).await;
                        written.map_err(|e| format!("{topic}: {e}"))?;
                    }
                }
                let progress = progress_of(g.committed_offset(), g.durable_lane());
                let applied = progress.applied;
                drop(g);
                {
                    let mut lag = repl.topics.lock();
                    let t = lag.entry(topic.clone()).or_default();
                    t.applied = applied;
                    t.primary_head = t.primary_head.max(applied);
                }
                if s.send_acks {
                    send_progress(&mut tx, &topic, progress).await?;
                }
                session
                    .as_mut()
                    .expect("hello first")
                    .dirty_progress
                    .insert(topic.clone());
            }
            PrimaryMessage::Snapshot {
                topic,
                epoch,
                store,
                extras,
            } => {
                let s = session.as_ref().expect("hello first");
                if epoch != s.epoch {
                    return Err(format!(
                        "{topic}: snapshot from epoch {epoch} on a session at epoch {}",
                        s.epoch
                    ));
                }
                let eng = state
                    .topics
                    .engine_for(Some(&topic))
                    .await
                    .map_err(|e| e.to_string())?;
                let mut g = eng.write().await;
                if !repl.may_apply() {
                    return Err("promotion in progress".into());
                }
                g.install_snapshot(*store, extras)
                    .map_err(|e| format!("{topic}: {e}"))?;
                let progress = progress_of(g.committed_offset(), g.durable_lane());
                let applied = progress.applied;
                drop(g);
                info!(topic, cut = applied, "installed primary snapshot");
                if repl.record.lock().reseed.contains(&topic) {
                    // On failure the topic stays marked and is re-seeded again next session.
                    if let Err(e) = repl.update_record(|rec| {
                        rec.finish_reseed_topic(&topic, applied);
                    }) {
                        repl.set_error(format!("{topic}: persist re-seed completion: {e}"));
                    }
                }
                repl.topics.lock().entry(topic.clone()).or_default().applied = applied;
                if s.send_acks {
                    send_progress(&mut tx, &topic, progress).await?;
                }
                session
                    .as_mut()
                    .expect("hello first")
                    .dirty_progress
                    .insert(topic.clone());
            }
            PrimaryMessage::SnapshotBegin {
                topic,
                epoch,
                snap_id,
                cut,
                chunks,
            } => {
                let s = session.as_mut().expect("hello first");
                if epoch != s.epoch {
                    return Err(format!(
                        "{topic}: snapshot begin from epoch {epoch} on a session at epoch {}",
                        s.epoch
                    ));
                }
                s.snapshot = Some(SnapshotAssembly {
                    topic,
                    chunks,
                    parts: vec![None; chunks],
                });
                let _ = (snap_id, epoch, cut);
            }
            PrimaryMessage::SnapshotChunk {
                topic,
                epoch,
                snap_id,
                index,
                payload,
            } => {
                let s = session.as_mut().expect("hello first");
                if epoch != s.epoch {
                    return Err(format!(
                        "{topic}: snapshot chunk from epoch {epoch} on a session at epoch {}",
                        s.epoch
                    ));
                }
                let Some(asm) = s.snapshot.as_mut() else {
                    return Err(format!("{topic}: snapshot chunk without begin"));
                };
                if asm.topic != topic || index >= asm.chunks {
                    return Err(format!("{topic}: out-of-order snapshot chunk"));
                }
                asm.parts[index] = Some(payload);
                let _ = snap_id;
            }
            PrimaryMessage::SnapshotEnd {
                topic,
                epoch,
                snap_id,
                cut,
            } => {
                let s = session.as_mut().expect("hello first");
                if epoch != s.epoch {
                    return Err(format!(
                        "{topic}: snapshot end from epoch {epoch} on a session at epoch {}",
                        s.epoch
                    ));
                }
                let asm = s
                    .snapshot
                    .take()
                    .ok_or_else(|| format!("{topic}: snapshot end without begin"))?;
                if asm.topic != topic {
                    return Err(format!("{topic}: snapshot end mismatch"));
                }
                let _ = snap_id;
                if asm.parts.iter().any(Option::is_none) {
                    return Err(format!("{topic}: incomplete snapshot transfer"));
                }
                let text: String = asm.parts.into_iter().flatten().collect();
                #[derive(Deserialize)]
                struct Packed {
                    cut: u64,
                    store: volts_model::OwnerStore,
                    #[serde(default)]
                    extras: RowExtras,
                }
                let packed: Packed = serde_json::from_str(&text)
                    .map_err(|e| format!("{topic}: snapshot decode: {e}"))?;
                if packed.cut != cut {
                    return Err(format!("{topic}: snapshot cut mismatch"));
                }
                let eng = state
                    .topics
                    .engine_for(Some(&topic))
                    .await
                    .map_err(|e| e.to_string())?;
                let mut g = eng.write().await;
                if !repl.may_apply() {
                    return Err("promotion in progress".into());
                }
                g.install_snapshot(packed.store, packed.extras)
                    .map_err(|e| format!("{topic}: {e}"))?;
                let progress = progress_of(g.committed_offset(), g.durable_lane());
                let applied = progress.applied;
                drop(g);
                info!(topic, cut = applied, "installed chunked primary snapshot");
                if repl.record.lock().reseed.contains(&topic) {
                    if let Err(e) = repl.update_record(|rec| {
                        rec.finish_reseed_topic(&topic, applied);
                    }) {
                        repl.set_error(format!("{topic}: persist re-seed completion: {e}"));
                    }
                }
                repl.topics.lock().entry(topic.clone()).or_default().applied = applied;
                if s.send_acks {
                    send_progress(&mut tx, &topic, progress).await?;
                }
                s.dirty_progress.insert(topic);
            }
            PrimaryMessage::Bookmarks { epoch, update } => {
                let s = session.as_mut().expect("hello first");
                if epoch != s.epoch {
                    return Err(format!(
                        "bookmarks from epoch {epoch} on a session at epoch {}",
                        s.epoch
                    ));
                }
                if !repl.may_apply() {
                    return Err("promotion in progress".into());
                }
                let store = state.bookmarks.clone();
                match update.since {
                    None => {
                        store.replace_all(update.topics);
                    }
                    since if since == s.bookmarks => store.merge(update.topics),
                    since => {
                        return Err(format!(
                            "bookmark changes since version {since:?}, but this replica holds {:?}",
                            s.bookmarks
                        ))
                    }
                }
                let version = update.version;
                s.bookmarks = Some(version);
                match store.persisted(store.version()).await {
                    Ok(()) => {
                        repl.bookmarks_applied.store(version, Ordering::Relaxed);
                        let ack = json!({"op": "REPL_BOOKMARKS_ACK", "version": version,
                            "changes": true});
                        tx.send(ClientMessage::Text(ack.to_string()))
                            .await
                            .map_err(|e| e.to_string())?;
                    }
                    Err(e) => repl.set_error(format!("persist replicated bookmarks: {e}")),
                }
            }
            PrimaryMessage::Error {
                topic,
                message,
                code,
                leader_admin,
            } => {
                if code.as_deref() == Some("OWNERSHIP_UNKNOWN") {
                    return Err(format!("primary refused to stream: {message}"));
                }
                if code.as_deref() == Some("FENCED") {
                    if let Some(leader) = leader_admin {
                        *repl.follow_target.lock() = Some(leader);
                    }
                    return Err(format!("primary fenced: {message}"));
                }
                repl.set_error(format!("{topic}: {message}"));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn starts(epoch: u64, topics: &[(&str, u64)]) -> EpochStart {
        EpochStart {
            epoch,
            leader: None,
            starts: topics.iter().map(|(t, o)| (t.to_string(), *o)).collect(),
        }
    }

    #[test]
    fn fork_offset_is_the_first_newer_epoch_start() {
        let history = vec![
            starts(1, &[]),
            starts(2, &[("orders", 101)]),
            starts(3, &[("orders", 150), ("fx", 7)]),
        ];
        assert_eq!(fork_offset(&history, 1, "orders"), Some(101));
        assert_eq!(fork_offset(&history, 2, "orders"), Some(150));
        assert_eq!(fork_offset(&history, 2, "fx"), Some(7));
        assert_eq!(
            fork_offset(&history, 1, "fx"),
            Some(1),
            "topic born after epoch 1"
        );
        assert_eq!(fork_offset(&history, 3, "orders"), None);
        assert_eq!(fork_offset(&history, 0, "orders"), Some(1));
    }

    #[test]
    fn epoch_record_survives_restart_and_fresh_primaries_start_at_one() {
        let dir = tempfile::TempDir::new().unwrap();
        let st = ReplicationState::new(
            None,
            None,
            "ws://c".into(),
            "ws://a".into(),
            Some(dir.path()),
        );
        assert_eq!(st.epoch(), 1);
        assert_eq!(st.role(), "primary");
        st.update_record(|rec| {
            let mut next = starts(2, &[("orders", 5)]);
            next.leader = Some(rec.node.clone());
            rec.history.push(next);
            rec.fenced = Some(Fence {
                epoch: 3,
                leader_ws: Some("ws://new".into()),
                leader_admin: None,
                leader_node: None,
            });
        })
        .unwrap();
        let again = ReplicationState::new(
            None,
            None,
            "ws://c".into(),
            "ws://a".into(),
            Some(dir.path()),
        );
        assert_eq!(again.epoch(), 2);
        assert!(again.is_fenced());
        assert_eq!(again.role(), "fenced");
        let err = again.write_rejection("r").unwrap();
        assert_eq!(err["code"], "NOT_LEADER");
        assert_eq!(err["leaderWs"], "ws://new");
        assert_eq!(err["epoch"], 3);
        assert!(again.stale_for_client("r", 2).is_none());
        assert!(again.stale_for_client("r", 3).is_some());

        // A replica's data dir restarted as a primary opens a new epoch of its own.
        let replica_dir = tempfile::TempDir::new().unwrap();
        let cfg = ReplicationConfig {
            primary: "ws://p".into(),
            promote_after: None,
        };
        let replica = ReplicationState::new(
            Some(cfg),
            None,
            "ws://r".into(),
            "ws://ra".into(),
            Some(replica_dir.path()),
        );
        replica
            .adopt_history(
                vec![starts(1, &[]), starts(2, &[("orders", 9)])],
                &BTreeSet::new(),
            )
            .unwrap();
        assert_eq!(replica.epoch(), 2);
        drop(replica);
        let standalone = ReplicationState::new(
            None,
            None,
            "ws://r".into(),
            "ws://ra".into(),
            Some(replica_dir.path()),
        );
        assert_eq!(standalone.epoch(), 3);
        let restarted = ReplicationState::new(
            None,
            None,
            "ws://r".into(),
            "ws://ra".into(),
            Some(replica_dir.path()),
        );
        assert_eq!(restarted.epoch(), 3, "a restarted leader keeps its epoch");
    }

    fn primary_at(dir: &std::path::Path) -> ReplicationState {
        ReplicationState::new(None, None, "ws://c".into(), "ws://a".into(), Some(dir))
    }

    fn replica_at(dir: &std::path::Path) -> ReplicationState {
        let cfg = ReplicationConfig {
            primary: "ws://p".into(),
            promote_after: Some(Duration::from_millis(1)),
        };
        ReplicationState::new(
            Some(cfg),
            None,
            "ws://r".into(),
            "ws://ra".into(),
            Some(dir),
        )
    }

    fn registry() -> Arc<TopicRegistry> {
        let counters = Arc::new(crate::metrics::Counters::default());
        let engine = crate::engine::Engine::new(
            "g".into(),
            "orders".into(),
            "t-orders".into(),
            counters.clone(),
            1024,
            64,
            64,
        );
        Arc::new(TopicRegistry::new(
            "orders".into(),
            "t".into(),
            "g".into(),
            counters,
            1024,
            64,
            64,
            0,
            None,
            Arc::new(tokio::sync::RwLock::new(engine)),
        ))
    }

    /// Fault injection: a directory at the temp path makes every epoch-record save fail.
    fn break_saves(dir: &std::path::Path) -> PathBuf {
        let tmp = dir.join(EPOCH_FILE).with_extension("json.tmp");
        std::fs::create_dir(&tmp).unwrap();
        tmp
    }

    fn on_disk(dir: &std::path::Path) -> EpochRecord {
        serde_json::from_slice(&std::fs::read(dir.join(EPOCH_FILE)).unwrap()).unwrap()
    }

    fn fence_at(epoch: u64) -> Fence {
        Fence {
            epoch,
            leader_ws: Some("ws://new".into()),
            leader_admin: Some("ws://new-admin".into()),
            leader_node: Some("new-node".into()),
        }
    }

    #[tokio::test]
    async fn fence_persistence_failure_is_not_confirmed_and_rejects_writes() {
        let dir = tempfile::TempDir::new().unwrap();
        let topics = registry();
        let st = primary_at(dir.path());
        assert_eq!(st.epoch(), 1);
        assert!(st.write_rejection("w").is_none());
        let broken = break_saves(dir.path());

        let reply = st.fence(fence_at(2), &topics).await;
        assert!(!reply.accepted, "an unpersisted fence is never confirmed");
        assert!(reply.error.as_deref().unwrap().contains("persist fence"));
        assert!(on_disk(dir.path()).fenced.is_none(), "nothing reached disk");
        assert!(
            st.record.lock().fenced.is_none(),
            "persisted record unchanged"
        );
        // Writes stop anyway, so the old primary takes no stale writes meanwhile.
        assert!(st.is_fenced());
        let err = st.write_rejection("w").expect("writes rejected");
        assert_eq!(err["code"], "NOT_LEADER");
        assert_eq!(err["epoch"], 2);
        assert_eq!(err["leaderWs"], "ws://new");
        assert!(topics.default_engine().read().await.is_follower());
        assert_eq!(st.status()["fenceUnpersisted"], true);

        // The new leader retries; still not confirmed while the disk fails.
        let again = st.fence(fence_at(2), &topics).await;
        assert!(!again.accepted && again.error.is_some());

        // Once the disk recovers the same fence is persisted, then confirmed.
        std::fs::remove_dir(&broken).unwrap();
        let ok = st.fence(fence_at(2), &topics).await;
        assert!(ok.accepted && ok.error.is_none(), "{ok:?}");
        assert_eq!(on_disk(dir.path()).fenced.map(|f| f.epoch), Some(2));
        assert_eq!(st.status()["fenceUnpersisted"], false);
        assert!(st.fence(fence_at(2), &topics).await.accepted, "idempotent");
        drop(st);
        let restarted = primary_at(dir.path());
        assert_eq!(restarted.role(), "fenced");
        assert!(restarted.write_rejection("w").is_some());
    }

    #[tokio::test]
    async fn promotion_persistence_failure_changes_nothing() {
        let dir = tempfile::TempDir::new().unwrap();
        let topics = registry();
        topics.set_follower(true).await;
        let st = Arc::new(replica_at(dir.path()));
        st.adopt_history(vec![starts(1, &[])], &BTreeSet::new())
            .unwrap();
        let broken = break_saves(dir.path());
        let err = st.promote(&topics, None).await.unwrap_err();
        assert!(matches!(err, PromoteError::Persist(_)), "{err:?}");
        assert!(st.is_replica());
        assert_eq!(st.epoch(), 1);
        assert_eq!(on_disk(dir.path()).epoch(), 1);
        assert!(st.write_rejection("w").is_some());
        assert!(topics.default_engine().read().await.is_follower());

        std::fs::remove_dir(&broken).unwrap();
        assert_eq!(st.promote(&topics, None).await, Ok(true));
        assert_eq!(on_disk(dir.path()).epoch(), 2);
        assert!(st.write_rejection("w").is_none());
        assert!(!topics.default_engine().read().await.is_follower());
    }

    /// Data dirs whose leader ownership cannot be verified, by how they were damaged.
    fn unknown_ownership_dirs() -> Vec<(&'static str, tempfile::TempDir)> {
        let corrupt = tempfile::TempDir::new().unwrap();
        std::fs::write(
            corrupt.path().join(EPOCH_FILE),
            b"{\"node\": \"n\", \"histo",
        )
        .unwrap();
        let missing = tempfile::TempDir::new().unwrap();
        std::fs::create_dir(missing.path().join("partition")).unwrap();
        let inconsistent = tempfile::TempDir::new().unwrap();
        let rec = EpochRecord {
            node: "n".into(),
            history: vec![starts(3, &[]), starts(2, &[])],
            ..EpochRecord::default()
        };
        std::fs::write(
            inconsistent.path().join(EPOCH_FILE),
            serde_json::to_vec(&rec).unwrap(),
        )
        .unwrap();
        let unwritable = tempfile::TempDir::new().unwrap();
        break_saves(unwritable.path());
        vec![
            ("corrupt", corrupt),
            ("missing with journal data", missing),
            ("inconsistent", inconsistent),
            ("startup epoch not persistable", unwritable),
        ]
    }

    #[tokio::test]
    async fn unknown_ownership_starts_read_only_until_a_verified_promotion() {
        for (case, dir) in unknown_ownership_dirs() {
            let topics = registry();
            let st = Arc::new(primary_at(dir.path()));
            assert_eq!(st.role(), "read_only", "{case}");
            assert!(st.writes_blocked(), "{case}");
            assert!(st.ownership_unknown().is_some(), "{case}");
            let err = st.write_rejection("w").expect(case);
            assert_eq!(err["code"], "NOT_LEADER", "{case}");
            assert_eq!(err["leaderWs"], Value::Null, "{case}: no self-redirect");
            assert_eq!(st.status()["ownership"], "unknown", "{case}");

            // Neither an implicit promotion nor a restart makes it writable.
            assert!(
                matches!(
                    st.promote(&topics, None).await,
                    Err(PromoteError::Refused(_))
                ),
                "{case}"
            );
            assert!(st.writes_blocked(), "{case}");
            drop(st);
            let st = Arc::new(primary_at(dir.path()));
            assert_eq!(st.role(), "read_only", "{case}: restart stays read-only");

            let tmp = dir.path().join(EPOCH_FILE).with_extension("json.tmp");
            if tmp.is_dir() {
                assert!(
                    matches!(
                        st.promote(&topics, Some(7)).await,
                        Err(PromoteError::Persist(_))
                    ),
                    "{case}"
                );
                assert!(st.writes_blocked(), "{case}");
                std::fs::remove_dir(&tmp).unwrap();
            }
            assert_eq!(st.promote(&topics, Some(7)).await, Ok(true), "{case}");
            assert_eq!(st.role(), "primary", "{case}");
            assert_eq!(st.epoch(), 7, "{case}");
            assert!(st.write_rejection("w").is_none(), "{case}");
            assert!(
                !topics.default_engine().read().await.is_follower(),
                "{case}"
            );
            drop(st);
            let st = primary_at(dir.path());
            assert_eq!(st.role(), "primary", "{case}: verified after restart");
            assert_eq!(st.epoch(), 7, "{case}");
        }
    }

    #[tokio::test]
    async fn unknown_ownership_is_resolved_by_a_persisted_fence() {
        let dir = tempfile::TempDir::new().unwrap();
        std::fs::write(dir.path().join(EPOCH_FILE), b"not json").unwrap();
        let topics = registry();
        let st = primary_at(dir.path());
        assert_eq!(st.role(), "read_only");
        assert!(dir.path().join("replication_epoch.json.corrupt").exists());
        let reply = st.fence(fence_at(4), &topics).await;
        assert!(reply.accepted, "{reply:?}");
        assert_eq!(st.role(), "fenced");
        assert!(st.ownership_unknown().is_none());
        drop(st);
        let st = primary_at(dir.path());
        assert_eq!(st.role(), "fenced");
        assert_eq!(st.write_rejection("w").unwrap()["leaderWs"], "ws://new");
    }

    #[tokio::test]
    async fn replica_with_unknown_ownership_does_not_auto_promote() {
        let dir = tempfile::TempDir::new().unwrap();
        std::fs::write(dir.path().join(EPOCH_FILE), b"\0\0\0").unwrap();
        let topics = registry();
        let st = Arc::new(replica_at(dir.path()));
        assert!(st.ownership_unknown().is_some());
        assert!(matches!(
            st.promote(&topics, None).await,
            Err(PromoteError::Refused(_))
        ));
        assert!(st.is_replica());
        // History verified from a primary resolves it.
        st.adopt_history(vec![starts(1, &[]), starts(2, &[])], &BTreeSet::new())
            .unwrap();
        assert!(st.ownership_unknown().is_none());
        assert_eq!(st.promote(&topics, None).await, Ok(true));
        assert_eq!(st.epoch(), 3);
    }

    #[test]
    fn fresh_data_dirs_are_verified_primaries() {
        let dir = tempfile::TempDir::new().unwrap();
        let st = primary_at(dir.path());
        assert_eq!(st.role(), "primary");
        assert!(st.ownership_unknown().is_none());
        assert_eq!(on_disk(dir.path()).epoch(), 1);
    }

    #[tokio::test]
    async fn promotion_refused_while_reseed_pending() {
        let dir = tempfile::TempDir::new().unwrap();
        let topics = registry();
        topics.set_follower(true).await;
        let st = Arc::new(replica_at(dir.path()));
        st.adopt_history(vec![starts(1, &[])], &BTreeSet::from(["orders".into()]))
            .unwrap();
        assert!(st.reseed_pending());
        assert!(st.writes_blocked());
        assert!(matches!(
            st.promote(&topics, None).await,
            Err(PromoteError::Refused(_))
        ));
        assert_eq!(
            st.promotion_refusal().map(|r| r.reason),
            Some("reseed_pending")
        );
        st.update_record(|rec| rec.finish_reseed_topic("orders", 42))
            .unwrap();
        assert!(!st.reseed_pending());
        assert_eq!(st.promote(&topics, None).await, Ok(true));
    }

    #[test]
    fn reseed_survives_restart_before_promotion() {
        let dir = tempfile::TempDir::new().unwrap();
        let st = replica_at(dir.path());
        st.adopt_history(vec![starts(1, &[])], &BTreeSet::from(["orders".into()]))
            .unwrap();
        drop(st);
        let again = replica_at(dir.path());
        assert!(again.reseed_pending());
        assert!(matches!(
            again.serving_state(),
            ServingState::ReseedPending { .. }
        ));
    }

    #[tokio::test]
    async fn bookmark_quorum_needs_one_replica_to_hold_data_and_bookmarks() {
        let dir = tempfile::TempDir::new().unwrap();
        let st = Arc::new(ReplicationState::new(
            None,
            Some(Duration::from_millis(50)),
            "ws://l".into(),
            "ws://l".into(),
            Some(dir.path()),
        ));
        let a = st.register_replica();
        let b = st.register_replica();
        st.confirm(a, "orders", 10, ReceiptLevel::Written);
        st.confirm_bookmarks(b, 3, ReceiptLevel::Written);
        assert!(st
            .await_coherent_bookmark("orders", 10, 3, ReceiptLevel::Written)
            .await
            .is_err());
        st.confirm_bookmarks(a, 3, ReceiptLevel::Written);
        st.await_coherent_bookmark("orders", 10, 3, ReceiptLevel::Written)
            .await
            .expect("one replica covers both streams");
    }

    #[test]
    fn stream_frontiers_track_written_and_synced_separately() {
        let mut f = StreamFrontiers::default();
        f.merge_progress(ReplicaProgress {
            applied: 10,
            written: 10,
            synced: 5,
        });
        assert!(f.satisfies(10, ReceiptLevel::Written));
        assert!(!f.satisfies(10, ReceiptLevel::Durable));
        f.merge_progress(ReplicaProgress {
            applied: 10,
            written: 10,
            synced: 10,
        });
        assert!(f.satisfies(10, ReceiptLevel::Durable));
    }

    #[tokio::test]
    async fn coherent_bookmark_wait_wakes_on_matching_topic_only() {
        let dir = tempfile::TempDir::new().unwrap();
        let st = Arc::new(ReplicationState::new(
            None,
            Some(Duration::from_millis(200)),
            "ws://l".into(),
            "ws://l".into(),
            Some(dir.path()),
        ));
        let a = st.register_replica();
        let mut wake_orders =
            st.coherent_waits
                .lock()
                .register("orders".into(), 5, 1, ReceiptLevel::Written);
        let mut wake_other =
            st.coherent_waits
                .lock()
                .register("fx".into(), 99, 9, ReceiptLevel::Written);
        st.confirm(a, "fx", 50, ReceiptLevel::Written);
        st.wake_coherent_for_topic("fx");
        assert!(
            tokio::time::timeout(Duration::from_millis(30), wake_other.changed())
                .await
                .is_err()
        );
        st.confirm(a, "orders", 5, ReceiptLevel::Written);
        st.confirm_bookmarks(a, 1, ReceiptLevel::Written);
        st.wake_coherent_for_topic("orders");
        assert!(
            tokio::time::timeout(Duration::from_millis(30), wake_orders.changed())
                .await
                .is_ok()
        );
    }

    #[cfg(test)]
    impl StreamReadScheduler {
        fn test_state(&self, id: u64) -> Option<StreamScheduleState> {
            self.state.get(&id).copied()
        }

        fn ready_len(&self) -> usize {
            self.ready.len()
        }
    }

    fn probe_streams(ids: &[u64]) -> Vec<TopicStream> {
        ids.iter()
            .map(|&id| TopicStream {
                topic: format!("t{id}"),
                cursor: Arc::new(StreamCursor::new(ReplicaProgress::default())),
                tail: Some(WalTailer::new(std::path::PathBuf::new(), 0)),
                id,
            })
            .collect()
    }

    #[test]
    fn stream_scheduler_enqueues_many_streams_without_duplicate_queue_entries() {
        for &n in &[1usize, 64, 1024, 4096] {
            let streams = probe_streams(&(0..n as u64).collect::<Vec<_>>());
            let mut sch = StreamReadScheduler::new();
            sch.rebuild(&streams);
            for s in &streams {
                sch.enqueue_if_idle(s.id);
            }
            assert_eq!(sch.ready_len(), n, "one queue entry per stream at n={n}");
            let mut seen = BTreeSet::new();
            while let Some((id, slot)) = sch.pop_ready(&streams) {
                assert!(seen.insert(id), "duplicate dequeue at n={n}");
                assert_eq!(streams[slot].id, id);
                sch.on_read_finished(id);
            }
            assert_eq!(seen.len(), n, "n={n}");
        }
    }

    #[test]
    fn swap_remove_updates_moved_stream_slot_while_last_stays_queued() {
        let streams = probe_streams(&[1, 2, 3, 4]);
        let mut sch = StreamReadScheduler::new();
        sch.rebuild(&streams);
        sch.enqueue_if_idle(4);
        assert_eq!(sch.test_state(4), Some(StreamScheduleState::Queued));
        let removed = 2u64;
        let at = 1usize;
        let mut streams = streams;
        streams.swap_remove(at);
        sch.on_swap_remove(&streams, removed, at);
        assert_eq!(sch.slot(1), Some(0));
        assert_eq!(
            sch.slot(4),
            Some(1),
            "last stream swapped into removed middle slot"
        );
        assert_eq!(sch.slot(3), Some(2));
        assert_eq!(sch.test_state(2), None);
        assert_eq!(sch.test_state(4), Some(StreamScheduleState::Queued));
        let (id, slot) = sch.pop_ready(&streams).expect("stream 4 still queued");
        assert_eq!((id, slot), (4, 1));
    }

    #[test]
    fn stale_read_completion_id_does_not_map_to_replacement_stream() {
        let old_id = 7u64;
        let new_id = 8u64;
        let streams = probe_streams(&[new_id]);
        let mut sch = StreamReadScheduler::new();
        sch.rebuild(&streams);
        sch.begin_reading(old_id);
        assert!(!streams.iter().any(|s| s.id == old_id));
        sch.on_read_finished(old_id);
        assert!(sch.test_state(old_id).is_none());
        assert_eq!(sch.test_state(new_id), Some(StreamScheduleState::Idle));
        let sent = 0u64;
        assert!(
            streams
                .iter()
                .find(|s| s.id == old_id)
                .is_none_or(|s| s.sent() >= sent),
            "stale epoch must not advance replacement cursor"
        );
    }

    #[test]
    fn rebuild_drops_stale_ready_ids_after_topic_replacement() {
        let streams_a = probe_streams(&[10, 11]);
        let mut sch = StreamReadScheduler::new();
        sch.rebuild(&streams_a);
        sch.enqueue_if_idle(10);
        sch.enqueue_if_idle(11);
        let streams_b = probe_streams(&[12]);
        sch.rebuild(&streams_b);
        assert_eq!(sch.ready_len(), 0);
        assert!(sch.test_state(10).is_none());
        sch.enqueue_if_idle(12);
        let (id, _) = sch.pop_ready(&streams_b).unwrap();
        assert_eq!(id, 12);
    }

    #[test]
    fn local_commit_at_fork_boundary_requires_reseed_not_incremental_catch_up() {
        let history = vec![starts(1, &[]), starts(2, &[("orders", 101)])];
        let fork = fork_offset(&history, 1, "orders");
        assert_eq!(fork, Some(101));
        let needs_reseed = |committed: u64| fork.is_some_and(|f| committed >= f);
        assert!(!needs_reseed(100));
        assert!(needs_reseed(101));
        assert!(needs_reseed(200));
    }

    #[test]
    fn diverged_replica_quarantines_reads_and_blocks_writes_until_reseed_finishes() {
        let dir = tempfile::TempDir::new().unwrap();
        let st = replica_at(dir.path());
        st.adopt_history(vec![starts(1, &[])], &BTreeSet::from(["orders".into()]))
            .unwrap();
        assert!(st.topic_reads_quarantined("orders"));
        assert!(!st.topic_reads_quarantined("fx"));
        assert!(st.writes_blocked());
        assert!(st.reseed_pending());
        assert!(matches!(
            st.serving_state(),
            ServingState::ReseedPending { .. }
        ));
        st.update_record(|rec| rec.finish_reseed_topic("orders", 42))
            .unwrap();
        assert!(!st.topic_reads_quarantined("orders"));
        assert!(!st.reseed_pending());
        assert!(
            st.writes_blocked(),
            "replica remains read-only after re-seed"
        );
    }

    #[test]
    fn diverged_topics_stay_quarantined_when_only_one_finishes() {
        let dir = tempfile::TempDir::new().unwrap();
        let st = replica_at(dir.path());
        st.adopt_history(
            vec![starts(1, &[])],
            &BTreeSet::from(["orders".into(), "fx".into()]),
        )
        .unwrap();
        assert!(st.topic_reads_quarantined("orders"));
        assert!(st.topic_reads_quarantined("fx"));
        st.update_record(|rec| rec.finish_reseed_topic("orders", 10))
            .unwrap();
        assert!(!st.topic_reads_quarantined("orders"));
        assert!(st.topic_reads_quarantined("fx"));
        assert!(st.writes_blocked());
    }

    #[test]
    fn fencing_a_replica_drops_it_from_stream_best() {
        let dir = tempfile::TempDir::new().unwrap();
        let st = ReplicationState::new(
            None,
            None,
            "ws://l".into(),
            "ws://l".into(),
            Some(dir.path()),
        );
        let id = st.register_replica();
        st.confirm(id, "orders", 5, ReceiptLevel::Written);
        assert_eq!(st.best_receipt(&AckStream::data_topic("orders")).offset, 5);
        st.fence_replica_from_quorum(id);
        assert_eq!(st.best_receipt(&AckStream::data_topic("orders")).offset, 0);
        assert_eq!(st.replica_quorum_fenced.load(Ordering::Relaxed), 1);
    }
}
