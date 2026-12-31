//! Dynamic sorted viewports: shared incremental indexes, overlap deltas, and live updates.

#![allow(dead_code)]

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;

use serde_json::{json, Value};
use volts_model::Filter;

use crate::conflation::Conflator;
use crate::doc::StoredDoc;
use crate::engine::{ConflationOptions, Engine};
use crate::frame::{remove_body, upsert_body, ChangeBody, OutFrame, SubscriptionWireIdentity};
use crate::subscriber_delivery::DeliverySink;
use crate::wire_conflation::{change_is_critical, ConflationScope, DEFAULT_REPLACEABLE_FLUSH_MS};

static NEXT_FEED_ID: AtomicU32 = AtomicU32::new(1);
static NEXT_INDEX_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct OrderBy {
    pub field: String,
    pub desc: bool,
}

impl OrderBy {
    pub fn parse(v: &Value) -> Result<Self, String> {
        let obj = v
            .as_object()
            .ok_or_else(|| String::from("orderBy must be an object"))?;
        let field = obj
            .get("field")
            .or_else(|| obj.get("path"))
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| String::from("orderBy.field must be a JSON pointer like \"/price\""))?;
        if !field.starts_with('/') {
            return Err("orderBy.field must start with '/'".into());
        }
        let desc = obj
            .get("desc")
            .or_else(|| obj.get("direction"))
            .or_else(|| obj.get("dir"))
            .and_then(|d| {
                d.as_bool()
                    .or_else(|| d.as_str().map(|s| s.eq_ignore_ascii_case("desc")))
            })
            .unwrap_or(false);
        Ok(Self {
            field: field.into(),
            desc,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct IndexKey {
    topics_key: String,
    filter: String,
    order: OrderBy,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SortKey {
    primary: String,
    tie: String,
}

impl Ord for SortKey {
    fn cmp(&self, other: &Self) -> Ordering {
        self.primary
            .cmp(&other.primary)
            .then(self.tie.cmp(&other.tie))
    }
}

impl PartialOrd for SortKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RowRef {
    pub topic: Arc<str>,
    pub key: Arc<str>,
}

fn row_sort_key(doc: &Value, field: &str, desc: bool, tie: &str) -> SortKey {
    let mut primary = match doc.pointer(field) {
        None => String::new(),
        Some(Value::Null) => String::from("\u{0}"),
        Some(Value::String(s)) => format!("\u{1}{s}"),
        Some(Value::Number(n)) => format!(
            "\u{2}{:020}",
            n.as_f64().unwrap_or_else(|| n.as_i64().unwrap_or(0) as f64)
        ),
        Some(Value::Bool(b)) => format!("\u{3}{b}"),
        Some(other) => format!("\u{4}{other}"),
    };
    if desc {
        primary = invert_sort_blob(&primary);
    }
    SortKey {
        primary,
        tie: tie.to_string(),
    }
}

fn invert_sort_blob(s: &str) -> String {
    s.bytes().map(|b| (!b).to_string()).collect::<String>()
}

#[derive(Debug)]
pub struct SharedViewportIndex {
    filter: Filter,
    order: OrderBy,
    ordered: BTreeMap<SortKey, RowRef>,
    by_row: HashMap<RowRef, SortKey>,
    pub rows_materialized: u64,
}

impl SharedViewportIndex {
    fn new(filter: Filter, order: OrderBy) -> Self {
        Self {
            filter,
            order,
            ordered: BTreeMap::new(),
            by_row: HashMap::new(),
            rows_materialized: 0,
        }
    }

    pub fn len(&self) -> usize {
        self.ordered.len()
    }

    pub fn clear(&mut self) {
        self.ordered.clear();
        self.by_row.clear();
    }

    pub fn rebuild_from_engine(&mut self, topic: &str, eng: &Engine, clear: bool) {
        eng.viewport_populate_index(topic, self, clear);
    }

    pub fn upsert_row(&mut self, topic: &str, key: &str, doc: &Value) {
        let row = RowRef {
            topic: Arc::from(topic),
            key: Arc::from(key),
        };
        if let Some(old) = self.by_row.remove(&row) {
            self.ordered.remove(&old);
        }
        if !self.filter.matches_value(doc) {
            return;
        }
        let sk = row_sort_key(doc, &self.order.field, self.order.desc, key);
        self.by_row.insert(row.clone(), sk.clone());
        self.ordered.insert(sk, row);
        self.rows_materialized += 1;
    }

    pub fn remove_row(&mut self, topic: &str, key: &str) {
        let row = RowRef {
            topic: Arc::from(topic),
            key: Arc::from(key),
        };
        if let Some(sk) = self.by_row.remove(&row) {
            self.ordered.remove(&sk);
        }
    }

    pub fn window(&self, offset: usize, limit: usize) -> Vec<RowRef> {
        self.ordered
            .values()
            .skip(offset)
            .take(limit)
            .cloned()
            .collect()
    }

    pub fn window_docs(
        &self,
        offset: usize,
        limit: usize,
        lookup: impl Fn(&RowRef) -> Option<Value>,
    ) -> Vec<Value> {
        self.window(offset, limit)
            .into_iter()
            .filter_map(|r| {
                lookup(&r).map(|doc| {
                    json!({
                        "topic": &*r.topic,
                        "key": &*r.key,
                        "data": doc,
                    })
                })
            })
            .collect()
    }

    pub fn move_delta(
        &self,
        old_offset: usize,
        old_limit: usize,
        new_offset: usize,
        new_limit: usize,
        lookup: impl Fn(&RowRef) -> Option<Value>,
    ) -> ViewportDelta {
        let old = self.window(old_offset, old_limit);
        let new = self.window(new_offset, new_limit);
        let old_keys: Vec<_> = old.iter().map(|r| r.key.clone()).collect();
        let new_keys: Vec<_> = new.iter().map(|r| r.key.clone()).collect();
        let old_set: std::collections::HashSet<_> = old_keys.iter().cloned().collect();
        let new_set: std::collections::HashSet<_> = new_keys.iter().cloned().collect();
        let leave: Vec<_> = old
            .into_iter()
            .filter(|r| !new_set.contains(&r.key))
            .map(|r| json!({"topic": &*r.topic, "key": &*r.key}))
            .collect();
        let enter: Vec<_> = new
            .iter()
            .filter(|r| !old_set.contains(&r.key))
            .filter_map(|r| {
                lookup(r).map(|doc| {
                    json!({
                        "topic": &*r.topic,
                        "key": &*r.key,
                        "data": doc,
                    })
                })
            })
            .collect();
        let overlap_old: Vec<_> = old_keys
            .into_iter()
            .filter(|k| new_set.contains(k))
            .collect();
        let overlap_new: Vec<_> = new_keys
            .into_iter()
            .filter(|k| old_set.contains(k))
            .collect();
        let mut reposition = Vec::new();
        for (i, key) in overlap_old.iter().enumerate() {
            if overlap_new.get(i) != Some(key) {
                if let Some(r) = new.iter().find(|r| &r.key == key) {
                    if let Some(doc) = lookup(r) {
                        reposition.push(json!({
                            "topic": &*r.topic,
                            "key": &*r.key,
                            "index": i,
                            "data": doc,
                        }));
                    }
                }
            }
        }
        ViewportDelta {
            leave,
            enter,
            reposition,
        }
    }
}

#[derive(Debug, Default)]
pub struct ViewportDelta {
    pub leave: Vec<Value>,
    pub enter: Vec<Value>,
    pub reposition: Vec<Value>,
}

struct SharedIndexEntry {
    id: u64,
    index: Mutex<SharedViewportIndex>,
    ref_count: usize,
}

#[derive(Debug)]
struct LiveSubscription {
    sub_id: String,
    wire: Arc<SubscriptionWireIdentity>,
    sid_json: Arc<str>,
    delivery_sid: Arc<str>,
    epoch: u32,
    offset: usize,
    limit: usize,
    dseq: u64,
    sink: DeliverySink,
    conflate: Option<Conflator>,
    conflation_scope: ConflationScope,
    critical_predicate: Option<Value>,
    index_id: u64,
    rows_sent: u64,
}

struct DeferredNotify {
    index_id: u64,
    topic: Arc<str>,
    key: Arc<str>,
    body: Option<Arc<Value>>,
    removed: bool,
    offset: u64,
    critical: bool,
}

const VIEWPORT_NOTIFY_QUEUE: usize = 65_536;

pub struct ViewportRegistry {
    indexes: Mutex<HashMap<u64, Arc<SharedIndexEntry>>>,
    index_key_to_id: Mutex<HashMap<IndexKey, u64>>,
    feeds: Mutex<HashMap<u32, ViewportFeed>>,
    topic_feeds: Mutex<HashMap<String, Vec<u32>>>,
    subs: Mutex<HashMap<String, LiveSubscription>>,
    /// Non-zero when any topic has a viewport feed (skips `on_commit` mutex work when zero).
    topic_feed_bindings: AtomicUsize,
    notify_tx: OnceLock<mpsc::Sender<DeferredNotify>>,
    critical_notify_tx: OnceLock<mpsc::Sender<DeferredNotify>>,
}

#[derive(Debug)]
struct ViewportFeed {
    index_id: u64,
    topics: Vec<String>,
}

impl ViewportRegistry {
    pub fn new() -> Self {
        Self {
            indexes: Mutex::new(HashMap::new()),
            index_key_to_id: Mutex::new(HashMap::new()),
            feeds: Mutex::new(HashMap::new()),
            topic_feeds: Mutex::new(HashMap::new()),
            subs: Mutex::new(HashMap::new()),
            topic_feed_bindings: AtomicUsize::new(0),
            notify_tx: OnceLock::new(),
            critical_notify_tx: OnceLock::new(),
        }
    }

    /// True when live viewport subscriptions may need post-commit wire updates on this topic.
    pub fn topic_has_feeds(&self, topic: &str) -> bool {
        if self.topic_feed_bindings.load(AtomicOrdering::Relaxed) == 0 {
            return false;
        }
        self.topic_feeds
            .lock()
            .expect("topic_feeds")
            .get(topic)
            .is_some_and(|ids| !ids.is_empty())
    }

    fn ensure_notify_worker(&self) {
        if self.notify_tx.get().is_some() {
            return;
        }
        let (ordinary_tx, mut ordinary_rx) = mpsc::channel(VIEWPORT_NOTIFY_QUEUE);
        let (critical_tx, mut critical_rx) = mpsc::channel(VIEWPORT_NOTIFY_QUEUE);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    job = critical_rx.recv() => {
                        match job {
                            Some(job) => {
                                global_registry().deliver_deferred_notify(job);
                                while let Ok(next) = critical_rx.try_recv() {
                                    global_registry().deliver_deferred_notify(next);
                                }
                            }
                            None if ordinary_rx.is_closed() => break,
                            None => {}
                        }
                    }
                    job = ordinary_rx.recv() => {
                        match job {
                            Some(job) => global_registry().deliver_deferred_notify(job),
                            None if critical_rx.is_closed() => break,
                            None => {}
                        }
                    }
                }
            }
        });
        let _ = self.notify_tx.set(ordinary_tx);
        let _ = self.critical_notify_tx.set(critical_tx);
    }

    pub fn prepare_shared_index(&self, topics: &[String], filter: &Filter, order: &OrderBy) -> u64 {
        self.intern_index(topics, filter, order).id
    }

    fn intern_index(
        &self,
        topics: &[String],
        filter: &Filter,
        order: &OrderBy,
    ) -> Arc<SharedIndexEntry> {
        let mut sorted = topics.to_vec();
        sorted.sort();
        let topics_key = sorted.join("\x1f");
        let key = IndexKey {
            topics_key,
            filter: filter.source().to_string(),
            order: order.clone(),
        };
        let mut map = self.index_key_to_id.lock().expect("index_key_to_id");
        if let Some(&id) = map.get(&key) {
            let indexes = self.indexes.lock().expect("indexes");
            return Arc::clone(indexes.get(&id).expect("index id"));
        }
        let id = NEXT_INDEX_ID.fetch_add(1, AtomicOrdering::Relaxed);
        let entry = Arc::new(SharedIndexEntry {
            id,
            index: Mutex::new(SharedViewportIndex::new(filter.clone(), order.clone())),
            ref_count: 0,
        });
        map.insert(key, id);
        self.indexes
            .lock()
            .expect("indexes")
            .insert(id, Arc::clone(&entry));
        entry
    }

    pub fn register_topic_feed(&self, topics: Vec<String>, index_id: u64) -> u32 {
        let id = NEXT_FEED_ID.fetch_add(1, AtomicOrdering::Relaxed);
        {
            let mut feeds = self.feeds.lock().expect("feeds");
            feeds.insert(
                id,
                ViewportFeed {
                    index_id,
                    topics: topics.clone(),
                },
            );
        }
        let mut tf = self.topic_feeds.lock().expect("topic_feeds");
        for t in &topics {
            tf.entry(t.clone()).or_default().push(id);
        }
        self.topic_feed_bindings
            .fetch_add(topics.len(), AtomicOrdering::Relaxed);
        id
    }

    #[allow(clippy::too_many_arguments)]
    pub fn subscribe(
        &self,
        sub_id: String,
        spec: ViewportSubscribeSpec,
        wire: Arc<SubscriptionWireIdentity>,
        sid_json: Arc<str>,
        delivery_sid: Arc<str>,
        epoch: u32,
        sink: DeliverySink,
    ) -> Result<(), String> {
        self.ensure_notify_worker();
        let shared = self.intern_index(&spec.topics, &spec.filter, &spec.order_by);
        let index_id = shared.id;
        let conflate = spec
            .flush_ms
            .map(|ms| Conflator::new(Duration::from_millis(ms.max(1)), spec.conflation.prepare()));
        let sub = LiveSubscription {
            sub_id: sub_id.clone(),
            wire,
            sid_json,
            delivery_sid,
            epoch,
            offset: spec.offset,
            limit: spec.limit,
            dseq: 1,
            sink,
            conflate,
            conflation_scope: spec.conflation_scope,
            critical_predicate: spec.critical_predicate.clone(),
            index_id,
            rows_sent: 0,
        };
        self.subs.lock().expect("subs").insert(sub_id, sub);
        Ok(())
    }

    pub fn unsubscribe(&self, sub_id: &str) {
        self.subs.lock().expect("subs").remove(sub_id);
    }

    pub fn window_refs(&self, index_id: u64, offset: usize, limit: usize) -> Vec<RowRef> {
        let indexes = self.indexes.lock().expect("indexes");
        let Some(entry) = indexes.get(&index_id) else {
            return Vec::new();
        };
        let guard = entry.index.lock().expect("shared index");
        guard.window(offset, limit)
    }

    pub fn snapshot_rows(
        &self,
        index_id: u64,
        offset: usize,
        limit: usize,
        lookup: impl Fn(&RowRef) -> Option<Value>,
    ) -> Vec<Value> {
        let indexes = self.indexes.lock().expect("indexes");
        let Some(entry) = indexes.get(&index_id) else {
            return Vec::new();
        };
        let guard = entry.index.lock().expect("shared index");
        guard.window_docs(offset, limit, lookup)
    }

    pub fn shared_index_len(&self, index_id: u64) -> usize {
        let indexes = self.indexes.lock().expect("indexes");
        indexes
            .get(&index_id)
            .map(|e| e.index.lock().expect("index").len())
            .unwrap_or(0)
    }

    pub fn rebuild_index(&self, index_id: u64, topic: &str, eng: &Engine, clear: bool) {
        let indexes = self.indexes.lock().expect("indexes");
        let Some(entry) = indexes.get(&index_id) else {
            return;
        };
        let mut guard = entry.index.lock().expect("shared index");
        guard.rebuild_from_engine(topic, eng, clear);
    }

    pub fn move_viewport(
        &self,
        sub_id: &str,
        new_offset: usize,
        new_limit: usize,
        lookup: impl Fn(&RowRef) -> Option<Value>,
    ) -> Option<ViewportDelta> {
        let mut subs = self.subs.lock().expect("subs");
        let sub = subs.get_mut(sub_id)?;
        let indexes = self.indexes.lock().expect("indexes");
        let entry = indexes.get(&sub.index_id)?;
        let guard = entry.index.lock().expect("shared index");
        let delta = guard.move_delta(sub.offset, sub.limit, new_offset, new_limit, &lookup);
        sub.offset = new_offset;
        sub.limit = new_limit;
        Some(delta)
    }

    pub fn on_commit(
        &self,
        topic: &str,
        key: &str,
        doc: Option<&StoredDoc>,
        removed: bool,
        offset: u64,
    ) {
        if self.topic_feed_bindings.load(AtomicOrdering::Relaxed) == 0 {
            return;
        }
        let feed_ids: Vec<u32> = {
            let tf = self.topic_feeds.lock().expect("topic_feeds");
            tf.get(topic).cloned().unwrap_or_default()
        };
        if feed_ids.is_empty() {
            return;
        }
        let mut touched_indexes = Vec::new();
        {
            let feeds = self.feeds.lock().expect("feeds");
            for fid in feed_ids {
                if let Some(feed) = feeds.get(&fid) {
                    touched_indexes.push(feed.index_id);
                }
            }
        }
        self.ensure_notify_worker();
        let body = doc.map(|d| Arc::clone(&d.value));
        let topic_arc: Arc<str> = Arc::from(topic);
        let key_arc: Arc<str> = Arc::from(key);
        let ordinary_tx = self.notify_tx.get().expect("notify worker");
        for index_id in touched_indexes {
            self.apply_index_update(index_id, topic, key, doc, removed);
            let critical = Self::deferred_notify_is_critical(removed, doc);
            let job = DeferredNotify {
                index_id,
                topic: Arc::clone(&topic_arc),
                key: Arc::clone(&key_arc),
                body: body.clone(),
                removed,
                offset,
                critical,
            };
            let tx = if critical {
                self.critical_notify_tx.get().expect("notify worker")
            } else {
                ordinary_tx
            };
            if tx.try_send(job).is_err() {
                self.notify_subscribers(
                    index_id,
                    topic,
                    key,
                    doc.map(|d| d.value.as_ref()),
                    removed,
                    offset,
                );
            }
        }
    }

    fn deferred_notify_is_critical(removed: bool, doc: Option<&StoredDoc>) -> bool {
        if removed {
            return true;
        }
        doc.and_then(|d| serde_json::to_string(d.value.as_ref()).ok())
            .is_some_and(|s| crate::wire_conflation::body_indicates_critical(&s))
    }

    fn deliver_deferred_notify(&self, job: DeferredNotify) {
        self.notify_subscribers(
            job.index_id,
            &job.topic,
            &job.key,
            job.body.as_deref(),
            job.removed,
            job.offset,
        );
    }

    fn apply_index_update(
        &self,
        index_id: u64,
        topic: &str,
        key: &str,
        doc: Option<&StoredDoc>,
        removed: bool,
    ) {
        let indexes = self.indexes.lock().expect("indexes");
        let Some(entry) = indexes.get(&index_id) else {
            return;
        };
        let mut guard = entry.index.lock().expect("shared index");
        if removed {
            guard.remove_row(topic, key);
        } else if let Some(d) = doc {
            guard.upsert_row(topic, key, d.value.as_ref());
        }
    }

    fn notify_subscribers(
        &self,
        index_id: u64,
        topic: &str,
        key: &str,
        doc: Option<&Value>,
        removed: bool,
        offset: u64,
    ) {
        let pending = {
            let mut subs = self.subs.lock().expect("subs");
            let indexes = self.indexes.lock().expect("indexes");
            let entry = match indexes.get(&index_id) {
                Some(e) => e.clone(),
                None => return,
            };
            let guard = entry.index.lock().expect("shared index");
            let now = Instant::now();
            let key_json = serde_json::to_string(key).unwrap_or_else(|_| "\"\"".into());
            let row_key = Arc::<str>::from(key);
            let confl_key = Arc::<str>::from(format!("{topic}\x1f{key}"));
            let mut pending = Vec::new();
            for sub in subs.values_mut() {
                if sub.index_id != index_id {
                    continue;
                }
                let in_window = guard
                    .window(sub.offset, sub.limit)
                    .into_iter()
                    .any(|r| r.topic.as_ref() == topic && r.key.as_ref() == key);
                if !in_window {
                    continue;
                }
                let change = if removed {
                    ChangeBody {
                        offset,
                        upsert: false,
                        delta: false,
                        body: remove_body(offset, &key_json, "DELETE"),
                    }
                } else if let Some(d) = doc {
                    ChangeBody {
                        offset,
                        upsert: true,
                        delta: false,
                        body: upsert_body(offset, &key_json, d, false),
                    }
                } else {
                    continue;
                };
                pending.extend(Self::plan_viewport_change(
                    sub,
                    &confl_key,
                    row_key.clone(),
                    change,
                    now,
                ));
                sub.rows_sent = sub.rows_sent.saturating_add(1);
            }
            pending
        };
        Self::send_viewport_frames(pending);
    }

    fn send_viewport_frames(frames: Vec<(DeliverySink, OutFrame)>) {
        for (sink, frame) in frames {
            let _ = sink.try_send(frame);
        }
    }

    fn drain_viewport_conflated(sub: &mut LiveSubscription, now: Instant) -> Vec<OutFrame> {
        let Some(conf) = sub.conflate.as_mut() else {
            return Vec::new();
        };
        if !conf.poll(now) {
            return Vec::new();
        }
        let mut out = Vec::new();
        while let Some((key, change)) = conf.next() {
            sub.dseq += 1;
            out.push(change.into_frame_wire(&sub.wire, sub.dseq, key));
        }
        out
    }

    fn plan_viewport_change(
        sub: &mut LiveSubscription,
        confl_key: &Arc<str>,
        row_key: Arc<str>,
        change: ChangeBody,
        now: Instant,
    ) -> Vec<(DeliverySink, OutFrame)> {
        let mut out = Vec::new();
        let sink = sub.sink.clone();
        let critical = change_is_critical(
            &change,
            sub.conflation_scope,
            sub.critical_predicate.as_ref(),
        );
        if let Some(conf) = sub.conflate.as_mut() {
            if critical {
                sub.dseq += 1;
                out.push((
                    sink.clone(),
                    change
                        .into_frame_wire(&sub.wire, sub.dseq, row_key)
                        .with_priority(true),
                ));
                return out;
            }
            conf.hold(confl_key, &row_key, change, now);
            for frame in Self::drain_viewport_conflated(sub, now) {
                out.push((sink.clone(), frame));
            }
            return out;
        }
        sub.dseq += 1;
        let mut frame = change.into_frame_wire(&sub.wire, sub.dseq, row_key);
        if critical {
            frame = frame.with_priority(true);
        }
        out.push((sink, frame));
        out
    }

    /// Close any due conflation windows on viewport subscriptions (idle tick).
    pub fn tick_conflation(&self, now: Instant) {
        let pending = {
            let mut subs = self.subs.lock().expect("subs");
            let mut pending = Vec::new();
            for sub in subs.values_mut() {
                let sink = sub.sink.clone();
                for frame in Self::drain_viewport_conflated(sub, now) {
                    pending.push((sink.clone(), frame));
                }
            }
            pending
        };
        Self::send_viewport_frames(pending);
    }
}

impl Default for ViewportRegistry {
    fn default() -> Self {
        Self::new()
    }
}

pub(crate) fn global_registry() -> &'static ViewportRegistry {
    static REG: OnceLock<ViewportRegistry> = OnceLock::new();
    REG.get_or_init(ViewportRegistry::new)
}

#[derive(Debug, Clone)]
pub struct ViewportSubscribeSpec {
    pub topics: Vec<String>,
    pub filter: Filter,
    pub order_by: OrderBy,
    pub offset: usize,
    pub limit: usize,
    pub flush_ms: Option<u64>,
    pub conflation_scope: ConflationScope,
    pub conflation: ConflationOptions,
    pub critical_predicate: Option<Value>,
}

pub fn parse_viewport_limit(
    v: Option<&Value>,
    name: &str,
    default: usize,
    max: usize,
) -> Result<usize, String> {
    match v {
        None => Ok(default),
        Some(n) => {
            let n = n
                .as_u64()
                .ok_or_else(|| format!("{name} must be a non-negative integer"))?;
            Ok((n as usize).min(max))
        }
    }
}

const SUBSCRIBE_VIEWPORT_KEYS: &[&str] = &[
    "op",
    "rid",
    "subId",
    "sub_id",
    "sid",
    "topic",
    "topics",
    "where",
    "filter",
    "orderBy",
    "order_by",
    "sort",
    "offset",
    "limit",
    "conflationScope",
    "conflation_scope",
    "conflationMs",
    "conflation_ms",
    "criticalEvent",
    "criticalPredicate",
];

const MOVE_VIEWPORT_KEYS: &[&str] = &["op", "rid", "subId", "sub_id", "sid", "offset", "limit"];

fn reject_unknown_keys(value: &Value, allowed: &[&str], op: &str) -> Result<(), String> {
    let Some(obj) = value.as_object() else {
        return Err(format!("{op} must be a JSON object"));
    };
    if let Some(key) = obj.keys().find(|key| !allowed.contains(&key.as_str())) {
        return Err(format!("{op} does not support field {key}"));
    }
    Ok(())
}

fn parse_sort_alias(value: &Value) -> Result<OrderBy, String> {
    match value {
        Value::Array(items) => {
            if items.is_empty() {
                return Err("sort must contain one ordering key".into());
            }
            if items.len() > 1 {
                return Err(
                    "SUBSCRIBE_VIEWPORT sort supports one key; raw viewports order by a single field"
                        .into(),
                );
            }
            OrderBy::parse(&items[0]).map_err(|e| e.replace("orderBy", "sort"))
        }
        Value::Object(_) => OrderBy::parse(value).map_err(|e| e.replace("orderBy", "sort")),
        _ => Err("sort must be an object or a one-element array of {field, dir}".into()),
    }
}

fn parse_viewport_order(value: &Value) -> Result<OrderBy, String> {
    let order_by = value.get("orderBy").or_else(|| value.get("order_by"));
    let sort = value.get("sort");
    match (order_by, sort) {
        (Some(order), Some(sort)) => {
            let from_order = OrderBy::parse(order)?;
            let from_sort = parse_sort_alias(sort)?;
            if from_order != from_sort {
                return Err("sort and orderBy disagree".into());
            }
            Ok(from_order)
        }
        (Some(order), None) => OrderBy::parse(order),
        (None, Some(sort)) => parse_sort_alias(sort),
        (None, None) => Ok(OrderBy {
            field: "/key".into(),
            desc: true,
        }),
    }
}

pub fn parse_move_viewport_keys(value: &Value) -> Result<(), String> {
    reject_unknown_keys(value, MOVE_VIEWPORT_KEYS, "MOVE_VIEWPORT")
}

pub fn parse_subscribe_viewport(value: &Value) -> Result<(String, ViewportSubscribeSpec), String> {
    reject_unknown_keys(value, SUBSCRIBE_VIEWPORT_KEYS, "SUBSCRIBE_VIEWPORT")?;
    let sub_id = value
        .get("subId")
        .or_else(|| value.get("sub_id"))
        .or_else(|| value.get("sid"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| String::from("subId (or sid) is required"))?
        .to_string();
    let filter = match value
        .get("where")
        .or_else(|| value.get("filter"))
        .and_then(Value::as_str)
    {
        Some(expr) if !expr.is_empty() => Filter::parse(expr).map_err(|e| e.to_string())?,
        _ => Filter::match_all(),
    };
    let order_by = parse_viewport_order(value)?;
    let offset = parse_viewport_limit(value.get("offset"), "offset", 0, 1_000_000)?;
    let limit = parse_viewport_limit(value.get("limit"), "limit", 50, 10_000)?;
    let mut flush_ms = None;
    let mut conflation_scope = ConflationScope::default();
    if let Some(v) = value
        .get("conflationScope")
        .or_else(|| value.get("conflation_scope"))
    {
        conflation_scope = ConflationScope::parse(v)?;
    }
    if let Some(v) = value
        .get("conflationMs")
        .or_else(|| value.get("conflation_ms"))
    {
        flush_ms = Some(parse_flush_ms(v)?);
    } else if conflation_scope == ConflationScope::ReplaceableState {
        flush_ms = Some(DEFAULT_REPLACEABLE_FLUSH_MS);
    }
    let critical_predicate = value
        .get("criticalEvent")
        .or_else(|| value.get("criticalPredicate"))
        .cloned();
    let topics_list: Vec<String> = value
        .get("topics")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default();
    let topic_one = value
        .get("topic")
        .and_then(Value::as_str)
        .map(str::to_string);
    let mut topics = topics_list;
    if let Some(t) = topic_one {
        if topics.is_empty() {
            topics.push(t);
        }
    }
    Ok((
        sub_id,
        ViewportSubscribeSpec {
            topics,
            filter,
            order_by,
            offset,
            limit,
            flush_ms,
            conflation_scope,
            conflation: ConflationOptions::default(),
            critical_predicate,
        },
    ))
}

fn parse_flush_ms(v: &Value) -> Result<u64, String> {
    match v {
        Value::Number(n) => n
            .as_u64()
            .ok_or_else(|| "conflationMs must be non-negative".into()),
        Value::String(s) => {
            let t = s
                .trim()
                .trim_end_matches("ms")
                .parse::<u64>()
                .map_err(|_| format!("cannot parse conflationMs {s:?}"))?;
            Ok(t)
        }
        _ => Err("conflationMs must be a number or duration string".into()),
    }
}

pub fn wire_viewport_delta(sub_id: &str, rid: &str, sid: &str, delta: &ViewportDelta) -> Value {
    json!({
        "op": "VIEWPORT_DELTA",
        "rid": rid,
        "subId": sub_id,
        "sid": sid,
        "leave": delta.leave,
        "enter": delta.enter,
        "reposition": delta.reposition,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn shared_index_sorts_and_windows() {
        let mut idx = SharedViewportIndex::new(
            Filter::match_all(),
            OrderBy {
                field: "/n".into(),
                desc: false,
            },
        );
        idx.upsert_row("t", "b", &json!({"n": 2}));
        idx.upsert_row("t", "a", &json!({"n": 1}));
        idx.upsert_row("t", "c", &json!({"n": 3}));
        let w = idx.window(1, 2);
        assert_eq!(w.len(), 2);
        assert_eq!(w[0].key.as_ref(), "b");
    }

    #[test]
    fn move_delta_sends_only_enter_leave() {
        let mut idx = SharedViewportIndex::new(
            Filter::match_all(),
            OrderBy {
                field: "/n".into(),
                desc: false,
            },
        );
        for i in 0..5 {
            idx.upsert_row("t", &format!("k{i}"), &json!({"n": i}));
        }
        let lookup = |r: &RowRef| Some(json!({"n": r.key.as_ref()}));
        let d = idx.move_delta(0, 2, 1, 2, lookup);
        assert_eq!(d.leave.len(), 1);
        assert_eq!(d.enter.len(), 1);
    }

    #[test]
    fn sort_array_maps_to_order_by() {
        let (_, spec) = parse_subscribe_viewport(&json!({
            "op": "SUBSCRIBE_VIEWPORT",
            "rid": "1",
            "subId": "s",
            "topic": "sensors",
            "sort": [{"field": "/sensor", "dir": "asc"}],
        }))
        .unwrap();
        assert_eq!(spec.order_by.field, "/sensor");
        assert!(!spec.order_by.desc);
    }

    #[test]
    fn sort_and_order_by_must_agree() {
        let err = parse_subscribe_viewport(&json!({
            "op": "SUBSCRIBE_VIEWPORT",
            "subId": "s",
            "topic": "sensors",
            "orderBy": {"field": "/sensor", "direction": "asc"},
            "sort": [{"field": "/sensor", "dir": "desc"}],
        }))
        .unwrap_err();
        assert!(err.contains("disagree"), "{err}");
    }

    #[test]
    fn multi_key_sort_is_rejected() {
        let err = parse_subscribe_viewport(&json!({
            "op": "SUBSCRIBE_VIEWPORT",
            "subId": "s",
            "topic": "sensors",
            "sort": [
                {"field": "/sensor", "dir": "asc"},
                {"field": "/key", "dir": "asc"}
            ],
        }))
        .unwrap_err();
        assert!(err.contains("one key"), "{err}");
    }

    #[test]
    fn unknown_viewport_keys_are_rejected() {
        let err = parse_subscribe_viewport(&json!({
            "op": "SUBSCRIBE_VIEWPORT",
            "subId": "s",
            "topic": "sensors",
            "order": "sensor",
        }))
        .unwrap_err();
        assert!(err.contains("order"), "{err}");
    }
}
