//! Per-topic engine routing for JSON WebSocket publish/subscribe.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use tokio::sync::RwLock;
use volts_storage::journal::JournalError;
use volts_storage::partition::DurableError;
use volts_types::{ErrorCode, TopicKey, VoltsError};

use crate::durable_lane::{DurableLane, WalSyncQueue};
use crate::engine::{Engine, SharedEngine};
use crate::fastpath::ShardedTopicEngines;
use crate::metrics::Counters;

#[derive(Clone)]
pub struct TopicRegistry {
    #[cfg(feature = "native-codecs")]
    pub(crate) native: Arc<crate::native::Catalog>,
    default_topic: String,
    deprecated_alias_warned: Arc<AtomicBool>,
    generation: String,
    topic_id_prefix: String,
    counters: Arc<Counters>,
    volatile_retention_entries: usize,
    volatile_retention_bytes: usize,
    delivery_queue_capacity: usize,
    quote_ring_capacity: usize,
    wal_group_commit_bytes: u64,
    wal_retain_entries: u64,
    wal_segment_bytes: u64,
    sow_max_keys: usize,
    hold_budget_bytes: usize,
    snapshot_held_bytes: usize,
    join_feed: Option<(Arc<crate::join_feed::JoinFeed>, String)>,
    /// New topics start as replicas while this broker follows a primary.
    pub(crate) follower: Arc<std::sync::atomic::AtomicBool>,
    data_dir: Option<PathBuf>,
    default_engine: SharedEngine,
    query_indexes: Vec<crate::QueryIndex>,
    exact_history: bool,
    schemas: crate::manifest::Catalog,
    extra: Arc<ShardedTopicEngines>,
    /// Durable lanes with writes waiting for the background fsync.
    pub(crate) wal_sync: Arc<WalSyncQueue>,
}

impl TopicRegistry {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        default_topic: String,
        topic_id_prefix: String,
        generation: String,
        counters: Arc<Counters>,
        volatile_retention_entries: usize,
        delivery_queue_capacity: usize,
        quote_ring_capacity: usize,
        wal_group_commit_bytes: u64,
        data_dir: Option<PathBuf>,
        default_engine: SharedEngine,
    ) -> Self {
        Self {
            #[cfg(feature = "native-codecs")]
            native: Default::default(),
            default_topic,
            deprecated_alias_warned: Arc::new(AtomicBool::new(false)),
            generation,
            topic_id_prefix,
            counters,
            volatile_retention_entries,
            volatile_retention_bytes: 0,
            delivery_queue_capacity,
            quote_ring_capacity,
            wal_group_commit_bytes,
            wal_retain_entries: 0,
            wal_segment_bytes: 0,
            sow_max_keys: volatile_retention_entries,
            hold_budget_bytes: crate::subscriber_delivery::DEFAULT_TOPIC_HOLD_BYTES,
            snapshot_held_bytes: volts_model::DEFAULT_SNAPSHOT_CATCHUP_BYTES,
            join_feed: None,
            follower: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            data_dir,
            default_engine,
            query_indexes: Vec::new(),
            exact_history: false,
            schemas: Default::default(),
            extra: Arc::new(ShardedTopicEngines::new()),
            wal_sync: Arc::default(),
        }
    }

    /// WAL replay horizon for durable topic lanes (see [`DurableLane::open_with_retention`]).
    pub fn with_wal_retention(mut self, entries: u64, segment_bytes: u64) -> Self {
        self.wal_retain_entries = entries;
        self.wal_segment_bytes = segment_bytes;
        self
    }

    /// Mark every current and future topic as a replica (or promote them all).
    pub async fn set_follower(&self, follower: bool) {
        self.follower.store(follower, Ordering::SeqCst);
        for eng in self.all_engines().await {
            eng.write().await.set_follower(follower);
        }
    }

    /// Per-topic byte bound on the in-memory replay log (`0`: entry count only).
    pub fn with_volatile_retention_bytes(mut self, bytes: usize) -> Self {
        self.volatile_retention_bytes = bytes;
        self
    }

    pub fn with_sow_max_keys(mut self, keys: usize) -> Self {
        self.sow_max_keys = keys;
        self
    }

    /// Per-topic bound on bytes held behind full subscriber queues (`0`: unbounded).
    pub fn with_hold_budget_bytes(mut self, bytes: usize) -> Self {
        self.hold_budget_bytes = bytes;
        self
    }

    /// Bytes of live changes a snapshot or replay may hold past its cut (`0`: unbounded).
    pub fn with_snapshot_held_bytes(mut self, bytes: usize) -> Self {
        self.snapshot_held_bytes = bytes;
        self
    }

    /// Shared join right side; `right_topic`'s commits feed every other topic's live join.
    pub fn with_join_feed(
        mut self,
        feed: Option<Arc<crate::join_feed::JoinFeed>>,
        right_topic: String,
    ) -> Self {
        self.join_feed = feed.map(|f| (f, right_topic));
        self
    }

    pub fn default_topic(&self) -> &str {
        &self.default_topic
    }

    /// Map an omitted name or the deprecated `orders` alias onto the default topic.
    pub fn canonical_name<'a>(&'a self, name: &'a str) -> &'a str {
        if crate::defaults::is_deprecated_topic_alias(name, &self.default_topic) {
            self.note_deprecated_alias();
            self.default_topic.as_str()
        } else {
            name
        }
    }

    /// Canonical topic for an optional client name. Empty or missing names use the default.
    pub fn canonical_topic<'a>(&'a self, topic: Option<&'a str>) -> &'a str {
        self.resolve(topic)
    }

    /// Other grant name that should authorize the same default topic during deprecation.
    pub fn alias_partner<'a>(&'a self, topic: &'a str) -> Option<&'a str> {
        crate::defaults::alias_partner(topic, &self.default_topic)
    }

    fn note_deprecated_alias(&self) {
        if !self.deprecated_alias_warned.swap(true, Ordering::Relaxed) {
            tracing::warn!(
                deprecated = crate::defaults::DEPRECATED_TOPIC,
                default = %self.default_topic,
                "topic `orders` is a deprecated alias for the default topic; use `{}` and migrate within one release",
                self.default_topic
            );
        }
    }

    /// Return the eagerly opened engine used for an omitted or empty topic name.
    pub fn default_engine(&self) -> SharedEngine {
        self.default_engine.clone()
    }

    /// List open topics in name order. Unopened directories on disk are omitted.
    pub async fn list_topics(&self) -> Vec<String> {
        let mut names = vec![self.default_topic.clone()];
        names.extend(self.extra.list_topic_names());
        #[cfg(feature = "native-codecs")]
        names.extend(self.native.topics.keys().cloned());
        names.sort();
        names.dedup();
        names
    }

    /// Collect handles to the currently open engines. The handles do not freeze
    /// topic state. Release each engine guard before awaiting the next lock to
    /// avoid a cycle between concurrent multi-topic operations.
    pub async fn all_engines(&self) -> Vec<SharedEngine> {
        let mut engines = vec![self.default_engine.clone()];
        engines.extend(self.extra.all_engines());
        engines
    }

    #[cfg(feature = "native-codecs")]
    pub(crate) fn native_topic(&self, topic: &str) -> Option<&crate::native::Topic> {
        self.native.topics.get(self.canonical_topic(Some(topic)))
    }

    /// The engine of a topic that is already open, without opening it.
    pub fn existing(&self, topic: Option<&str>) -> Option<SharedEngine> {
        let name = self.resolve(topic);
        #[cfg(feature = "native-codecs")]
        if self.native.topics.contains_key(name) {
            return None;
        }
        if name == self.default_topic {
            return Some(self.default_engine.clone());
        }
        self.extra.get(&TopicKey::new(name.to_string()))
    }

    fn resolve<'a>(&'a self, topic: Option<&'a str>) -> &'a str {
        let name = topic
            .filter(|t| !t.is_empty())
            .unwrap_or(self.default_topic.as_str());
        self.canonical_name(name)
    }

    /// Resolve only a known topic. Secondary journals open lazily, including
    /// after a restart when no publisher has opened the reference side yet.
    pub(crate) async fn open_known(&self, topic: &str) -> Result<Option<SharedEngine>, VoltsError> {
        if let Some(handle) = self.existing(Some(topic)) {
            return Ok(Some(handle));
        }
        let declared = self.schema_for(topic).is_some();
        if !declared {
            let Some(root) = &self.data_dir else {
                return Ok(None);
            };
            if !topic
                .as_bytes()
                .first()
                .is_some_and(u8::is_ascii_alphanumeric)
                || !topic
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
                || topic.ends_with('.')
            {
                return Ok(None);
            }
            let path = root.join("topics").join(topic);
            if !tokio::fs::symlink_metadata(path)
                .await
                .is_ok_and(|m| m.is_dir() && !m.is_symlink())
            {
                return Ok(None);
            }
        }
        self.engine_for(Some(topic)).await.map(Some)
    }

    /// The engine for `topic`, opening it on first use. A broker with a data dir promises
    /// durability for every topic, so a lane that cannot be opened is an error: the topic is
    /// never served from memory only instead. Without a data dir topics are volatile by
    /// configuration and this cannot fail.
    pub async fn engine_for(&self, topic: Option<&str>) -> Result<SharedEngine, VoltsError> {
        // A JSON-only caller must never open a second owner or read an empty
        // compatibility store for an already bound native generation.
        #[cfg(feature = "native-codecs")]
        if self.native.journaled || self.native.topics.contains_key(self.resolve(topic)) {
            return Err(VoltsError::coded(
                ErrorCode::Unsupported,
                "operation unavailable for native topic",
                false,
            ));
        }
        if let Some(open) = self.existing(topic) {
            return Ok(open);
        }
        let name = self.resolve(topic).to_string();
        let key = TopicKey::new(name.clone());
        let follower = self.follower.clone();
        let Some(topics_dir) = self.data_dir.as_ref().map(|d| d.join("topics")) else {
            return Ok(self.extra.get_or_insert_with(key, || {
                let mut engine = self.new_engine(&name);
                engine.set_follower(follower.load(Ordering::SeqCst));
                Arc::new(RwLock::new(engine))
            }));
        };
        let registry = self.clone();
        let build = move || {
            let mut engine = registry.new_engine(&name);
            let lane = DurableLane::open_with_retention(
                &topics_dir.join(&name),
                &registry.generation,
                registry.wal_group_commit_bytes,
                registry.wal_retain_entries,
                registry.wal_segment_bytes,
            )
            .map_err(|e| lane_open_error(&name, &e))?;
            engine.set_follower(registry.follower.load(Ordering::SeqCst));
            engine.attach_durable(lane.clone());
            lane.serve_with(registry.wal_sync.clone());
            if let Some((feed, right)) = &registry.join_feed {
                engine.set_join_feed(feed.clone(), name == *right);
            }
            Ok(engine)
        };
        // Checked again when the topic becomes visible to `set_follower`: a promotion or
        // fence during a slow open must reach this topic too.
        let publish = move |engine: &mut Engine| {
            let now = follower.load(Ordering::SeqCst);
            if engine.is_follower() != now {
                engine.set_follower(now);
            }
        };
        self.extra.get_or_open(key, build, publish).await
    }

    /// Retire one operator-defined index on an open topic. Existing query cursors
    /// own their pages. Remove the definition from configuration for the next boot.
    pub async fn retire_query_index(&self, topic: &str, name: &str) -> bool {
        let Some(engine) = self.existing(Some(topic)) else {
            return false;
        };
        let mut owner = engine.write().await;
        owner
            .query_indexes
            .as_mut()
            .is_some_and(|catalog| catalog.retire(name))
    }

    pub(crate) fn with_topic_schemas(mut self, schemas: crate::manifest::Catalog) -> Self {
        self.schemas = schemas;
        self
    }

    pub(crate) fn schema_for(&self, topic: &str) -> Option<&Arc<volts_schema::manifest::Compiled>> {
        self.schemas.get(self.canonical_name(topic))
    }

    pub(crate) fn with_exact_history(mut self, enabled: bool) -> Self {
        self.exact_history = enabled;
        self
    }

    pub(crate) fn with_query_indexes(mut self, indexes: Vec<crate::QueryIndex>) -> Self {
        self.query_indexes = indexes;
        self
    }

    fn new_engine(&self, name: &str) -> Engine {
        let mut engine = Engine::new(
            self.generation.clone(),
            name.to_string(),
            format!("{}-{name}", self.topic_id_prefix),
            self.counters.clone(),
            self.volatile_retention_entries,
            self.delivery_queue_capacity,
            self.quote_ring_capacity,
        );
        engine.set_volatile_retention_bytes(self.volatile_retention_bytes);
        engine.set_sow_max_keys(self.sow_max_keys);
        engine.topic_schema = self.schemas.get(name).cloned();
        engine.configure_query_indexes(&self.query_indexes);
        engine.enable_exact_history(self.exact_history);
        engine.set_hold_budget_bytes(self.hold_budget_bytes);
        engine.set_snapshot_held_bytes(self.snapshot_held_bytes);
        if self.data_dir.is_none() {
            if let Some((feed, right)) = &self.join_feed {
                engine.set_join_feed(feed.clone(), name == right);
            }
        }
        engine
    }
}

/// How a client should treat a durable lane that would not open: storage that is damaged or
/// belongs to something else needs an operator, anything else may clear up.
fn lane_open_error(topic: &str, e: &DurableError) -> VoltsError {
    let permanent = matches!(
        e,
        DurableError::Journal(JournalError::Format(_) | JournalError::Other(_))
            | DurableError::Volts(_)
            | DurableError::Producer(_)
            | DurableError::ShadowGap { .. }
    );
    tracing::error!(topic, error = %e, permanent, "durable topic open failed; refusing the topic");
    let code = match (permanent, e) {
        (true, _) => ErrorCode::CorruptLog,
        (_, DurableError::Journal(JournalError::NoSpace)) => ErrorCode::NoSpace,
        _ => ErrorCode::Busy,
    };
    VoltsError::coded(
        code,
        format!("topic {topic} is unavailable: its durable log could not be opened: {e}"),
        !permanent,
    )
}
