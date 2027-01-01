//! Client and admin listeners for one broker runtime.
//!
//! The HTTP handlers operate on shared [`AppState`]. Each upgraded client socket
//! has one session task that serializes replies, live deliveries and catch-up
//! frames. The engine owns the subscription cut and the queue of changes after
//! it. The session owns the progress of the scan and writes frames to the socket.
//!
//! Keep the two kinds of batching separate. A session turn bounds work before
//! yielding to the socket loop. A publish run can span several shorter engine
//! lock holds, each with its own journal flush and error handling.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use crate::auth::{AdminToken, AuthHub, SessionAuth};
use crate::bookmarks::{BookmarkSpec, BookmarkStore};
use crate::cluster::ClusterLeadership;
use std::time::Duration;
use volts_storage::ReceiptLevel;

use axum::extract::{Query, State};
use axum::http::{Method, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::{FutureExt, SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::{watch, RwLock};
use tokio::time::Instant;
use tower_http::cors::{Any, CorsLayer};
use tracing::info;
use uuid::Uuid;
use volts_instrument::{
    record_stage_instant, PipelineSample, PublishPipelineStage, PublishPipelineTelemetry,
};
use volts_model::{DeliveryMode, Filter, OrderRow, PatchOp};
use volts_policy::{Action, Credential, Denial, PrincipalSpec, Revocation, RuntimeProfileConfig};
use volts_protocol::{
    encode_frame, parse_base_version, parse_command_owned, parse_expected_version, Command,
    Decoded, ProtocolLimits, PublishFrame, DEFAULT_LIMITS, WS_PATH,
};
use volts_types::{ErrorCode, VoltsError};

use crate::ack::Ack;
use crate::admin_read::read_rows;
use crate::checkpoint_policy::{maybe_checkpoint_lane, CheckpointWhen};
use crate::config::BrokerConfig;
use crate::durable_lane::DurableLane;
use crate::durable_service::load_service_snapshot;
use crate::engine::{
    topic_commit_hold_time, Bookmark, ConflationOptions, Engine, PendingFrame, PreparedWrite,
    ReplayCursor, SharedEngine, SnapshotScan, SubscribeOptions,
};
use crate::frame::{json_string, SubscriptionWireIdentity};
use crate::frame::{retire_subscription_wire_identity, OutFrame};
use crate::metrics::{CounterSnapshot, Counters};
use crate::persist::SharedPersist;
use crate::principal::{PositiveGrantCache, PublishHotCache};
use crate::projection::FieldSelect;
use crate::reader_isolation::ReaderIsolation;
use crate::replication::ReplicationState;
use crate::runtime_tuning::{
    dedicated_topic_owner_enabled, topic_owner_pin_enabled, topic_owner_post_run_yield,
    topic_owner_recv_max_items, topic_owner_turn_max_bytes, topic_owner_turn_max_hold,
    topic_owner_turn_max_items, ws_ready_prefix_batch,
};
use crate::service_state::ServiceState;
use crate::stage_trace::StageTraceHub;
use crate::subscriber_delivery::{
    is_protected_topic, is_quote_topic, DeliverySink, Kicked, SessionWireSink, SlowClientKick,
    SlowClientPolicy, WireQueueBatchRx, WireQueueLane,
};
use crate::topic_commit::{
    cap_run_writes_buffer, OutcomeUnknown, TopicCommitLane, TopicCommitLanes,
};
use crate::topic_registry::TopicRegistry;
use crate::topic_set::resolve_topics;
use crate::transport::{TlsReloader, TransportCounters};
use crate::view_build::activate_live_views;
use crate::viewport::{
    global_registry, parse_move_viewport_keys, parse_subscribe_viewport, wire_viewport_delta,
};
use crate::wire_conflation::{ConflationScope, DEFAULT_REPLACEABLE_FLUSH_MS};
use crate::ws_io::{
    coalesce_ready_prefix, drain_ready_prefix, socket_write_vectored, EgressWritePlan,
    ReadyPrefixBudget, WsOut, WsStream,
};
use tokio_tungstenite::tungstenite::{Error as WsError, Message as WsMessage};

/// Shared services and listener-specific state passed to handlers.
///
/// Clones share the engines, counters and readiness flag. Construct state through
/// [`BrokerRuntime::app_state`] so shutdown and credential changes reach the handlers.
#[derive(Clone)]
pub struct AppState {
    pub engine: SharedEngine,
    pub topics: Arc<TopicRegistry>,
    pub counters: Arc<Counters>,
    pub limits: ProtocolLimits,
    pub generation: String,
    pub ready: Arc<AtomicBool>,
    pub shutting_down: watch::Receiver<bool>,
    pub static_ui_dir: Option<std::path::PathBuf>,
    pub service: Arc<ServiceState>,
    pub runtime_profile: volts_policy::RuntimeProfile,
    pub readers: Arc<ReaderIsolation>,
    pub data_dir: Option<std::path::PathBuf>,
    pub cluster: Option<ClusterLeadership>,
    pub disk_pressure: Arc<AtomicBool>,
    pub checkpoint_policy: crate::checkpoint_policy::CheckpointPolicy,
    pub(crate) persist: SharedPersist,
    /// Effective per-session delivery queue capacity for new connections (R07).
    pub delivery_queue_capacity: usize,
    pub replication: Arc<ReplicationState>,
    /// Slow-consumer policy for subscriptions that do not choose one.
    pub slow_client: SlowClientPolicy,
    pub bookmarks: Arc<BookmarkStore>,
    pub auth: Arc<AuthHub>,
    pub tls: Option<Arc<TlsReloader>>,
    pub transport: Arc<TransportCounters>,
    /// A session that has not completed `HELLO` within this is closed.
    pub hello_timeout: Duration,
    pub admin_token: Option<AdminToken>,
    pub demo: Option<Arc<crate::demo::DemoState>>,
    pub safety: Arc<crate::safety_gate::SafetyGate>,
    pub disk_stats: Arc<crate::disk_stats_cache::DiskStatsCache>,
    pub(crate) commit_lanes: Arc<TopicCommitLanes>,
    pub(crate) publish_pipeline: Arc<PublishPipelineTelemetry>,
    pub(crate) stage_trace: Arc<StageTraceHub>,
    pub exact_history: bool,
    pub transactions: bool,
    pub desk_performance: crate::desk_performance::DeskPerformanceConfig,
    pub(crate) publish_gather: Arc<crate::desk_performance::GatherStats>,
    pub(crate) queues: Arc<crate::named_queues::Catalog>,
    read_fields: Arc<crate::read_fields::Restrictions>,
    pub(crate) request_router: Arc<dx::rpc::Router>,
    pub(crate) plan_registry: Arc<crate::plan_registry::PlanRegistry>,
}

/// Failures while opening configured resources, before either listener binds.
#[derive(Debug, thiserror::Error)]
pub enum BrokerInitError {
    #[error("transactions require local journaled storage without synchronous replication and named queues require standalone storage")]
    Transactions,
    #[error("cannot initialize named queues: {0}")]
    Queues(String),
    #[error("failed to open durable partition lane: {0}")]
    Durable(#[from] volts_storage::partition::DurableError),
    #[error("failed to open bookmark store: {0}")]
    Bookmarks(std::io::Error),
    #[error("failed to open auth state: {0}")]
    Auth(String),
    #[error("invalid query indexes: {0}")]
    Indexes(String),
    #[error("invalid topic manifest: {0}")]
    Manifest(String),
    #[error("failed to load TLS certificate: {0}")]
    Tls(String),
    #[error("invalid Desk Performance switches: {0}")]
    DeskPerformance(String),
}

/// Owner of the topic registry, background services and shutdown signal.
///
/// Cloning a handle shares the same engines and data-directory lease. Start the
/// admin and WebSocket listeners on handles to the same runtime so that probes and
/// management requests observe the topics used by client sessions.
#[derive(Clone)]
pub struct BrokerRuntime {
    pub config: BrokerConfig,
    pub engine: SharedEngine,
    pub topics: Arc<TopicRegistry>,
    pub counters: Arc<Counters>,
    queues: Arc<crate::named_queues::Catalog>,
    read_fields: Arc<crate::read_fields::Restrictions>,
    pub service: Arc<ServiceState>,
    shutting_down_tx: watch::Sender<bool>,
    _partition_lock: Option<Arc<std::fs::File>>,
    wal_flusher_started: Arc<AtomicBool>,
    checkpoints_started: Arc<AtomicBool>,
    ticker_started: Arc<AtomicBool>,
    follower_started: Arc<AtomicBool>,
    persist: SharedPersist,
    pub replication: Arc<ReplicationState>,
    /// Named subscriber bookmarks (`BOOKMARK_ACK`, `MOST_RECENT`).
    pub bookmarks: Arc<BookmarkStore>,
    /// Live session authentication and revocation.
    pub auth: Arc<AuthHub>,
    pub(crate) request_router: Arc<dx::rpc::Router>,
    pub tls: Option<Arc<TlsReloader>>,
    pub transport: Arc<TransportCounters>,
    transport_admission: Arc<crate::transport::TransportAdmission>,
    pub safety: Arc<crate::safety_gate::SafetyGate>,
    disk_stats: Arc<crate::disk_stats_cache::DiskStatsCache>,
    publish_gather: Arc<crate::desk_performance::GatherStats>,
    reloader_started: Arc<AtomicBool>,
    // Both listeners must see the same topic owners, including in diagnostics.
    commit_lanes: Arc<TopicCommitLanes>,
    plan_registry: Arc<crate::plan_registry::PlanRegistry>,
}

impl BrokerRuntime {
    /// Open the configured services without acquiring a directory lock.
    ///
    /// For a persistent broker, arrange exclusive access first or pass the lease
    /// to [`Self::new_with_lock`]. Initialization can perform blocking recovery I/O.
    pub fn new(config: BrokerConfig) -> Result<Self, BrokerInitError> {
        Self::new_with_lock(config, None)
    }

    /// Open the default topic and keep an existing directory lease alive.
    ///
    /// Pass the file returned by [`crate::acquire_data_dir_lock`] for this data
    /// directory. The last runtime handle releases its share of the lease. Extra
    /// topics open on demand through [`TopicRegistry::engine_for`].
    pub fn new_with_lock(
        config: BrokerConfig,
        partition_lock: Option<Arc<std::fs::File>>,
    ) -> Result<Self, BrokerInitError> {
        let mut config = config;
        config.canonicalize_deprecated_topics();
        config
            .desk_performance
            .validate()
            .map_err(BrokerInitError::DeskPerformance)?;
        if (config.transactions || !config.work_queues.is_empty())
            && (config.data_dir.is_none()
                || config.cluster.is_some()
                || (config.replication.is_some() && !config.work_queues.is_empty())
                || config.replication_sync_ack.is_some()
                || config.demo.is_some())
        {
            return Err(BrokerInitError::Transactions);
        }
        if !config.work_queues.is_empty()
            && config.auth_principals.as_ref().is_none_or(Vec::is_empty)
        {
            return Err(BrokerInitError::Queues(
                "work queues require application authentication".into(),
            ));
        }
        let read_fields = Arc::new(
            crate::read_fields::Restrictions::new(&config).map_err(BrokerInitError::Auth)?,
        );
        #[cfg(not(feature = "native-codecs"))]
        if config.codec_registry
            || !config.codec_layouts.is_empty()
            || config.enable_protobuf
            || config.native_mixed
            || config.native_data_dir.is_some()
            || config.native_no_bind
            || config.native_read_only
            || config.create_native_root
        {
            return Err(BrokerInitError::Manifest(
                "this binary lacks --features native-codecs".into(),
            ));
        }
        #[cfg(feature = "native-codecs")]
        let layouts = crate::native::compile(&config).map_err(BrokerInitError::Manifest)?;
        let queues = Arc::new(
            crate::named_queues::Catalog::open(config.data_dir.as_deref(), &config.work_queues)
                .map_err(BrokerInitError::Queues)?,
        );
        dx::index::validate(&config.query_indexes).map_err(BrokerInitError::Indexes)?;
        let catalog = crate::manifest::registry(&config).map_err(BrokerInitError::Manifest)?;
        let counters = Arc::new(Counters::default());
        let mut replication = ReplicationState::new(
            config.replication.clone(),
            config.replication_sync_ack,
            format!("ws://{}/v1/ws", config.ws_bind),
            format!("ws://{}", config.admin_bind),
            config.data_dir.as_deref(),
        );
        replication.set_stall_after(config.replica_stall_after);
        let replication = Arc::new(replication);
        let read_only = replication.writes_blocked();
        let mut engine = Engine::new(
            config.generation.clone(),
            config.topic_name.clone(),
            config.topic_id.clone(),
            counters.clone(),
            config.volatile_retention_entries,
            config.delivery_queue_capacity,
            config.memory.subscriber_quote_ring_capacity,
        );
        if read_only {
            engine.set_follower(true);
        }
        engine.set_volatile_retention_bytes(config.memory.volatile_retention_bytes);
        engine.set_sow_max_keys(config.effective_sow_max_keys());
        engine.set_hold_budget_bytes(config.topic_hold_max_bytes);
        engine.set_snapshot_held_bytes(config.memory.snapshot_catchup_bytes);
        let (shutting_down_tx, _shutting_down_rx) = watch::channel(false);
        let mut default_lane = None;
        let service_persist = Arc::new(crate::persist::ServicePersistTracker::default());
        let loaded_snap = config
            .data_dir
            .as_ref()
            .map(|data_dir| load_service_snapshot(data_dir));
        if let Some(ref snap) = loaded_snap {
            service_persist.record_saved(snap.revision_vector());
        }
        let service = if let Some(ref data_dir) = config.data_dir {
            let snap = loaded_snap.expect("data_dir implies loaded snapshot");
            let lane = DurableLane::open_with_retention(
                data_dir,
                &config.generation,
                config.memory.wal_group_commit_bytes,
                config.memory.wal_retain_entries,
                config.memory.wal_segment_bytes,
            )?;
            default_lane = Some(lane.clone());
            engine.attach_durable(lane);
            Arc::new(ServiceState::from_snapshot(snap))
        } else {
            Arc::new(ServiceState::default())
        };
        let join_feed = (!config.join_right_topic.is_empty())
            .then(|| Arc::new(crate::join_feed::JoinFeed::default()));
        if let Some(feed) = &join_feed {
            engine.set_join_feed(feed.clone(), config.topic_name == config.join_right_topic);
        }
        engine.topic_schema = catalog.get(&config.topic_name).cloned();
        engine.configure_query_indexes(&config.query_indexes);
        engine.enable_exact_history(config.exact_history);
        let engine = Arc::new(RwLock::new(engine));
        let topics = TopicRegistry::new(
            config.topic_name.clone(),
            config.topic_id.clone(),
            config.generation.clone(),
            counters.clone(),
            config.volatile_retention_entries,
            config.delivery_queue_capacity,
            config.memory.subscriber_quote_ring_capacity,
            config.memory.wal_group_commit_bytes,
            config.data_dir.clone(),
            engine.clone(),
        )
        .with_wal_retention(
            config.memory.wal_retain_entries,
            config.memory.wal_segment_bytes,
        )
        .with_volatile_retention_bytes(config.memory.volatile_retention_bytes)
        .with_sow_max_keys(config.effective_sow_max_keys())
        .with_hold_budget_bytes(config.topic_hold_max_bytes)
        .with_snapshot_held_bytes(config.memory.snapshot_catchup_bytes)
        .with_topic_schemas(catalog.clone())
        .with_query_indexes(config.query_indexes.clone())
        .with_exact_history(config.exact_history)
        .with_join_feed(join_feed, config.join_right_topic.clone());
        #[cfg(feature = "native-codecs")]
        let topics = {
            let mut topics = topics;
            topics.native = Arc::new(
                crate::native::Catalog::open(layouts, &config, &engine, &counters)
                    .map_err(BrokerInitError::Manifest)?,
            );
            topics
        };
        let topics = Arc::new(topics);
        if let Some(lane) = default_lane {
            lane.serve_with(topics.wal_sync.clone());
        }
        let bookmarks = Arc::new(
            BookmarkStore::open(config.data_dir.as_deref()).map_err(BrokerInitError::Bookmarks)?,
        );
        if read_only {
            topics
                .follower
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
        let auth = Arc::new(
            AuthHub::open_with_mode(
                config
                    .data_dir
                    .as_deref()
                    .or(config.native_data_dir.as_deref()),
                config.native_read_only,
                config.auth_principals.clone(),
                counters.clone(),
                service.clone(),
            )
            .map_err(BrokerInitError::Auth)?
            .with_file(config.auth_file.clone()),
        );
        let tls = config
            .tls
            .clone()
            .map(TlsReloader::load)
            .transpose()
            .map_err(BrokerInitError::Tls)?
            .map(Arc::new);
        replication.set_admin_token(config.admin_token.clone());
        let safety = Arc::new(crate::safety_gate::SafetyGate::new());
        let disk_stats = crate::disk_stats_cache::DiskStatsCache::new();
        let persist = Arc::new(crate::persist::PersistScheduler::new(
            service_persist.clone(),
        ));
        Ok(Self {
            tls,
            transport: Arc::new(TransportCounters::default()),
            transport_admission: Arc::new(crate::transport::TransportAdmission::default()),
            safety,
            disk_stats,
            publish_gather: Arc::new(crate::desk_performance::GatherStats::default()),
            reloader_started: Arc::new(AtomicBool::new(false)),
            commit_lanes: Arc::new(TopicCommitLanes::with_schemas(catalog)),
            config,
            engine,
            topics,
            counters,
            service,
            shutting_down_tx,
            _partition_lock: partition_lock,
            wal_flusher_started: Arc::new(AtomicBool::new(false)),
            checkpoints_started: Arc::new(AtomicBool::new(false)),
            ticker_started: Arc::new(AtomicBool::new(false)),
            follower_started: Arc::new(AtomicBool::new(false)),
            persist,
            replication,
            bookmarks,
            request_router: Arc::default(),
            read_fields,
            queues,
            auth,
            plan_registry: crate::plan_registry::PlanRegistry::new(
                crate::plan_registry::next_broker_id(),
            ),
        })
    }

    /// Build the live views of [`BrokerConfig::live_view_topics`].
    pub async fn build_declared_views(&self) -> Result<(), VoltsError> {
        for topic in &self.config.live_view_topics {
            let engine = self.topics.engine_for(Some(topic)).await?;
            activate_live_views(&engine).await;
        }
        Ok(())
    }

    /// Drives time-based engine work: conflation windows, coalesced quotes, SOW expiry.
    fn ensure_engine_ticker(&self) {
        if self.ticker_started.swap(true, Ordering::SeqCst) {
            return;
        }
        crate::engine_ticker::spawn(self.topics.clone());
    }

    fn ensure_wal_group_commit_flusher(&self) {
        #[cfg(feature = "native-codecs")]
        if self.config.native_data_dir.is_some()
            && !self.config.native_read_only
            && !self.wal_flusher_started.swap(true, Ordering::SeqCst)
        {
            self.topics
                .native
                .start_flusher(&self.config, self.shutting_down_receiver());
        }
        if self.config.data_dir.is_none() {
            return;
        }
        crate::wal_writer::ensure_started();
        if self.wal_flusher_started.swap(true, Ordering::SeqCst) {
            return;
        }
        let max_wait =
            std::time::Duration::from_millis(self.config.memory.wal_flush_interval_ms.max(1));
        let flusher = crate::wal_sync::WalSyncFlusher::new(
            max_wait,
            crate::wal_sync::DEFAULT_WAL_SYNC_CONCURRENCY,
            self.counters.clone(),
        );
        tokio::spawn(flusher.run(self.topics.wal_sync.clone()));
    }

    fn ensure_checkpoint_scheduler(&self) {
        if self.config.data_dir.is_none() || self.checkpoints_started.swap(true, Ordering::SeqCst) {
            return;
        }
        let scheduler = crate::persist::CheckpointScheduler::new(
            self.config.checkpoint_policy.clone(),
            self.counters.clone(),
        );
        tokio::spawn(scheduler.run(self.topics.wal_sync.clone()));
    }

    /// Checkpoint the default topic if it has entries no checkpoint covers, and save the
    /// service state.
    pub fn persist_service_state(&self) -> std::io::Result<()> {
        let engine = self
            .engine
            .try_read()
            .map_err(|e| std::io::Error::other(format!("engine read lock: {e}")))?;
        if let (Some(_), Some(lane)) = (&self.config.data_dir, engine.durable_lane()) {
            let policy = &self.config.checkpoint_policy;
            maybe_checkpoint_lane(lane, policy, CheckpointWhen::Behind)?;
        }
        self.save_service_state(&engine)
    }

    fn save_service_state(&self, engine: &Engine) -> std::io::Result<()> {
        let Some(ref data_dir) = self.config.data_dir else {
            return Ok(());
        };
        crate::persist::save_service_state_if_changed(
            &self.service,
            engine,
            data_dir,
            &self.persist.tracker,
        )?;
        Ok(())
    }

    /// Flush every open topic, checkpoint those with entries no checkpoint covers and save
    /// the service state. A topic that fails does not stop the others; every failure is in
    /// the error.
    pub async fn persist_for_shutdown(&self) -> std::io::Result<()> {
        let mut lanes = Vec::new();
        for engine in self.topics.all_engines().await {
            lanes.extend(engine.read().await.durable_lane().cloned());
        }
        let mut failures =
            crate::persist::checkpoint_for_shutdown(lanes, &self.config.checkpoint_policy).await;
        #[cfg(feature = "native-codecs")]
        for (name, topic) in &self.topics.native.topics {
            if !topic.durable || topic.read_only {
                continue;
            }
            let _drained = topic.admissions.write().await;
            let engine = topic.engine.clone();
            let result = tokio::task::spawn_blocking(move || {
                engine
                    .blocking_write()
                    .native
                    .as_mut()
                    .expect("registered topic")
                    .checkpoint()
            })
            .await;
            match result {
                Ok(Ok(())) => {}
                Ok(Err(e)) => failures.push(format!("native checkpoint {name}: {e}")),
                Err(e) => failures.push(format!("native worker {name}: {e}")),
            }
        }
        if let Err(e) = self.save_service_state(&*self.engine.read().await) {
            failures.push(format!("service state: {e}"));
        }
        if failures.is_empty() {
            return Ok(());
        }
        Err(std::io::Error::other(failures.join("; ")))
    }

    /// Prepare a handler context. Pass the same `ready` flag to both listeners
    /// to coordinate startup and draining. Each call allocates its own reader
    /// isolation limits, while clones of the returned state share those limits.
    pub fn app_state(
        &self,
        ready: Arc<AtomicBool>,
        demo: Option<Arc<crate::demo::DemoState>>,
    ) -> AppState {
        AppState {
            engine: self.engine.clone(),
            topics: self.topics.clone(),
            counters: self.counters.clone(),
            limits: ProtocolLimits::default(),
            exact_history: self.config.exact_history,
            transactions: self.config.transactions,
            desk_performance: self.config.desk_performance.clone(),
            publish_gather: Arc::clone(&self.publish_gather),
            queues: self.queues.clone(),
            read_fields: self.read_fields.clone(),
            plan_registry: self.plan_registry.clone(),
            generation: self.config.generation.clone(),
            ready,
            shutting_down: self.shutting_down_tx.subscribe(),
            static_ui_dir: self.config.static_ui_dir.clone(),
            service: self.service.clone(),
            runtime_profile: self.config.runtime.profile,
            readers: Arc::new(ReaderIsolation::default()),
            data_dir: self.config.data_dir.clone(),
            cluster: self.config.cluster.clone(),
            disk_pressure: self.config.disk_pressure.clone(),
            checkpoint_policy: self.config.checkpoint_policy.clone(),
            persist: self.persist.clone(),
            delivery_queue_capacity: self.config.delivery_queue_capacity.max(1),
            replication: self.replication.clone(),
            slow_client: self.config.slow_client,
            bookmarks: self.bookmarks.clone(),
            auth: self.auth.clone(),
            request_router: self.request_router.clone(),
            tls: self.tls.clone(),
            transport: self.transport.clone(),
            hello_timeout: Duration::from_secs(self.config.hello_timeout_secs.max(1)),
            admin_token: self.config.admin_token.clone(),
            demo,
            safety: self.safety.clone(),
            disk_stats: Arc::clone(&self.disk_stats),
            commit_lanes: Arc::clone(&self.commit_lanes),
            publish_pipeline: {
                let pipeline = Arc::new(PublishPipelineTelemetry::from_env());
                pipeline.bind_recording_gate();
                pipeline
            },
            stage_trace: {
                static TRACE: std::sync::OnceLock<Arc<StageTraceHub>> = std::sync::OnceLock::new();
                TRACE
                    .get_or_init(|| {
                        let trace = Arc::new(StageTraceHub::from_env());
                        crate::stage_trace::register_global(trace.clone());
                        trace
                    })
                    .clone()
            },
        }
    }

    /// Poll the TLS and auth files and reload them when they change.
    fn ensure_reloader(&self) {
        let Some(every) = self.config.reload_poll else {
            return;
        };
        if (self.tls.is_none() && self.auth.file().is_none())
            || self.reloader_started.swap(true, Ordering::SeqCst)
        {
            return;
        }
        let (tls, auth) = (self.tls.clone(), self.auth.clone());
        let mut shutdown = self.shutting_down_tx.subscribe();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(every);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = tick.tick() => {}
                    _ = shutdown.wait_for(|s| *s) => return,
                }
                if let Some(tls) = &tls {
                    let _ = tls.reload_if_changed();
                }
                let _ = auth.reload_file_if_changed().await;
            }
        });
    }

    /// Notify current shutdown receivers and begin draining the listeners.
    /// Persist durable state separately with [`Self::persist_for_shutdown`].
    pub fn mark_shutting_down(&self) {
        if self.shutting_down_tx.send(true).is_ok() {
            info!(target: "volts_broker::lifecycle", "shutdown requested; readiness probes will drain");
        }
    }

    /// Watch for a shutdown request, for example to withdraw readiness.
    pub fn shutting_down_receiver(&self) -> watch::Receiver<bool> {
        self.shutting_down_tx.subscribe()
    }

    /// Serve HTTP probes, management routes and the replication upgrade.
    ///
    /// This listener also starts the follower task when replication is configured.
    /// Keep the admin address private. WebSocket TLS applies to the client listener.
    pub async fn run_admin(&self, state: AppState) -> anyhow::Result<()> {
        let listener = tokio::net::TcpListener::bind(self.config.admin_bind).await?;
        self.run_admin_on(listener, state).await
    }

    /// Serve the admin API on a pre-bound private listener, including an
    /// ephemeral loopback socket for an embedded broker.
    pub async fn run_admin_on(
        &self,
        listener: tokio::net::TcpListener,
        state: AppState,
    ) -> anyhow::Result<()> {
        self.ensure_wal_group_commit_flusher();
        self.ensure_checkpoint_scheduler();
        self.ensure_engine_ticker();
        crate::metrics_scrape::spawn_disk_stats_refresher(
            self.disk_stats.clone(),
            self.topics.clone(),
        );
        self.ensure_reloader();
        if !self.follower_started.swap(true, Ordering::SeqCst) {
            crate::replication::spawn_follower(state.clone());
        }
        let app = admin_router(state);
        info!("admin listening on {}", listener.local_addr()?);
        // The replication stream sends small frames and waits for replica acks; Nagle plus
        // delayed ACKs would add ~40 ms stalls.
        axum::serve(listener, app)
            .tcp_nodelay(true)
            .with_graceful_shutdown(shutdown_signal(self.shutting_down_tx.subscribe()))
            .await?;
        Ok(())
    }

    /// Bind the configured client address and serve sessions until shutdown.
    /// To let the OS choose a port and inspect it first, use [`Self::run_ws_on`].
    pub async fn run_ws(&self, state: AppState) -> anyhow::Result<()> {
        let listener = tokio::net::TcpListener::bind(self.config.ws_bind).await?;
        self.run_ws_on(listener, state).await
    }

    /// Serve an already bound socket, e.g. an ephemeral loopback port for an embedded broker.
    pub async fn run_ws_on(
        &self,
        listener: tokio::net::TcpListener,
        state: AppState,
    ) -> anyhow::Result<()> {
        self.ensure_wal_group_commit_flusher();
        self.ensure_checkpoint_scheduler();
        self.ensure_engine_ticker();
        self.ensure_reloader();
        let app = ws_router(state);
        let scheme = if self.tls.is_some() { "wss" } else { "ws" };
        info!(
            "websocket listening on {scheme}://{}",
            listener.local_addr()?
        );
        crate::transport::serve(
            listener,
            app,
            self.tls.clone(),
            self.config.transport_timeouts,
            self.transport.clone(),
            self.transport_admission.clone(),
            shutdown_signal(self.shutting_down_tx.subscribe()),
        )
        .await?;
        Ok(())
    }
}

fn cors_layer(runtime: &RuntimeProfileConfig) -> CorsLayer {
    let methods = [
        Method::GET,
        Method::POST,
        Method::PUT,
        Method::DELETE,
        Method::OPTIONS,
    ];
    let layer = CorsLayer::new().allow_methods(methods).allow_headers(Any);
    if runtime.cors_origins.iter().any(|o| o == "*") {
        layer.allow_origin(Any)
    } else {
        let origins: Vec<_> = runtime
            .cors_origins
            .iter()
            .filter_map(|o| o.parse().ok())
            .collect();
        layer.allow_origin(origins)
    }
}

fn admin_router(state: AppState) -> Router {
    let profile_cfg = match state.runtime_profile {
        volts_policy::RuntimeProfile::Dev => RuntimeProfileConfig::dev_defaults(),
        volts_policy::RuntimeProfile::ProdHardened => RuntimeProfileConfig::prod_defaults(),
    };
    let cors = cors_layer(&profile_cfg);
    let mut router = Router::new()
        .route("/healthz", get(healthz))
        .route("/livez", get(livez))
        .route("/readyz", get(readyz))
        .route("/startupz", get(startupz))
        .route("/metrics", get(metrics))
        .route("/stats", get(metrics))
        .route("/admin/v1/generation/bump", post(admin_bump_generation))
        .route("/admin/v1/policy", get(admin_policy))
        .route("/admin/v1/audit", get(admin_audit))
        .route("/admin/v1/queues", get(admin_queues))
        .route("/admin/v1/diagnostics", get(admin_diagnostics))
        .route(
            "/admin/v1/multi-agent/monitor",
            get(admin_multi_agent_monitor),
        )
        .route("/admin/v1/copilot/snapshot", get(admin_copilot_snapshot))
        .route("/admin/v1/cluster", get(admin_cluster))
        .route("/admin/v1/topics", get(admin_topics))
        .route("/admin/v1/stats", get(admin_stats))
        .route("/admin/v1/monitor", get(admin_monitor_snapshot))
        .route("/admin/v1/bookmarks", get(admin_bookmarks))
        .route("/admin/v1/auth", get(admin_auth))
        .route("/admin/v1/auth/principals", post(admin_auth_upsert))
        .route("/admin/v1/auth/revoke", post(admin_auth_revoke))
        .route("/admin/v1/auth/reload", post(admin_auth_reload))
        .route("/admin/v1/tls", get(admin_tls))
        .route("/admin/v1/tls/reload", post(admin_tls_reload))
        .route(
            "/admin/v1/replication",
            get(crate::replication::replication_status),
        )
        .route(
            "/admin/v1/replication/promote",
            post(crate::replication::replication_promote),
        )
        .route(
            "/admin/v1/replication/fence",
            post(crate::replication::replication_fence),
        )
        .route(
            "/replication/v1/stream",
            get(crate::replication::replication_stream),
        )
        .route("/admin/v1/sow", get(admin_sow))
        .route("/admin/v1/views/status", get(admin_views_status))
        .route("/admin/v1/views", get(admin_views))
        .route("/admin/v1/sql", post(admin_sql))
        .route("/admin/v1/disk-pressure", post(admin_disk_pressure))
        .route("/admin/v1/safety", get(admin_safety));

    if state.demo.is_some() {
        router = router
            .route("/admin/v1/demo/reset", post(admin_demo_reset))
            .route("/admin/v1/demo/reset_demo", post(admin_demo_reset))
            .route("/admin/v1/demo/chaos_drill", post(admin_demo_chaos))
            .route("/admin/v1/demo/telemetry", get(admin_demo_telemetry));
    }

    if let Some(dir) = &state.static_ui_dir {
        if dir.exists() {
            router = router.fallback_service(tower_http::services::ServeDir::new(dir));
        }
    }
    let gate = axum::middleware::from_fn_with_state(state.clone(), require_admin_token);
    router.layer(gate).layer(cors).with_state(state)
}

/// With an admin token configured, `/admin/*` and `/replication/*` need
/// `Authorization: Bearer <token>`; health, metrics and the static UI stay open.
async fn require_admin_token(
    State(state): State<AppState>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    #[cfg(feature = "native-codecs")]
    if !state.topics.native.topics.is_empty()
        && matches!(
            req.uri().path(),
            "/replication/v1/stream"
                | "/admin/v1/replication/promote"
                | "/admin/v1/replication/fence"
        )
    {
        return (StatusCode::CONFLICT, Json(json!({"code":"UNSUPPORTED"}))).into_response();
    }
    let Some(token) = &state.admin_token else {
        return next.run(req).await;
    };
    let path = req.uri().path();
    let gated = path.starts_with("/admin/") || path.starts_with("/replication/");
    let presented = req
        .headers()
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok());
    if !gated || req.method() == Method::OPTIONS || token.accepts(presented) {
        return next.run(req).await;
    }
    state
        .counters
        .auth
        .admin_denied
        .fetch_add(1, Ordering::Relaxed);
    (
        StatusCode::UNAUTHORIZED,
        [(axum::http::header::WWW_AUTHENTICATE, "Bearer")],
        Json(json!({"error": "admin token required"})),
    )
        .into_response()
}

/// Parse an admin request body. Errors give the position only: serde messages quote the
/// offending value, which may be a token.
fn admin_body<T: serde::de::DeserializeOwned>(body: &[u8]) -> Result<T, (StatusCode, Json<Value>)> {
    serde_json::from_slice(body).map_err(|e| {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": format!(
                "invalid request body ({:?} error at line {} column {})",
                e.classify(),
                e.line(),
                e.column()
            )})),
        )
    })
}

async fn admin_tls(State(state): State<AppState>) -> Json<Value> {
    let mut out = match &state.tls {
        Some(tls) => tls.status(),
        None => json!({"enabled": false}),
    };
    out["transport"] = serde_json::to_value(state.transport.snapshot()).unwrap_or_default();
    Json(out)
}

/// Swap in the certificate files' current contents for new connections; established
/// sessions keep theirs. A bad file leaves the current certificate in service.
async fn admin_tls_reload(State(state): State<AppState>) -> (StatusCode, Json<Value>) {
    let Some(tls) = state.tls.clone() else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "tls is not enabled"})),
        );
    };
    match tokio::task::spawn_blocking(move || tls.reload()).await {
        Ok(Ok(status)) => (StatusCode::OK, Json(status)),
        Ok(Err(e)) => (StatusCode::BAD_REQUEST, Json(json!({"error": e}))),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error": e.to_string()})),
        ),
    }
}

/// Re-read the auth file and enforce it on live sessions before replying.
async fn admin_auth_reload(State(state): State<AppState>) -> (StatusCode, Json<Value>) {
    let result = state.auth.reload_file().await;
    auth_change_reply(&state, result)
}

fn ws_router(state: AppState) -> Router {
    Router::new()
        .route(WS_PATH, get(crate::ws_io::ws_upgrade))
        .with_state(state)
}

async fn healthz() -> impl IntoResponse {
    (
        StatusCode::OK,
        Json(json!({
            "status": "ok",
            "probe": "liveness",
        })),
    )
}

/// Accepts traffic when the broker finished boot and is not draining.
async fn livez(State(state): State<AppState>) -> impl IntoResponse {
    if !state.ready.load(Ordering::Relaxed) || *state.shutting_down.borrow() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"status":"down","probe":"liveness"})),
        )
            .into_response();
    }
    (
        StatusCode::OK,
        Json(json!({"status":"up","probe":"liveness"})),
    )
        .into_response()
}

async fn readyz(State(state): State<AppState>) -> impl IntoResponse {
    if !state.ready.load(Ordering::Relaxed) || *state.shutting_down.borrow() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"status":"not_ready","probe":"readiness"})),
        )
            .into_response();
    }
    let mut subscribers = 0u64;
    for e in state.topics.all_engines().await {
        subscribers += e.read().await.active_subscription_count() as u64;
    }
    let sow_topic_count = state.topics.list_topics().await.len() as u64;
    let replication = state.replication.readiness();
    if let Some(demo) = &state.demo {
        let mut body = crate::demo::build_readyz(&state.topics, demo, subscribers).await;
        body.replication = Some(replication);
        return (StatusCode::OK, Json(body)).into_response();
    }
    (
        StatusCode::OK,
        Json(json!({
            "status": "ready",
            "probe": "readiness",
            "sowTopicCount": sow_topic_count,
            "activeSubscribers": subscribers,
            "shuttingDown": false,
            "replication": replication,
        })),
    )
        .into_response()
}

async fn startupz(State(state): State<AppState>) -> Json<Value> {
    let eng = state.engine.read().await;
    let generation = eng.generation.clone();
    drop(eng);
    let topics = state.topics.list_topics().await;
    let durable = state.data_dir.is_some();
    #[cfg(feature = "native-codecs")]
    let durable = durable || state.topics.native.journaled;
    Json(json!({
        "status": if state.ready.load(Ordering::Relaxed) { "started" } else { "starting" },
        "probe": "startup",
        "generation": generation,
        "wsPath": WS_PATH,
        "demo": state.demo.is_some(),
        "topicCount": topics.len(),
        "durable": durable,
        "runtimeProfile": format!("{:?}", state.runtime_profile),
    }))
}

async fn admin_demo_reset(State(state): State<AppState>) -> impl IntoResponse {
    let Some(demo) = state.demo.clone() else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({"error":"demo mode disabled"})),
        )
            .into_response();
    };
    match crate::demo::reset_demo_showcase(&state.topics, &state.counters, &demo).await {
        Ok(body) => (StatusCode::OK, Json(body)).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error": e.to_string()})),
        )
            .into_response(),
    }
}

#[derive(Deserialize)]
struct ChaosBody {
    phase: String,
}

async fn admin_demo_chaos(
    State(state): State<AppState>,
    body: axum::body::Bytes,
) -> impl IntoResponse {
    let Some(demo) = state.demo.clone() else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({"error":"demo mode disabled"})),
        )
            .into_response();
    };
    let parsed: ChaosBody = match admin_body(&body) {
        Ok(v) => v,
        Err(resp) => return resp.into_response(),
    };
    let Some(phase) = crate::demo::ChaosDrillPhase::parse(&parsed.phase) else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"phase must be pause or resume"})),
        )
            .into_response();
    };
    match crate::demo::chaos_drill(&state.topics, &state.counters, &demo, phase).await {
        Ok(report) => (StatusCode::OK, Json(serde_json::to_value(report).unwrap())).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error": e.to_string()})),
        )
            .into_response(),
    }
}

async fn admin_demo_telemetry(State(state): State<AppState>) -> Json<Value> {
    let body = if let Some(demo) = &state.demo {
        crate::demo::telemetry_json(&state.topics, demo, &state.counters).await
    } else {
        json!({"error":"demo mode disabled"})
    };
    Json(body)
}

async fn metrics(State(state): State<AppState>) -> Json<CounterSnapshot> {
    Json(crate::metrics_scrape::collect_counter_snapshot(&state).await)
}

async fn admin_bump_generation(State(state): State<AppState>) -> impl IntoResponse {
    let mut eng = state.engine.write().await;
    let next = format!("g{}", uuid::Uuid::new_v4());
    eng.bump_generation(next);
    Json(json!({"generation": eng.generation, "status": "RESET_REQUIRED"}))
}

async fn admin_policy(State(state): State<AppState>) -> Json<Value> {
    let store = crate::sync::lock_unpoisoned(&state.service.policy);
    Json(json!({
        "revision": store.revision(),
        "epoch": store.epoch().0,
        "profile": format!("{:?}", state.runtime_profile),
    }))
}

async fn admin_audit(State(state): State<AppState>) -> Json<Value> {
    let cut = {
        let log = crate::sync::lock_unpoisoned(&state.service.audit);
        log.cut()
    };
    let response = tokio::task::spawn_blocking(move || {
        let chain_valid = cut.verify_chain();
        let entries: Vec<Value> = cut
            .entries()
            .iter()
            .filter_map(|e| serde_json::to_value(e).ok())
            .collect();
        json!({
            "entries": entries,
            "chainValid": chain_valid,
        })
    })
    .await
    .unwrap_or_else(|_| json!({"entries": [], "chainValid": false}));
    Json(response)
}

async fn admin_queues(State(state): State<AppState>) -> Json<Value> {
    let q = crate::sync::lock_unpoisoned(&state.service.queue);
    let stats = q.stats();
    Json(json!({
        "stats": stats,
        "dlqLen": q.dlq().len(),
        "named":state.queues.diagnostics(),
    }))
}

async fn admin_cluster(State(state): State<AppState>) -> Json<Value> {
    match &state.cluster {
        Some(c) => Json(c.status()),
        None => Json(json!({"cluster": "disabled"})),
    }
}

#[derive(Deserialize)]
struct DiskPressureBody {
    enabled: bool,
}

async fn admin_disk_pressure(
    State(state): State<AppState>,
    Json(body): Json<DiskPressureBody>,
) -> Json<Value> {
    state.disk_pressure.store(body.enabled, Ordering::Relaxed);
    Json(json!({"diskPressure": body.enabled}))
}

async fn admin_safety(State(state): State<AppState>) -> Json<Value> {
    let report = state.safety.telemetry();
    Json(serde_json::to_value(report).unwrap_or_else(|_| json!({})))
}

async fn admin_diagnostics(State(state): State<AppState>) -> Json<Value> {
    let policy_epoch = crate::sync::lock_unpoisoned(&state.service.policy)
        .epoch()
        .0;
    let runtime_ok = matches!(state.runtime_profile, volts_policy::RuntimeProfile::Dev)
        || state.runtime_profile == volts_policy::RuntimeProfile::ProdHardened;
    let generation = state.engine.read().await.generation.clone();
    let generated_at_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    let eng = state.engine.read().await;
    let retention_floor = eng.volatile_log.retention_floor();
    drop(eng);
    let monitor = crate::monitor_snapshot::collect_backend_monitor_snapshot(
        &state.topics,
        &state.counters,
        &state.safety,
        &generation,
        retention_floor,
        "live",
        generated_at_ms,
    )
    .await;
    let mut desk = state.desk_performance.diagnostics();
    desk["publishGather"] = state.publish_gather.snapshot();
    desk["planRegistry"] = state.plan_registry.snapshot();
    Json(json!({
        "policyEpoch": policy_epoch,
        "runtimeProfile": format!("{:?}", state.runtime_profile),
        "runtimeOk": runtime_ok,
        "tlsRequired": state.runtime_profile == volts_policy::RuntimeProfile::ProdHardened,
        "serviceSnapshotSkipped": state.counters.service_snapshot_skipped.load(Ordering::Relaxed),
        "threadPlacement": crate::thread_placement::placement_diagnostics_json(),
        "topicOwnerWorkGrouping": json!({
            "dedicatedTopicOwner": dedicated_topic_owner_enabled(),
            "recvMaxItems": topic_owner_recv_max_items(),
            "turnMaxItems": topic_owner_turn_max_items(),
            "turnMaxBytes": topic_owner_turn_max_bytes(),
            "turnMaxHoldUs": topic_owner_turn_max_hold().as_micros(),
            "postRunYield": topic_owner_post_run_yield(),
            "scheduling": state.commit_lanes.scheduling(),
            "spinUs": crate::runtime_tuning::owner_spin().as_micros(),
            "busyPublishRun": crate::runtime_tuning::busy_run_limit(),
            "pinRequested": topic_owner_pin_enabled(),
            "wireFanout": {
                "prefixes": state.counters.wire_fanout.prefixes.load(Ordering::Relaxed),
                "changes": state.counters.wire_fanout.changes.load(Ordering::Relaxed),
                "reservedFrames": state.counters.wire_fanout.reserved_frames.load(Ordering::Relaxed),
                "fallbackFrames": state.counters.wire_fanout.fallback_frames.load(Ordering::Relaxed),
            },
        }),
        "wave10BackendMonitor": serde_json::to_value(&monitor).unwrap_or(json!({})),
        "directSingleReader": serde_json::to_value(
            state.counters.direct_single_reader.snapshot(),
        )
        .unwrap_or(json!({})),
        "deskPerformance": desk,
        "deskTrace": crate::desk_performance::snapshot(),
    }))
}

async fn admin_monitor_snapshot(State(state): State<AppState>) -> Json<Value> {
    let eng = state.engine.read().await;
    let generation = eng.generation.clone();
    let retention_floor = eng.volatile_log.retention_floor();
    let recovery = if retention_floor > 0 {
        "catch_up"
    } else {
        "live"
    };
    drop(eng);
    let generated_at_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    let snap = crate::monitor_snapshot::collect_backend_monitor_snapshot(
        &state.topics,
        &state.counters,
        &state.safety,
        &generation,
        retention_floor,
        recovery,
        generated_at_ms,
    )
    .await;
    Json(serde_json::to_value(snap).unwrap_or(json!({})))
}

async fn admin_multi_agent_monitor(State(state): State<AppState>) -> Json<Value> {
    let eng = state.engine.read().await;
    let generation = eng.generation.clone();
    drop(eng);
    let generated_at_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    let payload = crate::admin_multi_agent::collect_backend_monitor(
        &state.topics,
        &generation,
        generated_at_ms,
    )
    .await;
    Json(payload)
}

async fn admin_copilot_snapshot(State(state): State<AppState>) -> Json<Value> {
    let eng = state.engine.read().await;
    let generation = eng.generation.clone();
    drop(eng);
    let generated_at_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    let payload = crate::admin_multi_agent::collect_copilot_snapshot(
        &state.topics,
        &generation,
        generated_at_ms,
    )
    .await;
    Json(payload)
}

#[derive(Deserialize)]
struct TopicQuery {
    topic: Option<String>,
}

async fn admin_topics(State(state): State<AppState>) -> Json<Value> {
    let topics = state.topics.list_topics().await;
    Json(json!({ "topics": topics, "default": state.topics.default_topic() }))
}

/// Galvanometer-style monitoring: shared counters plus per-topic and per-subscription
/// state (`?topic=` narrows to one topic).
async fn admin_bookmarks(State(state): State<AppState>) -> Json<Value> {
    Json(json!({"topics": state.bookmarks.list()}))
}

async fn admin_auth(State(state): State<AppState>) -> Json<Value> {
    Json(state.auth.status())
}

/// Add a principal or replace its grants (narrowing applies to live sessions at once).
async fn admin_auth_upsert(
    State(state): State<AppState>,
    body: axum::body::Bytes,
) -> impl IntoResponse {
    let spec: PrincipalSpec = match admin_body(&body) {
        Ok(spec) => spec,
        Err(rejected) => return rejected,
    };
    let detail = json!({"principal": spec.id, "roles": spec.roles, "topics": spec.topics});
    let result = state
        .auth
        .change("auth.principal_upserted", detail, move |live| {
            live.upsert(spec)
        })
        .await;
    auth_change_reply(&state, result)
}

/// Revoke a token, a principal, a role or a topic grant; enforced on live sessions
/// before the reply.
async fn admin_auth_revoke(
    State(state): State<AppState>,
    body: axum::body::Bytes,
) -> impl IntoResponse {
    let change: Revocation = match admin_body(&body) {
        Ok(change) => change,
        Err(rejected) => return rejected,
    };
    let detail = match &change {
        Revocation::Token {
            token,
            token_sha256,
        } => json!({"kind": "token", "tokenSha256": token
            .as_deref()
            .map(volts_policy::live::token_fingerprint)
            .or_else(|| token_sha256.clone())}),
        other => serde_json::to_value(other).unwrap_or_default(),
    };
    let result = state
        .auth
        .change("auth.revoked", detail, move |live| live.revoke(&change))
        .await;
    auth_change_reply(&state, result)
}

fn auth_change_reply(state: &AppState, result: Result<Value, String>) -> (StatusCode, Json<Value>) {
    match result {
        Ok(v) => {
            spawn_persist_app_state(state);
            (StatusCode::OK, Json(v))
        }
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"error": e}))),
    }
}

async fn admin_stats(State(state): State<AppState>, Query(q): Query<TopicQuery>) -> Json<Value> {
    let engines = match q.topic.as_deref().filter(|t| !t.is_empty()) {
        Some(topic) => state.topics.existing(Some(topic)).into_iter().collect(),
        None => state.topics.all_engines().await,
    };
    let mut topics = Vec::with_capacity(engines.len());
    #[cfg(feature = "native-codecs")]
    for (name, topic) in &state.topics.native.topics {
        if q.topic
            .as_deref()
            .filter(|s| !s.is_empty())
            .is_none_or(|s| state.topics.canonical_name(s) == name)
        {
            topics.push(topic.diagnostics().await);
        }
    }
    for eng in engines {
        #[cfg(feature = "native-codecs")]
        if eng.read().await.native.is_some() {
            continue;
        }
        topics.push(crate::engine::shared_stats(&eng).await);
    }
    let eng = state.engine.read().await;
    let counters = state.counters.snapshot_with_recovery(
        &eng.generation,
        eng.volatile_log.retention_floor(),
        "live",
    );
    let report = json!({
        "counters": counters,
        "replication": state.replication.status(),
        "slowClientDefault": {
            "policy": state.slow_client.action.as_str(),
            "backlog": state.slow_client.backlog,
        },
        "topics": topics,
        "commitLanes": state.commit_lanes.stats(q.topic.as_deref().filter(|t| !t.is_empty())),
        "matchedStageTrace": state.stage_trace.summary_json(),
    });
    #[cfg(feature = "native-codecs")]
    let report = if !state.topics.native.topics.is_empty() {
        let mut report = report;
        report["codecRegistry"] = state.topics.native.diagnostics();
        report
    } else {
        report
    };
    Json(report)
}

#[derive(Deserialize)]
struct SowQuery {
    topic: Option<String>,
    #[serde(rename = "where")]
    where_expr: Option<String>,
    limit: Option<usize>,
}

/// Admin reply for a topic that would not open.
type TopicRefusal = (StatusCode, Json<Value>);

async fn admin_engine(state: &AppState, topic: Option<&str>) -> Result<SharedEngine, TopicRefusal> {
    #[cfg(feature = "native-codecs")]
    if let Some(binding) = state.topics.native_topic(topic.unwrap_or("")) {
        binding.stats.admin_refused.fetch_add(1, Ordering::Relaxed);
        return Err((StatusCode::CONFLICT, Json(json!({"code":"UNSUPPORTED"}))));
    }
    state.topics.engine_for(topic).await.map_err(|e| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({
                "error": e.to_string(),
                "code": error_code_str(e.code()),
                "retryable": e.retryable(),
            })),
        )
    })
}

async fn admin_sow(
    State(state): State<AppState>,
    Query(q): Query<SowQuery>,
) -> Result<Json<Value>, TopicRefusal> {
    let topic_name = q
        .topic
        .as_deref()
        .filter(|t| !t.is_empty())
        .map(str::to_string);
    let known_before = state.topics.existing(topic_name.as_deref()).is_some();
    let eng = admin_engine(&state, topic_name.as_deref()).await?;
    let filter = parse_console_filter(q.where_expr.as_deref());
    let limit = q.limit.unwrap_or(500).min(10_000);
    let page = read_rows(&eng, &filter, limit).await;
    let rows: Vec<Value> = page.rows.into_iter().map(order_row_json).collect();
    Ok(Json(json!({
        "topic": page.topic,
        "rowCount": rows.len(),
        "committedOffset": page.offset,
        "coldTopic": !known_before,
        "rows": rows,
    })))
}

#[derive(Deserialize)]
struct ViewsQuery {
    topic: Option<String>,
    #[serde(default, rename = "joinedLimit")]
    joined_limit: Option<usize>,
}

async fn admin_views_status(
    State(state): State<AppState>,
    Query(q): Query<TopicQuery>,
) -> Result<Json<Value>, TopicRefusal> {
    let eng = admin_engine(&state, q.topic.as_deref()).await?;
    let topic = q
        .topic
        .unwrap_or_else(|| state.topics.default_topic().to_string());
    let mut body = eng.read().await.views_passive_status();
    if let Some(obj) = body.as_object_mut() {
        obj.insert("topic".into(), json!(topic));
    }
    Ok(Json(body))
}

async fn admin_views(
    State(state): State<AppState>,
    Query(q): Query<ViewsQuery>,
) -> Result<Json<Value>, TopicRefusal> {
    let eng = admin_engine(&state, q.topic.as_deref()).await?;
    activate_live_views(&eng).await;
    let joined_page = q.joined_limit.unwrap_or(2_000).clamp(1, 2_000);
    let (groups, joined, joined_rows, lineage, generation) = {
        let guard = eng.read().await;
        let lv = &guard.live_views;
        let joined: Vec<_> = lv
            .join
            .joined()
            .values()
            .take(joined_page)
            .cloned()
            .collect();
        let lineage = json!({
            "sourceWatermark": lv.join.source_watermark(),
            "publishedWatermark": lv.join.published_watermark(),
            "stale": lv.join.is_stale(),
            "groupedCompletedWatermark": lv.grouped.completed_watermark(),
            "groupedSourceWatermark": lv.grouped.source_watermark(),
        });
        let groups = lv.grouped.group_aggs();
        (
            groups,
            joined,
            lv.join.joined().len(),
            lineage,
            guard.generation.clone(),
        )
    };
    let grouped: Vec<Value> = groups
        .iter()
        .map(|(k, agg)| {
            json!({
                "desk": k.desk,
                "currency": k.currency,
                "count": agg.count,
                "sumQty": agg.sum_qty,
                "minQty": agg.min_qty,
                "maxQty": agg.max_qty,
                "avgQty": agg.avg_qty(),
            })
        })
        .collect();
    let joined: Vec<Value> = joined
        .iter()
        .map(|j| {
            json!({
                "orderKey": j.order_key,
                "desk": j.desk,
                "currency": j.currency,
                "instrumentId": j.instrument_id,
                "quantity": j.quantity,
                "securitySymbol": j.security_symbol,
                "securityPrice": j.security_price,
            })
        })
        .collect();
    Ok(Json(json!({
        "generation": generation,
        "grouped": grouped,
        "joined": joined,
        "joinedRows": joined_rows,
        "joinedLimit": joined_page,
        "joinLineage": lineage,
    })))
}

#[derive(Deserialize)]
struct SqlBody {
    sql: String,
    explain: Option<bool>,
    topic: Option<String>,
}

async fn admin_sql(
    State(state): State<AppState>,
    Json(body): Json<SqlBody>,
) -> Result<Json<Value>, TopicRefusal> {
    let eng = admin_engine(&state, body.topic.as_deref()).await?;
    let started = std::time::Instant::now();
    match run_console_sql(&body.sql, &eng, body.explain.unwrap_or(false)).await {
        Ok(v) => {
            let mut out = v;
            if let Some(obj) = out.as_object_mut() {
                obj.insert(
                    "timingMs".into(),
                    json!(started.elapsed().as_secs_f64() * 1000.0),
                );
            }
            Ok(Json(out))
        }
        Err(e) => Ok(Json(json!({ "error": e, "rows": [], "rowCount": 0 }))),
    }
}

fn order_row_json(row: OrderRow) -> Value {
    json!({
        "order_key": row.key,
        "key": row.key,
        "region": row.region,
        "status": row.status,
        "filled": row.filled,
    })
}

fn parse_console_filter(where_expr: Option<&str>) -> Filter {
    let Some(expr) = where_expr else {
        return Filter::match_all();
    };
    let trimmed = expr.trim();
    if trimmed.is_empty() {
        return Filter::match_all();
    }
    Filter::parse(trimmed).unwrap_or_else(|_| Filter::match_all())
}

fn extract_sql_limit(sql: &str) -> usize {
    let upper = sql.to_uppercase();
    if let Some(idx) = upper.rfind("LIMIT") {
        let tail = sql[idx + 5..].trim();
        tail.split_whitespace()
            .next()
            .and_then(|n| n.trim_end_matches(';').parse().ok())
            .unwrap_or(100)
    } else {
        100
    }
}

fn extract_sql_where(sql: &str) -> Option<String> {
    let upper = sql.to_uppercase();
    let start = upper.find("WHERE")? + 5;
    let rest = &sql[start..];
    let upper_rest = rest.to_uppercase();
    let end = upper_rest
        .find("LIMIT")
        .or_else(|| upper_rest.find("ORDER"))
        .unwrap_or(rest.len());
    let clause = rest[..end].trim().trim_end_matches(';');
    if clause.is_empty() {
        None
    } else {
        Some(clause.to_string())
    }
}

async fn run_console_sql(sql: &str, engine: &SharedEngine, explain: bool) -> Result<Value, String> {
    let trimmed = sql.trim();
    if trimmed.is_empty() {
        return Err("empty query".into());
    }
    if !trimmed.to_uppercase().starts_with("SELECT") {
        return Err("console SQL is read-only: only SELECT is allowed".into());
    }
    let limit = extract_sql_limit(trimmed).clamp(1, 10_000);
    let filter = parse_console_filter(extract_sql_where(trimmed).as_deref());
    // An explained query reads no rows.
    let page = read_rows(engine, &filter, if explain { 0 } else { limit }).await;
    let plan = json!({
        "operator": "PrimaryKeyScan",
        "filter": format!("{filter:?}"),
        "limit": limit,
        "topic": page.topic,
        "committedOffset": page.offset,
        "topicRows": page.keys,
        // Upper bound: the filter's selectivity is not known without reading.
        "estimatedRows": limit.min(page.keys),
    });
    let rows: Vec<Value> = page.rows.into_iter().map(order_row_json).collect();
    Ok(json!({
        "mode": if explain { "explain" } else { "execute" },
        "plan": plan,
        "rows": rows,
        "rowCount": rows.len(),
        "limit": limit,
    }))
}

fn spawn_persist_app_state(state: &AppState) {
    state.persist.request(state);
}

/// Let readers start consuming before the remaining replay is scanned.
/// Two direct capture chunks fit one turn. No extra wait for a full batch.
const MEMORY_REPLAY_STEP_KEYS: usize = 512;
/// Slow-client close: bounded drain per session turn (count, bytes and time).
const SLOW_CLOSE_DRAIN_FRAMES: usize = 256;
const SLOW_CLOSE_DRAIN_BYTES: usize = 256 * 1024;
const SLOW_CLOSE_DRAIN_TIME: Duration = Duration::from_millis(2);
/// Critical bandwidth reserved while draining before a slow disconnect completes.
const SLOW_CLOSE_CRITICAL_BYTES: usize = 64 * 1024;
/// One inbound turn ends at the first of these limits; the session then writes its replies
/// and looks at its live queues, heartbeat and revocations before it reads more.
const MAX_TURN_OPS: usize = 256;
const MAX_TURN_BYTES: usize = 1024 * 1024;
const MAX_TURN_TIME: Duration = Duration::from_millis(2);
/// SOW size above which a subscribe hands its worker's other tasks to another thread.
const LARGE_SNAPSHOT_ROWS: usize = 10_000;
/// SOW keys a full-scan snapshot reads per topic write-lock hold (~1–2 ms); publishers and
/// other subscribers interleave between steps.
const SNAPSHOT_SCAN_STEP_KEYS: usize = 2_048;

/// Buffered subscribe output (replay frames) written before more is rendered.
const SEND_PENDING_FLUSH_BYTES: usize = 256 * 1024;

fn multi_thread_runtime() -> bool {
    matches!(
        tokio::runtime::Handle::current().runtime_flavor(),
        tokio::runtime::RuntimeFlavor::MultiThread
    )
}

/// Max consecutive same-topic publishes committed under one topic write lock.
pub(crate) const MAX_PUBLISH_RUN: usize = 64;
/// One write-lock hold of a publish run ends at the first of these limits; the rest of the
/// run follows in later holds.
const MAX_HOLD_BYTES: usize = 256 * 1024;

/// Work done by the current inbound turn.
struct Turn {
    started: Instant,
    ops: usize,
    bytes: usize,
}

impl Turn {
    fn start() -> Self {
        Self {
            started: Instant::now(),
            ops: 0,
            bytes: 0,
        }
    }

    fn spent(&self) -> bool {
        self.ops >= MAX_TURN_OPS
            || self.bytes >= MAX_TURN_BYTES
            || self.started.elapsed() >= MAX_TURN_TIME
    }
}

// Remember a contested drain for four submissions. A single empty pickup
// between competing publishers must not immediately grow the next burst.
// The session is the sole writer and uses the hint for this routed topic only.
struct PublishRunBudget {
    limit: usize,
    remaining: u8,
}

impl Default for PublishRunBudget {
    fn default() -> Self {
        Self {
            limit: MAX_PUBLISH_RUN,
            remaining: 0,
        }
    }
}

impl PublishRunBudget {
    fn on_reply(&mut self, contended: bool, preserve: bool) {
        if preserve {
            *self = Self::default();
        } else if contended {
            self.limit = crate::runtime_tuning::busy_run_limit();
            self.remaining = 4;
        } else if self.remaining != 0 {
            self.remaining -= 1;
            if self.remaining == 0 {
                self.limit = MAX_PUBLISH_RUN;
            }
        }
    }
}

#[test]
fn publisher_run_hint_expires_and_never_shortens_strict_or_durable_work() {
    let _guard = crate::runtime_tuning::tuning_env_lock();
    std::env::set_var("VOLTS_BUSY_PUBLISH_RUN", "13");
    let mut hint = PublishRunBudget::default();
    assert_eq!(hint.limit, MAX_PUBLISH_RUN);
    hint.on_reply(true, false);
    for _ in 0..4 {
        assert_eq!(hint.limit, 13);
        hint.on_reply(false, false);
    }
    assert_eq!(hint.limit, MAX_PUBLISH_RUN);
    hint.on_reply(true, false);
    hint.on_reply(true, true);
    assert_eq!(hint.limit, MAX_PUBLISH_RUN);
    std::env::remove_var("VOLTS_BUSY_PUBLISH_RUN");
}

struct PublishJob {
    if_absent: bool,
    rid: String,
    key: String,
    data: Option<Value>,
    delete: bool,
    expected: Option<u64>,
    expiration: Option<Duration>,
    /// When set, do not answer until local `achieved` reaches this level.
    receipt_floor: Option<ReceiptLevel>,
    /// Client producer identity (`producerId`, `producerSeq`) for retry deduplication.
    producer: Option<(String, u64)>,
    /// Size of the frame that carried it.
    bytes: usize,
    trace_token: Option<crate::stage_trace::SampleToken>,
}

/// A write's request id and outcome.
pub(crate) type WriteResult = (String, Result<Ack, VoltsError>);

/// Prepare a queued write without taking an owner route or engine lock.
fn prepare_publish_job(job: PublishJob) -> QueuedWrite {
    let write = PreparedWrite::publish(job.key, job.data, job.delete, job.expected, job.expiration);
    let write = write.map(|mut write| {
        write.if_absent = job.if_absent;
        write
    });
    QueuedWrite {
        rid: job.rid,
        write,
        receipt_floor: job.receipt_floor,
        producer: job.producer,
        bytes: job.bytes,
        trace_token: job.trace_token,
    }
}

/// An admitted write waiting for its run to be committed.
#[derive(Debug)]
pub(crate) struct QueuedWrite {
    pub(crate) rid: String,
    pub(crate) write: Result<PreparedWrite, VoltsError>,
    pub(crate) receipt_floor: Option<ReceiptLevel>,
    pub(crate) producer: Option<(String, u64)>,
    pub(crate) bytes: usize,
    pub(crate) trace_token: Option<crate::stage_trace::SampleToken>,
}

/// Run buffer slot; consumed during commit with [`Option::take`] (no placeholder allocation).
pub(crate) type QueuedWriteSlot = Option<QueuedWrite>;

fn commit_hold_write_cap() -> usize {
    if crate::runtime_tuning::bounded_commit_runs() {
        topic_owner_turn_max_items()
    } else {
        usize::MAX
    }
}

fn commit_hold_byte_cap() -> usize {
    if crate::runtime_tuning::bounded_commit_runs() {
        topic_owner_turn_max_bytes()
    } else {
        MAX_HOLD_BYTES
    }
}

/// One publisher run inside a coalesced owner hold (issue F17.3 / W1).
pub(crate) struct CoalescedCommitRun<'a> {
    pub writes: &'a mut Vec<QueuedWriteSlot>,
    pub results: &'a mut Vec<WriteResult>,
    pub retired: &'a mut crate::engine::RetiredValues,
    /// Index of the next unconsumed write; the `writes` vec stays stationary across holds.
    pub head: &'a mut usize,
}

/// Whether a commit run still has queued writes to process.
pub(crate) fn run_writes_remaining(writes: &[QueuedWriteSlot], head: usize) -> bool {
    head < writes.len()
}

fn run_write_pending(writes: &[QueuedWriteSlot], head: usize) -> bool {
    writes.get(head).is_some_and(|slot| slot.is_some())
}

/// Clear a fully consumed run buffer for capacity reuse.
pub(crate) fn recycle_completed_run_writes(writes: &mut Vec<QueuedWriteSlot>, head: &mut usize) {
    if *head == writes.len() {
        writes.clear();
        *head = 0;
    }
}

fn take_run_write(run: &mut CoalescedCommitRun<'_>) -> QueuedWrite {
    debug_assert!(run_write_pending(run.writes, *run.head));
    let slot = &mut run.writes[*run.head];
    *run.head += 1;
    match slot.take() {
        Some(w) => w,
        None => QueuedWrite {
            rid: String::new(),
            write: Err(VoltsError::coded(
                ErrorCode::InvalidFrame,
                "queued write slot consumed",
                false,
            )),
            receipt_floor: None,
            producer: None,
            bytes: 0,
            trace_token: None,
        },
    }
}

/// Scratch reused across coalesced holds on the topic owner (issue F17.3 / W1 §5.4).
#[derive(Default)]
pub(crate) struct CommitHoldScratch {
    hold_starts: Vec<usize>,
    hold_tokens: Vec<Option<crate::stage_trace::SampleToken>>,
}

fn shrink_commit_hold_scratch(scratch: &mut CommitHoldScratch, run_count: usize) {
    let token_cap = commit_hold_write_cap()
        .min(topic_owner_turn_max_items())
        .max(1);
    if scratch.hold_starts.capacity() > run_count.max(1) {
        scratch.hold_starts.shrink_to(run_count.max(1));
    }
    if scratch.hold_tokens.capacity() > token_cap {
        scratch.hold_tokens.shrink_to(token_cap);
    }
}

/// One engine write-lock hold across compatible publisher runs (issue F17.3 / W1).
pub(crate) async fn commit_coalesced_one_hold(
    engine: &SharedEngine,
    runs: &mut [CoalescedCommitRun<'_>],
    replied: &mut [bool],
    scratch: &mut CommitHoldScratch,
) -> (bool, Vec<usize>) {
    commit_hold(engine, runs, replied, scratch, true).await
}

async fn commit_hold(
    engine: &SharedEngine,
    runs: &mut [CoalescedCommitRun<'_>],
    replied: &mut [bool],
    scratch: &mut CommitHoldScratch,
    collect_completed: bool,
) -> (bool, Vec<usize>) {
    assert_eq!(runs.len(), replied.len());
    let stage_trace = crate::stage_trace::recording_global();
    let hold_byte_cap = commit_hold_byte_cap();
    let hold_write_cap = commit_hold_write_cap();
    if !runs.iter().any(|r| run_write_pending(r.writes, *r.head)) {
        return (false, Vec::new());
    }
    // The one-run path needs one index and never consumes a completion list.
    // Keep that index in the future instead of allocating two Vecs per run.
    let single;
    let hold_starts: &[usize] = if runs.len() == 1 {
        single = [runs[0].results.len()];
        &single
    } else {
        scratch.hold_starts.clear();
        scratch
            .hold_starts
            .extend(runs.iter().map(|r| r.results.len()));
        &scratch.hold_starts
    };
    scratch.hold_tokens.clear();
    let mut bytes = 0usize;
    let mut writes_in_hold = 0usize;
    let mut eng = engine.write().await;
    let topic_name = stage_trace.map(|_| eng.topic_name.clone());
    let started = Instant::now();
    let lane = eng.durable_lane().cloned();
    let durable = lane.is_some();
    eng.begin_wal_batch();
    let apply_start = std::time::Instant::now();
    'hold: {
        let mut owner = eng.owner_delivery();
        for run in runs.iter_mut() {
            while run_write_pending(run.writes, *run.head) {
                let w = take_run_write(run);
                if let (Some(hub), Some(token)) = (stage_trace, w.trace_token) {
                    crate::stage_trace::mark_topic_lock_held(hub, token);
                }
                if stage_trace.is_some() {
                    scratch.hold_tokens.push(w.trace_token);
                }
                let producer = w.producer.as_ref().map(|(id, seq)| (id.as_str(), *seq));
                let QueuedWrite {
                    rid,
                    write,
                    bytes: write_bytes,
                    ..
                } = w;
                run.results.push((
                    rid,
                    write.and_then(|prep| owner.write_queued(prep, producer, run.retired)),
                ));
                bytes += write_bytes;
                writes_in_hold += 1;
                if bytes >= hold_byte_cap
                    || writes_in_hold >= hold_write_cap
                    || started.elapsed() >= topic_commit_hold_time()
                    || owner.wal_sync_behind()
                {
                    break 'hold;
                }
            }
        }
    }
    if volts_instrument::pipeline_recording_enabled() {
        record_stage_instant(PublishPipelineStage::Apply, apply_start);
    }
    let behind = eng.wal_sync_behind();
    let wal_start = std::time::Instant::now();
    let install = eng.end_wal_batch();
    drop(eng);
    let wal_receipt: Result<Option<volts_storage::journal::WalReceiptProgress>, VoltsError> =
        match install {
            None => Ok(None),
            Some(handle) => Engine::finish_wal_install(handle).await.inspect_err(|e| {
                for (run, hold_start) in runs.iter_mut().zip(hold_starts) {
                    for (_, r) in run.results[*hold_start..]
                        .iter_mut()
                        .filter(|(_, r)| r.is_ok())
                    {
                        *r = Err(e.clone());
                    }
                }
            }),
        };
    let wal_receipt = wal_receipt.unwrap_or_default();
    if volts_instrument::pipeline_recording_enabled() {
        record_stage_instant(PublishPipelineStage::WalWrite, wal_start);
    }
    if let (Some(hub), Some(topic_name)) = (stage_trace, topic_name) {
        let mut tokens = scratch.hold_tokens.iter();
        for (run, hold_start) in runs.iter().zip(hold_starts) {
            for (_, result) in &run.results[*hold_start..] {
                if let Some(token) = tokens.next().and_then(|t| *t) {
                    crate::stage_trace::mark_wal_complete(hub, token);
                    if let Ok(ack) = result {
                        if let Some(offset) = ack.applied_offset() {
                            crate::stage_trace::bind_committed_offset(
                                hub,
                                token,
                                &topic_name,
                                offset,
                            );
                        }
                    }
                }
            }
        }
    }
    let sync_start = std::time::Instant::now();
    if volts_instrument::pipeline_recording_enabled() {
        record_stage_instant(PublishPipelineStage::LockRelease, sync_start);
    }
    if let (Some(lane_ref), Some(progress)) = (lane.as_ref(), wal_receipt.as_ref()) {
        let mut classifier =
            crate::durable_lane::HoldReceiptClassifier::new(lane_ref, progress.clone());
        for (run, hold_start) in runs.iter_mut().zip(hold_starts) {
            for ack in run.results[*hold_start..]
                .iter_mut()
                .filter_map(|(_, r)| r.as_mut().ok())
            {
                if let Some(offset) = ack.applied_offset() {
                    ack.achieved = classifier.classify(offset);
                }
            }
        }
    } else if let Some(lane_ref) = lane.as_ref() {
        let journal = lane_ref.wal_sync_stats();
        for (run, hold_start) in runs.iter_mut().zip(hold_starts) {
            for ack in run.results[*hold_start..]
                .iter_mut()
                .filter_map(|(_, r)| r.as_mut().ok())
            {
                if let Some(offset) = ack.applied_offset() {
                    ack.achieved = ReceiptLevel::for_wal_offset(&journal, offset);
                }
            }
        }
    }
    if let Some(lane) = lane.filter(|_| behind) {
        let required = std::time::Instant::now();
        lane.sync_room().await;
        if volts_instrument::pipeline_recording_enabled() {
            record_stage_instant(PublishPipelineStage::RequiredSync, required);
        }
    }
    let mut completed = Vec::new();
    for (i, run) in runs.iter_mut().enumerate() {
        if !run_writes_remaining(run.writes, *run.head) && !replied[i] {
            recycle_completed_run_writes(run.writes, run.head);
            replied[i] = true;
            if collect_completed {
                completed.push(i);
            }
        }
    }
    shrink_commit_hold_scratch(scratch, runs.len());
    (durable, completed)
}

/// Commit one or more publisher runs in FIFO order, coalescing into shared holds when caps allow.
pub(crate) async fn commit_coalesced_runs(
    engine: &SharedEngine,
    runs: &mut [CoalescedCommitRun<'_>],
    replied: &mut [bool],
) -> bool {
    let mut durable = false;
    let mut scratch = CommitHoldScratch::default();
    while runs.iter().any(|r| run_writes_remaining(r.writes, *r.head)) {
        let (d, _) = commit_hold(engine, runs, replied, &mut scratch, false).await;
        durable = d;
    }
    for run in runs.iter_mut() {
        recycle_completed_run_writes(run.writes, run.head);
    }
    durable
}

/// Commit `writes` in order, appending their outcomes, and return whether the topic is
/// journaled. The topic is released, and other writers and readers let in, whenever one hold
/// reaches [`MAX_HOLD_BYTES`] or [`topic_commit_hold_time`]. The journal write that ends a hold covers
/// that hold's commits only.
#[cfg(test)]
pub(crate) async fn commit_run(
    engine: &SharedEngine,
    writes: &mut Vec<QueuedWriteSlot>,
    results: &mut Vec<WriteResult>,
) -> bool {
    commit_run_for_reply(engine, writes, results, &mut Default::default()).await
}

pub(crate) async fn commit_run_for_reply(
    engine: &SharedEngine,
    writes: &mut Vec<QueuedWriteSlot>,
    results: &mut Vec<WriteResult>,
    retired: &mut crate::engine::RetiredValues,
) -> bool {
    let mut head = 0usize;
    let mut replied = [false];
    let mut slot = [CoalescedCommitRun {
        retired,
        writes,
        results,
        head: &mut head,
    }];
    let durable = commit_coalesced_runs(engine, &mut slot, &mut replied).await;
    recycle_completed_run_writes(writes, &mut head);
    durable
}

/// Both `producerId` and `producerSeq`, or neither; `Err` for half an identity.
fn producer_identity(
    id: Option<String>,
    seq: Option<u64>,
) -> Result<Option<(String, u64)>, &'static str> {
    match (id, seq) {
        (None, None) => Ok(None),
        (Some(id), Some(seq)) if !id.is_empty() && seq > 0 => Ok(Some((id, seq))),
        _ => Err("producerId and producerSeq (>= 1) must be sent together"),
    }
}

#[derive(PartialEq, Eq)]
enum Flow {
    Continue,
    Close,
}

pub(crate) mod dx;
#[cfg(feature = "native-codecs")]
mod native;
#[cfg(test)]
mod track_a_tests;

/// One owner of the WebSocket and of all subscription IDs on that socket.
///
/// A bookmark read may reserve an ID in `preparing_sids` before registration.
/// Once registered, a scan in `catching_up` holds live changes at the engine.
/// Other subscriptions on this session continue to make progress meanwhile.
struct Session {
    #[cfg(feature = "native-codecs")]
    native: Box<native::Connection>,
    state: AppState,
    ws: WsStream,
    out: WsOut,
    /// A socket write failed; the session ends.
    broken: bool,
    session_id: String,
    active: bool,
    hello_deadline: Instant,
    /// Live frames of protected topics (orders, executions, control): written ahead of
    /// `delivery_tx`, so a quote burst never delays them.
    critical_tx: tokio::sync::mpsc::Sender<OutFrame>,
    delivery_tx: tokio::sync::mpsc::Sender<OutFrame>,
    my_sids: HashSet<String>,
    viewport_subs: HashSet<String>,
    sid_topics: HashMap<String, String>,
    /// Subscriptions that use the session critical wire lane for marked priority frames.
    sid_priority_wire: HashSet<String>,
    engines: HashMap<String, SharedEngine>,
    topic_intern: HashSet<Arc<str>>,
    run_topic: Option<Arc<str>>,
    run_results: Vec<WriteResult>,
    // Feedback for the most recently routed topic, never an admission credit.
    run_budget: PublishRunBudget,
    run: Vec<QueuedWriteSlot>,
    pipeline: PipelineSample,
    trace_conn_id: u64,
    trace_publish_ord: u64,
    slow_kick: Arc<SlowClientKick>,
    /// Who authenticated in `HELLO` (`None`: anonymous, while auth is off).
    cred: Option<Credential>,
    auth_slot: Arc<SessionAuth>,
    /// Auth revision when the session authenticated.
    hello_revision: u64,
    /// Denials already audited (`action:topic`), so a retry loop does not flood the log.
    audited_denials: HashSet<String>,
    grant_cache: PositiveGrantCache,
    publish_hot: Option<PublishHotCache>,
    /// `HELLO` capability `strict_receipt`: per-write `receipt` floors are enforced.
    strict_receipt: bool,
    /// Installed strict durable runs awaiting WAL sync before ACK emission.
    strict_pending: crate::strict_receipt::StrictReceiptQueue,
    delivery_rx: DeliveryRx,
    turn: Turn,
    /// Bookmark subscriptions reading the WAL; they register once it is read.
    preparing: tokio::task::JoinSet<(Subscribe, Result<Option<Replay>, VoltsError>)>,
    preparing_sids: HashSet<String>,
    /// Registered subscriptions whose snapshot or replay is still being sent, one step per
    /// turn in rotation.
    catching_up: VecDeque<CatchUp>,
    slow_close: Option<SlowClose>,
    /// Cached HEARTBEAT frame bytes (R08).
    heartbeat_frame: Option<OutFrame>,
    /// Optional batched normal-lane handoff (one FIFO per socket when eligible).
    batch_handoff: Option<SessionBatchHandoff>,
    /// Negotiated application APIs. Boxed so a default `flux.json.v1` session
    /// does not carry the extension tables inline.
    dx: Box<dx::Extensions>,
    /// Ordinal overlay for the current serial publish run. Boxed so a default
    /// session does not carry the ring inline.
    publish_stage: Box<crate::publish_stage::SessionPublishStage>,
}

/// Batched delivery on the session's normal lane while exactly one eligible subscription is active.
struct SessionBatchHandoff {
    lane: Arc<WireQueueLane>,
    /// Live updates are routed through [`Self::lane`] (after snapshot fence promotion).
    promoted: bool,
}

/// Bounded drain of live frames after a slow-client kick.
struct SlowClose {
    kicked: Vec<Kicked>,
}

/// A validated `SUBSCRIBE`.
struct Subscribe {
    rid: String,
    sid: String,
    topic: String,
    engine: SharedEngine,
    filter: Filter,
    opts: SubscribeOptions,
    protected: bool,
}

/// What a bookmark subscription replays, resolved off the session.
struct Replay {
    bookmark: Bookmark,
    /// The part only the WAL still holds.
    wal: Option<ReplayCursor>,
    permit: tokio::sync::OwnedSemaphorePermit,
}

struct CatchUp {
    rid: String,
    sid: String,
    topic: String,
    engine: SharedEngine,
    scan: SnapshotScan,
    /// The WAL page being read for the next step.
    page: Option<tokio::task::JoinHandle<Result<ReplayCursor, VoltsError>>>,
    failed: Option<VoltsError>,
    /// Held until the replay is sent.
    _permit: Option<tokio::sync::OwnedSemaphorePermit>,
    started: Instant,
    held: Duration,
    frames: u64,
}

impl CatchUp {
    /// Whether the next step can run, taking in the page it was waiting for.
    fn poll_ready(&mut self, cx: &mut std::task::Context<'_>) -> bool {
        let Some(page) = &mut self.page else {
            return true;
        };
        let std::task::Poll::Ready(done) = page.poll_unpin(cx) else {
            return false;
        };
        self.page = None;
        match replay_page_read(done) {
            Ok(cursor) => self.scan.resume(cursor),
            Err(e) => self.failed = Some(e),
        }
        true
    }
}

/// Bring the next subscription that can take a step to the front. Never completes while
/// every one of them waits for a page.
async fn next_catch_up(queue: &mut VecDeque<CatchUp>) {
    std::future::poll_fn(|cx| match queue.iter_mut().position(|c| c.poll_ready(cx)) {
        Some(i) => {
            queue.rotate_left(i);
            std::task::Poll::Ready(())
        }
        None => std::task::Poll::Pending,
    })
    .await
}

fn trace_conn_id(session_id: &str) -> u64 {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    let mut hasher = DefaultHasher::new();
    session_id.hash(&mut hasher);
    hasher.finish()
}

fn heartbeat_jitter(session_id: &str) -> Duration {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    session_id.hash(&mut hasher);
    Duration::from_millis(hasher.finish() % 500)
}

pub(crate) async fn handle_socket(ws: WsStream, state: AppState, _protocol: Option<&'static str>) {
    let queue_cap = state.delivery_queue_capacity;
    let (delivery_tx, normal_rx) = tokio::sync::mpsc::channel::<OutFrame>(queue_cap);
    let (critical_tx, critical_rx) = tokio::sync::mpsc::channel::<OutFrame>(queue_cap);
    let delivery_rx = DeliveryRx {
        critical: critical_rx,
        normal: normal_rx,
        batch: WireQueueBatchRx::default(),
        pending_critical: None,
        pending_normal: None,
    };
    let session_id = format!("sess-{}", Uuid::new_v4());
    let trace_conn_id = trace_conn_id(&session_id);
    let (auth_slot, mut auth_rx) = state.auth.register(&session_id);
    let hello_timeout = state.hello_timeout;
    let tls = state.tls.is_some();
    let write_vectored = socket_write_vectored(ws.get_ref());
    let egress_plan = EgressWritePlan::for_session(tls, write_vectored);
    let mut s = Session {
        #[cfg(feature = "native-codecs")]
        native: Box::new(native::Connection::new(_protocol)),
        state,
        ws,
        out: WsOut::with_plan(egress_plan),
        broken: false,
        session_id,
        active: false,
        hello_deadline: Instant::now() + hello_timeout,
        critical_tx,
        delivery_tx,
        my_sids: HashSet::new(),
        viewport_subs: HashSet::new(),
        sid_topics: HashMap::new(),
        sid_priority_wire: HashSet::new(),
        engines: HashMap::new(),
        topic_intern: HashSet::new(),
        run_topic: None,
        run_results: Vec::new(),
        run_budget: PublishRunBudget::default(),
        run: Vec::new(),
        pipeline: PipelineSample::inactive(),
        trace_conn_id,
        trace_publish_ord: 0,
        slow_kick: Arc::new(SlowClientKick::default()),
        cred: None,
        auth_slot,
        hello_revision: 0,
        audited_denials: HashSet::new(),
        grant_cache: PositiveGrantCache::default(),
        publish_hot: None,
        strict_receipt: false,
        strict_pending: crate::strict_receipt::StrictReceiptQueue::new(),
        delivery_rx,
        turn: Turn::start(),
        preparing: tokio::task::JoinSet::new(),
        preparing_sids: HashSet::new(),
        catching_up: VecDeque::new(),
        slow_close: None,
        heartbeat_frame: None,
        batch_handoff: None,
        dx: Box::new(dx::Extensions::default()),
        publish_stage: Box::new(crate::publish_stage::SessionPublishStage::default()),
    };
    #[cfg(feature = "native-codecs")]
    let native_wake = s.native.wake.clone();
    #[cfg(feature = "native-codecs")]
    let wait_native = || native_wake.notified();
    #[cfg(not(feature = "native-codecs"))]
    let wait_native = std::future::pending::<()>;
    let slow_kick = s.slow_kick.clone();

    let heartbeat_period = Duration::from_secs(2);
    let heartbeat_start = Instant::now() + heartbeat_jitter(&s.session_id);
    let mut heartbeat = tokio::time::interval_at(heartbeat_start, heartbeat_period);
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut fenced = s.state.replication.subscribe_fence();

    loop {
        let dx_wait = s.dx.needs_wait();
        if (s.strict_receipt || s.strict_pending.has_pending()) && !dx_wait {
            tokio::select! {
                _ = tokio::time::sleep_until(s.hello_deadline), if !s.active => {
                    s.state.counters.auth.hello_timeouts.fetch_add(1, Ordering::Relaxed);
                    let err = json!({"op":"ERROR","code":"HELLO_TIMEOUT","retryable":true,
                        "message":"no HELLO before the handshake deadline"});
                    s.feed_value(&err).await;
                    s.close(1008).await;
                    break;
                }
                changed = fenced.changed() => {
                    if changed.is_err() || !*fenced.borrow() {
                        continue;
                    }
                    // A newer leader took over: send clients there instead of serving stale state.
                    s.flush_publish_barrier().await;
                    if let Some(err) = s.state.replication.write_rejection("0") {
                        s.feed_value(&err).await;
                    }
                    s.close(1000).await;
                    break;
                }
                changed = auth_rx.changed() => {
                    if changed.is_err() {
                        continue;
                    }
                    let revision = *auth_rx.borrow_and_update();
                    if s.enforce_auth(revision).await == Flow::Close {
                        break;
                    }
                }
                _ = wait_native() => {
                    #[cfg(feature = "native-codecs")]
                    s.native_delivery().await;
                }
                _ = slow_kick.notify.notified() => {
                    s.begin_slow_close(slow_kick.take()).await;
                }
                _ = heartbeat.tick(), if s.active => {
                    if s.heartbeat_frame.is_none() {
                        let hb = json!({"op":"HEARTBEAT","sessionId": s.session_id, "generation": s.state.generation});
                        s.heartbeat_frame = Some(OutFrame::from_value(&hb));
                    }
                    if let Some(ref hb) = s.heartbeat_frame {
                        s.out.push(hb.clone());
                        s.flush().await;
                    }
                }
                frame = s.delivery_rx.recv(), if s.slow_close.is_none() => {
                    let Some(frame) = frame else { break };
                    if !s.active { continue; }
                    s.deliver(frame).await;
                }
                Some(done) = s.preparing.join_next(), if !s.preparing.is_empty() => {
                    s.prepared(done).await;
                    s.flush().await;
                }
                () = next_catch_up(&mut s.catching_up), if !s.catching_up.is_empty() => {
                    s.catch_up_step().await;
                    s.deliver_critical().await;
                    tokio::task::yield_now().await;
                    if let Some(msg) = s.ws.next().now_or_never() {
                        if s.inbound_turn(msg).await == Flow::Close {
                            break;
                        }
                    }
                }
                () = s.strict_pending.wait_for_head(), if s.strict_pending.has_pending() => {
                    // Only the ready FIFO prefix can leave the session. Flush it
                    // here even if the client sends no more requests.
                    while matches!(
                        s.strict_pending.peek_front_status(),
                        Some(crate::strict_receipt::StrictRunStatus::Ready
                            | crate::strict_receipt::StrictRunStatus::TimedOut)
                    ) {
                        s.advance_strict_pending_head().await;
                    }
                    s.flush_ready_replies().await;
                }
                msg = s.ws.next(), if !s.strict_pending.is_full() => {
                    if s.inbound_turn(msg).await == Flow::Close {
                        break;
                    }
                }
            }
        } else if s.strict_receipt || s.strict_pending.has_pending() {
            let expiry = s.dx.page_timeout();
            tokio::select! {
                _ = tokio::time::sleep_until(s.hello_deadline), if !s.active => {
                    s.state.counters.auth.hello_timeouts.fetch_add(1, Ordering::Relaxed);
                    let err = json!({"op":"ERROR","code":"HELLO_TIMEOUT","retryable":true,
                        "message":"no HELLO before the handshake deadline"});
                    s.feed_value(&err).await;
                    s.close(1008).await;
                    break;
                }
                changed = fenced.changed() => {
                    if changed.is_err() || !*fenced.borrow() {
                        continue;
                    }
                    // A newer leader took over: send clients there instead of serving stale state.
                    s.flush_publish_barrier().await;
                    if let Some(err) = s.state.replication.write_rejection("0") {
                        s.feed_value(&err).await;
                    }
                    s.close(1000).await;
                    break;
                }
                changed = auth_rx.changed() => {
                    if changed.is_err() {
                        continue;
                    }
                    let revision = *auth_rx.borrow_and_update();
                    if s.enforce_auth(revision).await == Flow::Close {
                        break;
                    }
                }
                _ = wait_native() => {
                    #[cfg(feature = "native-codecs")]
                    s.native_delivery().await;
                }
                _ = slow_kick.notify.notified() => {
                    s.begin_slow_close(slow_kick.take()).await;
                }
                _ = heartbeat.tick(), if s.active => {
                    if s.heartbeat_frame.is_none() {
                        let hb = json!({"op":"HEARTBEAT","sessionId": s.session_id, "generation": s.state.generation});
                        s.heartbeat_frame = Some(OutFrame::from_value(&hb));
                    }
                    if let Some(ref hb) = s.heartbeat_frame {
                        s.out.push(hb.clone());
                        s.flush().await;
                    }
                }
                frame = s.delivery_rx.recv(), if s.slow_close.is_none() => {
                    let Some(frame) = frame else { break };
                    if !s.active { continue; }
                    s.deliver(frame).await;
                }
                Some(event) = s.dx.rpc.receive(), if s.dx.rpc_enabled => {
                    s.dx_rpc_event(event).await;
                    s.flush().await;
                }
                Some(batch) = s.dx.live.receive(), if !s.dx.live.handles.is_empty() => {
                    s.dx_deliver(batch).await;
                    s.flush().await;
                }
                () = expiry => s.dx.prune(),
                Some(done) = s.dx.jobs.join_next_with_id(), if !s.dx.jobs.is_empty() => {
                    s.dx_finish(done).await;
                    s.flush().await;
                }
                Some(done) = s.preparing.join_next(), if !s.preparing.is_empty() => {
                    s.prepared(done).await;
                    s.flush().await;
                }
                () = next_catch_up(&mut s.catching_up), if !s.catching_up.is_empty() => {
                    s.catch_up_step().await;
                    s.deliver_critical().await;
                    tokio::task::yield_now().await;
                    if let Some(msg) = s.ws.next().now_or_never() {
                        if s.inbound_turn(msg).await == Flow::Close {
                            break;
                        }
                    }
                }
                () = s.strict_pending.wait_for_head(), if s.strict_pending.has_pending() => {
                    // Only the ready FIFO prefix can leave the session. Flush it
                    // here even if the client sends no more requests.
                    while matches!(
                        s.strict_pending.peek_front_status(),
                        Some(crate::strict_receipt::StrictRunStatus::Ready
                            | crate::strict_receipt::StrictRunStatus::TimedOut)
                    ) {
                        s.advance_strict_pending_head().await;
                    }
                    s.flush_ready_replies().await;
                }
                msg = s.ws.next(), if !s.strict_pending.is_full() => {
                    if s.inbound_turn(msg).await == Flow::Close {
                        break;
                    }
                }
            }
        } else if !dx_wait {
            tokio::select! {
                _ = tokio::time::sleep_until(s.hello_deadline), if !s.active => {
                    s.state.counters.auth.hello_timeouts.fetch_add(1, Ordering::Relaxed);
                    let err = json!({"op":"ERROR","code":"HELLO_TIMEOUT","retryable":true,
                        "message":"no HELLO before the handshake deadline"});
                    s.feed_value(&err).await;
                    s.close(1008).await;
                    break;
                }
                changed = fenced.changed() => {
                    if changed.is_err() || !*fenced.borrow() {
                        continue;
                    }
                    s.flush_publishes().await;
                    if let Some(err) = s.state.replication.write_rejection("0") {
                        s.feed_value(&err).await;
                    }
                    s.close(1000).await;
                    break;
                }
                changed = auth_rx.changed() => {
                    if changed.is_err() {
                        continue;
                    }
                    let revision = *auth_rx.borrow_and_update();
                    if s.enforce_auth(revision).await == Flow::Close {
                        break;
                    }
                }
                _ = wait_native() => {
                    #[cfg(feature = "native-codecs")]
                    s.native_delivery().await;
                }
                _ = slow_kick.notify.notified() => {
                    s.begin_slow_close(slow_kick.take()).await;
                }
                _ = heartbeat.tick(), if s.active => {
                    if s.heartbeat_frame.is_none() {
                        let hb = json!({"op":"HEARTBEAT","sessionId": s.session_id, "generation": s.state.generation});
                        s.heartbeat_frame = Some(OutFrame::from_value(&hb));
                    }
                    if let Some(ref hb) = s.heartbeat_frame {
                        s.out.push(hb.clone());
                        s.flush().await;
                    }
                }
                frame = s.delivery_rx.recv(), if s.slow_close.is_none() => {
                    let Some(frame) = frame else { break };
                    if !s.active { continue; }
                    s.deliver(frame).await;
                }
                Some(done) = s.preparing.join_next(), if !s.preparing.is_empty() => {
                    s.prepared(done).await;
                    s.flush().await;
                }
                () = next_catch_up(&mut s.catching_up), if !s.catching_up.is_empty() => {
                    s.catch_up_step().await;
                    s.deliver_critical().await;
                    tokio::task::yield_now().await;
                    // This branch is ready most of the time: requests get their turn between its
                    // steps.
                    if let Some(msg) = s.ws.next().now_or_never() {
                        if s.inbound_turn(msg).await == Flow::Close {
                            break;
                        }
                    }
                }
                msg = s.ws.next() => {
                    if s.inbound_turn(msg).await == Flow::Close {
                        break;
                    }
                }
            }
        } else {
            let expiry = s.dx.page_timeout();
            tokio::select! {
                _ = tokio::time::sleep_until(s.hello_deadline), if !s.active => {
                    s.state.counters.auth.hello_timeouts.fetch_add(1, Ordering::Relaxed);
                    let err = json!({"op":"ERROR","code":"HELLO_TIMEOUT","retryable":true,
                        "message":"no HELLO before the handshake deadline"});
                    s.feed_value(&err).await;
                    s.close(1008).await;
                    break;
                }
                changed = fenced.changed() => {
                    if changed.is_err() || !*fenced.borrow() {
                        continue;
                    }
                    s.flush_publishes().await;
                    if let Some(err) = s.state.replication.write_rejection("0") {
                        s.feed_value(&err).await;
                    }
                    s.close(1000).await;
                    break;
                }
                changed = auth_rx.changed() => {
                    if changed.is_err() {
                        continue;
                    }
                    let revision = *auth_rx.borrow_and_update();
                    if s.enforce_auth(revision).await == Flow::Close {
                        break;
                    }
                }
                _ = wait_native() => {
                    #[cfg(feature = "native-codecs")]
                    s.native_delivery().await;
                }
                _ = slow_kick.notify.notified() => {
                    s.begin_slow_close(slow_kick.take()).await;
                }
                _ = heartbeat.tick(), if s.active => {
                    if s.heartbeat_frame.is_none() {
                        let hb = json!({"op":"HEARTBEAT","sessionId": s.session_id, "generation": s.state.generation});
                        s.heartbeat_frame = Some(OutFrame::from_value(&hb));
                    }
                    if let Some(ref hb) = s.heartbeat_frame {
                        s.out.push(hb.clone());
                        s.flush().await;
                    }
                }
                frame = s.delivery_rx.recv(), if s.slow_close.is_none() => {
                    let Some(frame) = frame else { break };
                    if !s.active { continue; }
                    s.deliver(frame).await;
                }
                Some(event) = s.dx.rpc.receive(), if s.dx.rpc_enabled => {
                    s.dx_rpc_event(event).await;
                    s.flush().await;
                }
                Some(batch) = s.dx.live.receive(), if !s.dx.live.handles.is_empty() => {
                    s.dx_deliver(batch).await;
                    s.flush().await;
                }
                () = expiry => s.dx.prune(),
                Some(done) = s.dx.jobs.join_next_with_id(), if !s.dx.jobs.is_empty() => {
                    s.dx_finish(done).await;
                    s.flush().await;
                }
                Some(done) = s.preparing.join_next(), if !s.preparing.is_empty() => {
                    s.prepared(done).await;
                    s.flush().await;
                }
                () = next_catch_up(&mut s.catching_up), if !s.catching_up.is_empty() => {
                    s.catch_up_step().await;
                    s.deliver_critical().await;
                    tokio::task::yield_now().await;
                    // This branch is ready most of the time: requests get their turn between its
                    // steps.
                    if let Some(msg) = s.ws.next().now_or_never() {
                        if s.inbound_turn(msg).await == Flow::Close {
                            break;
                        }
                    }
                }
                msg = s.ws.next() => {
                    if s.inbound_turn(msg).await == Flow::Close {
                        break;
                    }
                }
            }
        }
        if s.broken {
            break;
        }
        if let Flow::Close = s.advance_slow_close().await {
            break;
        }
    }

    cleanup_connection_subscriptions(&s.state, &s.my_sids, &s.sid_topics).await;
    for sub in s.viewport_subs.drain() {
        global_registry().unsubscribe(&sub);
    }
    s.state.auth.unregister(&s.session_id);
}

/// A session's two live-frame queues; protected-topic frames are always taken first.
struct DeliveryRx {
    critical: tokio::sync::mpsc::Receiver<OutFrame>,
    normal: tokio::sync::mpsc::Receiver<OutFrame>,
    batch: WireQueueBatchRx,
    /// Frame received but deferred because the drain slice byte budget was exhausted.
    pending_critical: Option<OutFrame>,
    pending_normal: Option<OutFrame>,
}

#[derive(Clone, Copy)]
struct DrainBudget {
    max_frames: usize,
    max_bytes: usize,
    critical_reserve: usize,
}

struct DrainSlice {
    frames: usize,
    bytes: usize,
    critical_bytes: usize,
}

impl DeliveryRx {
    fn queued_len(&self) -> usize {
        self.critical.len()
            + self.normal.len()
            + self.batch.queued_len()
            + usize::from(self.pending_critical.is_some())
            + usize::from(self.pending_normal.is_some())
    }

    fn try_recv(&mut self) -> Option<OutFrame> {
        if let Some(frame) = self.pending_critical.take() {
            return Some(frame);
        }
        if let Some(frame) = self.pending_normal.take() {
            return Some(frame);
        }
        if let Ok(frame) = self.critical.try_recv() {
            return Some(frame);
        }
        // Legacy wire path leads the batch lane so snapshot-to-live promotion keeps FIFO order.
        if let Ok(frame) = self.normal.try_recv() {
            return Some(frame);
        }
        self.batch.try_recv()
    }

    fn byte_room(budget: &DrainBudget, slice: &DrainSlice) -> usize {
        if slice.frames == 0 {
            budget.max_bytes
        } else {
            budget.max_bytes.saturating_sub(slice.bytes)
        }
    }

    fn take_next_frame(
        pending: &mut Option<OutFrame>,
        rx: &mut tokio::sync::mpsc::Receiver<OutFrame>,
    ) -> Option<OutFrame> {
        if let Some(frame) = pending.take() {
            return Some(frame);
        }
        rx.try_recv().ok()
    }

    fn defer_or_push(
        pending: &mut Option<OutFrame>,
        frame: OutFrame,
        budget: &DrainBudget,
        slice: &mut DrainSlice,
        out: &mut WsOut,
        critical: bool,
    ) -> bool {
        let len = frame.len();
        let room = Self::byte_room(budget, slice);
        if slice.frames > 0 && len > room {
            return WireQueueBatchRx::defer_if_no_room(pending, frame, false);
        }
        Self::push_drained(out, slice, frame, critical, len);
        true
    }

    fn push_drained(
        out: &mut WsOut,
        slice: &mut DrainSlice,
        frame: OutFrame,
        critical: bool,
        len: usize,
    ) {
        if critical {
            slice.critical_bytes += len;
        }
        slice.bytes += len;
        slice.frames += 1;
        out.push(frame);
    }

    fn drain_queue(
        pending: &mut Option<OutFrame>,
        rx: &mut tokio::sync::mpsc::Receiver<OutFrame>,
        out: &mut WsOut,
        budget: &DrainBudget,
        slice: &mut DrainSlice,
        critical: bool,
    ) {
        while slice.frames < budget.max_frames {
            let Some(frame) = Self::take_next_frame(pending, rx) else {
                break;
            };
            if !Self::defer_or_push(pending, frame, budget, slice, out, critical) {
                break;
            }
        }
    }

    /// Move up to `budget` frames into `out`, critical first with reserved bandwidth.
    fn drain_into(&mut self, out: &mut WsOut, budget: DrainBudget) -> DrainSlice {
        let mut slice = DrainSlice {
            frames: 0,
            bytes: 0,
            critical_bytes: 0,
        };
        Self::drain_queue(
            &mut self.pending_critical,
            &mut self.critical,
            out,
            &budget,
            &mut slice,
            true,
        );
        if self.batch.is_active() {
            Self::drain_queue(
                &mut self.pending_normal,
                &mut self.normal,
                out,
                &budget,
                &mut slice,
                false,
            );
            while slice.frames < budget.max_frames {
                let Some(frame) = WireQueueBatchRx::take_deferred_or_recv(
                    &mut self.pending_normal,
                    &mut self.batch,
                ) else {
                    break;
                };
                if !Self::defer_or_push(
                    &mut self.pending_normal,
                    frame,
                    &budget,
                    &mut slice,
                    out,
                    false,
                ) {
                    break;
                }
            }
        } else {
            Self::drain_queue(
                &mut self.pending_normal,
                &mut self.normal,
                out,
                &budget,
                &mut slice,
                false,
            );
        }
        while slice.critical_bytes < budget.critical_reserve && slice.frames < budget.max_frames {
            let Some(frame) = Self::take_next_frame(&mut self.pending_critical, &mut self.critical)
            else {
                break;
            };
            if !Self::defer_or_push(
                &mut self.pending_critical,
                frame,
                &budget,
                &mut slice,
                out,
                true,
            ) {
                break;
            }
        }
        slice
    }

    /// The next frame, critical first; `None` once both queues are closed.
    async fn recv(&mut self) -> Option<OutFrame> {
        loop {
            if let Some(f) = self.pending_critical.take() {
                return Some(f);
            }
            if let Some(f) = self.pending_normal.take() {
                return Some(f);
            }
            if let Ok(f) = self.critical.try_recv() {
                return Some(f);
            }
            // Keep FIFO with `try_recv`: legacy normal leads the batch lane after promotion.
            if let Ok(f) = self.normal.try_recv() {
                return Some(f);
            }
            if let Some(f) = self.batch.try_recv() {
                return Some(f);
            }
            if self.batch.is_active() {
                let batch = &mut self.batch;
                tokio::select! {
                    biased;
                    Some(f) = self.critical.recv() => return Some(f),
                    Some(f) = self.normal.recv() => return Some(f),
                    item = async {
                        let rx = batch.rx.as_mut().expect("batch active");
                        rx.recv_item(batch.lane.as_deref()).await
                    } => match item {
                        Some(item) => {
                            if let Some(f) = batch.ingest_item(item) {
                                return Some(f);
                            }
                        }
                        None => {
                            batch.rx = None;
                            batch.lane = None;
                        }
                    },
                    else => return None,
                }
            } else {
                tokio::select! {
                    biased;
                    Some(f) = self.critical.recv() => return Some(f),
                    Some(f) = self.normal.recv() => return Some(f),
                    else => return None,
                }
            }
        }
    }
}

fn parse_expiration(v: &Value) -> Option<Duration> {
    let secs = match v {
        Value::Number(n) => n.as_f64()?,
        Value::String(s) => s.trim().parse::<f64>().ok()?,
        _ => return None,
    };
    (secs > 0.0 && secs.is_finite()).then(|| Duration::from_secs_f64(secs))
}

/// Sync-ACK publish batch split into replica-confirmed prefix and the remainder.
pub(crate) struct ReplicaSyncPendingPlan {
    pub ready: Vec<(String, u64, Result<Ack, VoltsError>)>,
    pub wait: Vec<(String, u64, Result<Ack, VoltsError>)>,
    pub max_offset: u64,
}

/// Stable-sort when needed, then drain a confirmed prefix without shifting the tail.
pub(crate) fn partition_replica_sync_pending(
    mut pending_sync: Vec<(String, u64, Result<Ack, VoltsError>)>,
    stream: &crate::ack_stream::AckStream,
    repl: &crate::replication::ReplicationState,
) -> ReplicaSyncPendingPlan {
    if pending_sync.len() > 1 {
        let monotone = pending_sync.windows(2).all(|w| w[0].1 <= w[1].1);
        if !monotone {
            pending_sync.sort_by_key(|(_, offset, _)| *offset);
        }
    }
    let mut iter = pending_sync.into_iter().peekable();
    let mut ready = Vec::new();
    while iter.peek().is_some_and(|(_, off, ok)| {
        ok.is_ok() && repl.any_replica_confirms(stream, *off, ReceiptLevel::Written)
    }) {
        ready.push(iter.next().unwrap());
    }
    let wait: Vec<_> = iter.collect();
    let max_offset = wait
        .iter()
        .filter_map(|(_, off, ok)| ok.is_ok().then_some(*off))
        .max()
        .unwrap_or(0);
    ReplicaSyncPendingPlan {
        ready,
        wait,
        max_offset,
    }
}

impl Session {
    fn parse_strict_receipt_floor(
        &self,
        rid: &str,
        receipt: Option<&str>,
    ) -> Result<Option<ReceiptLevel>, Value> {
        if !self.strict_receipt {
            return Ok(None);
        }
        match receipt.and_then(ReceiptLevel::parse_wire) {
            Some(ReceiptLevel::Durable) => Ok(Some(ReceiptLevel::Durable)),
            _ => Err(self.bad_schema(
                rid,
                "strict_receipt requires receipt:DURABLE on every publish",
            )),
        }
    }

    fn bad_schema(&self, rid: &str, message: &'static str) -> Value {
        json!({"op":"ERROR","rid":rid,"code":"BAD_SCHEMA","retryable":false,"message":message})
    }

    fn session_wire_sink(&self, priority_lane: bool, protected_only: bool) -> SessionWireSink {
        if protected_only {
            SessionWireSink::single(self.critical_tx.clone())
        } else if priority_lane {
            SessionWireSink::with_priority(self.delivery_tx.clone(), self.critical_tx.clone())
        } else {
            SessionWireSink::single(self.delivery_tx.clone())
        }
    }

    fn subscription_needs_priority_wire_sink(opts: &SubscribeOptions, protected: bool) -> bool {
        !protected
            && opts.conflation_scope == ConflationScope::ReplaceableState
            && matches!(opts.delivery, DeliveryMode::LatestOnly { .. })
    }

    fn session_wire_sink_for_sid(&self, sid: &str, protected_only: bool) -> SessionWireSink {
        let priority_lane = !protected_only
            && (self.viewport_subs.contains(sid) || self.sid_priority_wire.contains(sid));
        self.session_wire_sink(priority_lane, protected_only)
    }

    fn batch_sink_eligible(&self, topic: &str) -> bool {
        if !WireQueueLane::session_batch_globally_enabled()
            || is_protected_topic(topic)
            || is_quote_topic(topic)
        {
            return false;
        }
        let Some(batch) = &self.batch_handoff else {
            return false;
        };
        batch.promoted && self.my_sids.is_empty()
    }

    fn session_batch_lane_candidate(
        &self,
        topic: &str,
        wal: &Option<ReplayCursor>,
        opts: &SubscribeOptions,
        protected: bool,
    ) -> bool {
        wal.is_none()
            && opts.bookmark.is_none()
            && !protected
            && !is_quote_topic(topic)
            && !is_protected_topic(topic)
            && !opts.delta
            && opts.select.is_none()
            && matches!(opts.delivery, DeliveryMode::EveryEvent)
            && WireQueueLane::session_batch_globally_enabled()
            && self.my_sids.is_empty()
    }

    fn ensure_batch_handoff(&mut self, queue_cap: usize) {
        if self.batch_handoff.is_some() || !WireQueueLane::session_batch_globally_enabled() {
            return;
        }
        let hold_bytes = crate::subscriber_delivery::DEFAULT_TOPIC_HOLD_BYTES;
        let (lane, rx) = WireQueueLane::pair(queue_cap, hold_bytes);
        self.delivery_rx.batch.rx = Some(rx);
        self.delivery_rx.batch.lane = Some(lane.clone());
        self.batch_handoff = Some(SessionBatchHandoff {
            lane,
            promoted: false,
        });
    }

    async fn drain_normal_delivery_fence(&mut self) {
        while let Ok(frame) = self.delivery_rx.normal.try_recv() {
            self.out.push(frame);
        }
        if !self.out.is_empty() {
            self.flush().await;
        }
    }

    async fn try_promote_batch_subscription(&mut self, sid: &str) {
        if self.batch_handoff.as_ref().is_none_or(|b| b.promoted) {
            return;
        }
        if self.my_sids.len() != 1 || !self.my_sids.contains(sid) {
            return;
        }
        if self.catching_up.iter().any(|c| c.sid == sid) {
            return;
        }
        let topic = match self.sid_topics.get(sid) {
            Some(t) => t.clone(),
            None => return,
        };
        if !WireQueueLane::session_batch_globally_enabled()
            || is_protected_topic(&topic)
            || is_quote_topic(&topic)
        {
            return;
        }
        let Some(eng) = self.state.topics.existing(Some(&topic)) else {
            return;
        };
        let ready = {
            let guard = eng.read().await;
            guard.subscription_batch_promotion_ready(sid)
        };
        if !ready {
            return;
        }
        self.drain_normal_delivery_fence().await;
        let lane = self
            .batch_handoff
            .as_ref()
            .expect("checked batch handoff")
            .lane
            .clone();
        lane.set_session_ring_producer(true);
        {
            let mut guard = eng.write().await;
            guard.replace_delivery_sink(sid, DeliverySink::WireQueue(lane.clone()));
        }
        lane.refill_session_ring();
        if let Some(batch) = &mut self.batch_handoff {
            batch.promoted = true;
        }
    }

    async fn demote_batch_handoff(&mut self) {
        let Some(lane) = self
            .batch_handoff
            .as_ref()
            .filter(|b| b.promoted)
            .map(|b| b.lane.clone())
        else {
            return;
        };
        lane.refill_session_ring();
        if let Some(batch) = &mut self.batch_handoff {
            batch.promoted = false;
        }
        let default_topic = self.state.topics.default_topic().to_string();
        for sid in self.my_sids.iter() {
            let topic = self
                .sid_topics
                .get(sid)
                .cloned()
                .unwrap_or_else(|| default_topic.clone());
            if let Some(eng) = self.state.topics.existing(Some(&topic)) {
                let mut guard = eng.write().await;
                lane.fence_legacy_only();
                guard.replace_delivery_sink(
                    sid,
                    DeliverySink::Wire(self.session_wire_sink_for_sid(sid, false)),
                );
            }
        }
        lane.set_session_ring_producer(false);
        while let Some(frame) = self.delivery_rx.batch.try_recv() {
            self.out.push(frame);
        }
        self.delivery_rx.batch = WireQueueBatchRx::default();
        self.batch_handoff = None;
        self.flush().await;
    }

    /// Apply auth `revision` to this live session: close it if its credential is gone,
    /// otherwise end each subscription it is no longer entitled to (dropping frames
    /// already queued for it), then report the revision as applied.
    async fn enforce_auth(&mut self, revision: u64) -> Flow {
        let hub = self.state.auth.clone();
        if !self.active {
            hub.applied(&self.auth_slot, revision);
            return Flow::Continue;
        }
        #[cfg(feature = "native-codecs")]
        self.invalidate_native(revision).await;
        let principal = self.cred.as_ref().map(|c| c.principal.clone());
        let actor = principal.as_deref().unwrap_or("anonymous").to_string();
        if let Err(denial) = hub.check_session(self.cred.as_ref()) {
            self.flush_publish_barrier().await;
            cleanup_connection_subscriptions(&self.state, &self.my_sids, &self.sid_topics).await;
            for sub in self.viewport_subs.drain() {
                global_registry().unsubscribe(&sub);
            }
            let ended = self.my_sids.len() as u64;
            self.my_sids.clear();
            self.sid_topics.clear();
            self.catching_up.clear();
            while self.delivery_rx.try_recv().is_some() {}
            let counters = &self.state.counters.auth;
            counters.sessions_revoked.fetch_add(1, Ordering::Relaxed);
            counters
                .subscriptions_revoked
                .fetch_add(ended, Ordering::Relaxed);
            hub.audit(
                &actor,
                "auth.session_revoked",
                denial.reason(),
                &json!({"sessionId": self.session_id, "revision": revision,
                    "subscriptionsEnded": ended}),
            );
            hub.applied(&self.auth_slot, revision);
            let err = json!({"op":"ERROR","code":"AUTH_REVOKED","retryable":false,
                "reason":denial.reason(),"message":denial.message(),"revision":revision});
            self.feed_value(&err).await;
            self.close(1008).await;
            return Flow::Close;
        }
        self.purge_read_state(revision).await;
        let default_topic = self.state.topics.default_topic().to_string();
        let mut revoked = Vec::new();
        let checks: Vec<(String, String)> = self
            .my_sids
            .iter()
            .map(|sid| {
                let topic = self
                    .sid_topics
                    .get(sid)
                    .cloned()
                    .unwrap_or_else(|| default_topic.clone());
                (sid.clone(), topic)
            })
            .collect();
        for (sid, topic) in checks {
            let topic_key = self.resolve_topic(&topic);
            if let Err(denial) = self.authorize_entitled(Action::Subscribe, &topic_key) {
                revoked.push((sid, topic, denial));
            }
        }
        if !revoked.is_empty() {
            for (sid, topic, _) in &revoked {
                if let Some(eng) = self.state.topics.existing(Some(topic)) {
                    eng.write().await.abandon_subscription(sid);
                }
                self.my_sids.remove(sid);
                self.sid_topics.remove(sid);
                self.sid_priority_wire.remove(sid);
                self.catching_up.retain(|c| c.sid != *sid);
            }
            let gone: HashSet<&str> = revoked.iter().map(|(sid, _, _)| sid.as_str()).collect();
            while let Some(frame) = self.delivery_rx.try_recv() {
                if !frame.delivery_sid().is_some_and(|sid| gone.contains(sid)) {
                    self.out.push(frame);
                }
            }
            self.state
                .counters
                .auth
                .subscriptions_revoked
                .fetch_add(revoked.len() as u64, Ordering::Relaxed);
            for (sid, topic, denial) in &revoked {
                hub.audit(
                    &actor,
                    "auth.subscription_revoked",
                    denial.reason(),
                    &json!({"sessionId": self.session_id, "sid": sid, "topic": topic,
                        "revision": revision}),
                );
                let err = json!({"op":"ERROR","sid":sid,"code":"AUTH_REVOKED",
                    "retryable":false,"reason":denial.reason(),"message":denial.message(),
                    "topic":topic,"revision":revision});
                self.feed_value(&err).await;
            }
        }
        hub.applied(&self.auth_slot, revision);
        self.flush().await;
        Flow::Continue
    }

    /// The session's shared copy of a topic name, the default topic's when `topic` is empty.
    /// The deprecated `orders` alias resolves to the current default topic.
    fn resolve_topic(&mut self, topic: &str) -> Arc<str> {
        let name = self.state.topics.canonical_topic(Some(topic));
        if let Some(known) = self.topic_intern.get(name) {
            return known.clone();
        }
        let name: Arc<str> = Arc::from(name);
        self.topic_intern.insert(name.clone());
        name
    }

    fn authorize_entitled(&mut self, action: Action, topic: &Arc<str>) -> Result<(), Denial> {
        let hub = self.state.auth.clone();
        if !hub.required() {
            return Ok(());
        }
        let revision = hub.revision();
        self.grant_cache.reset_if_stale(revision);
        if self.grant_cache.contains(action, topic) {
            hub.check_session(self.cred.as_ref())?;
            if hub.revision() == revision {
                return Ok(());
            }
            self.grant_cache.clear_entries();
        }
        if hub.authorize(self.cred.as_ref(), action, topic).is_err() {
            if let Some(alias) = self.state.topics.alias_partner(topic) {
                hub.authorize(self.cred.as_ref(), action, alias)?;
            } else {
                hub.authorize(self.cred.as_ref(), action, topic)?;
            }
        }
        self.grant_cache.insert_positive(action, topic.clone());
        Ok(())
    }

    /// `Some(error frame)` when this session may not perform `action` on `topic` now.
    fn auth_denial(
        &mut self,
        action: Action,
        topic: &str,
        rid: &str,
        sid: Option<&str>,
    ) -> Option<Value> {
        // Raw subscriptions and operator-style readers do not project every
        // delivered image. A scoped reader must use an enforcing command.
        if action == Action::Subscribe && self.visible_fields(topic).is_some() {
            let mut denial =
                json!({"op":"ERROR","rid":rid,"code":"NOT_ENTITLED","retryable":false});
            if let Some(sid) = sid {
                denial["sid"] = json!(sid)
            }
            return Some(denial);
        }
        self.entitlement_error(action, topic, rid, sid)
    }

    fn visible_fields(&self, topic: &str) -> Option<crate::read_fields::Allowed> {
        let topic = self.state.topics.canonical_topic(Some(topic));
        self.state.read_fields.for_topic(self.cred.as_ref(), topic)
    }

    fn entitlement_error(
        &mut self,
        action: Action,
        topic: &str,
        rid: &str,
        sid: Option<&str>,
    ) -> Option<Value> {
        let hub = self.state.auth.clone();
        if !hub.required() {
            return None;
        }
        let topic = self.resolve_topic(topic);
        let denial = self.authorize_entitled(action, &topic).err()?;
        let counters = &self.state.counters.auth;
        match action {
            Action::Write => counters.publish_denied.fetch_add(1, Ordering::Relaxed),
            _ => counters.subscribe_denied.fetch_add(1, Ordering::Relaxed),
        };
        let code = if denial.ends_session() || hub.revision() > self.hello_revision {
            "AUTH_REVOKED"
        } else {
            "NOT_ENTITLED"
        };
        if self.audited_denials.insert(format!("{action:?}:{topic}")) {
            let actor = self
                .cred
                .as_ref()
                .map_or("anonymous", |c| c.principal.as_str());
            hub.audit(
                actor,
                "auth.denied",
                denial.reason(),
                &json!({"sessionId": self.session_id, "action": action, "topic": &*topic,
                    "code": code}),
            );
        }
        let mut err = json!({"op":"ERROR","rid":rid,"code":code,"retryable":false,
            "reason":denial.reason(),"message":denial.message(),"topic":&*topic});
        if let Some(sid) = sid {
            err["sid"] = json!(sid);
        }
        Some(err)
    }

    async fn feed_text(&mut self, text: String) {
        self.out.push_text(text);
    }

    async fn feed_value(&mut self, value: &Value) {
        if let Ok(text) = encode_frame(value) {
            self.feed_text(text).await;
        }
    }

    async fn begin_slow_close(&mut self, kicked: Vec<Kicked>) {
        if kicked.is_empty() {
            return;
        }
        let kicked_sids: HashSet<&str> = kicked.iter().map(|k| k.sid.as_str()).collect();
        for sid in kicked_sids {
            if let Some(topic) = self.sid_topics.get(sid).cloned() {
                if let Some(eng) = self.state.topics.existing(Some(topic.as_str())) {
                    eng.write().await.abandon_subscription(sid);
                }
            }
            self.my_sids.remove(sid);
            self.catching_up.retain(|c| c.sid != sid);
        }
        self.slow_close = Some(SlowClose { kicked });
    }

    async fn advance_slow_close(&mut self) -> Flow {
        if self.slow_close.is_none() {
            return Flow::Continue;
        }
        let budget = DrainBudget {
            max_frames: SLOW_CLOSE_DRAIN_FRAMES,
            max_bytes: SLOW_CLOSE_DRAIN_BYTES,
            critical_reserve: SLOW_CLOSE_CRITICAL_BYTES,
        };
        let slice_started = Instant::now();
        let mut moved = 0u64;
        while slice_started.elapsed() < SLOW_CLOSE_DRAIN_TIME {
            let slice = self.delivery_rx.drain_into(&mut self.out, budget);
            if slice.frames == 0 {
                break;
            }
            moved += slice.frames as u64;
        }
        if moved > 0 || !self.out.is_empty() {
            self.state
                .counters
                .transmitted
                .fetch_add(moved, Ordering::Relaxed);
            self.flush().await;
        }
        if self.broken {
            return Flow::Close;
        }
        if self.delivery_rx.queued_len() > 0 || !self.out.is_empty() {
            return Flow::Continue;
        }
        let kicked = self.slow_close.take().expect("slow close").kicked;
        for kicked in kicked {
            let err = json!({"op":"ERROR","sid":kicked.sid,"code":"SLOW_CLIENT",
                "retryable":true,"cursor":{"0":kicked.cursor.to_string()},
                "message":"subscriber fell behind its slow-client limit; disconnected; resubscribe with bookmark = cursor"});
            self.feed_value(&err).await;
        }
        self.close(1008).await;
        Flow::Close
    }

    async fn flush(&mut self) {
        if self.broken {
            return;
        }
        let refused = std::mem::take(&mut self.out.refused_after_close);
        if refused > 0 {
            let refusals = &self.state.counters.egress_after_close_refused;
            refusals.fetch_add(refused, Ordering::Relaxed);
        }
        // Control frames tungstenite queued while reading (pong, close reply) go first, so a
        // raw write never lands inside one that is partly written.
        self.broken = self.ws.flush().await.is_err();
        if self.broken || self.out.is_empty() {
            return;
        }
        let wrote = self.out.write_to(self.ws.get_mut()).await.is_ok();
        self.broken = !wrote || self.ws.flush().await.is_err();
        self.state.counters.egress.add(self.out.take_stats());
    }

    /// Write `first` and the live frames ready behind it, up to one flush.
    async fn maybe_promote_pending_batch(&mut self) {
        if self.batch_handoff.as_ref().is_none_or(|b| b.promoted) {
            return;
        }
        for sid in self.my_sids.iter().cloned().collect::<Vec<_>>() {
            self.try_promote_batch_subscription(&sid).await;
        }
    }

    async fn deliver(&mut self, first: OutFrame) {
        if first.is_priority_wire_frame() {
            self.out.push(first);
            self.state
                .counters
                .transmitted
                .fetch_add(1, Ordering::Relaxed);
            self.flush().await;
            return;
        }
        let budget = ReadyPrefixBudget::from_runtime();
        let sid_topics = &self.sid_topics;
        let topic_for = |frame: &OutFrame| -> Option<String> {
            let sid = frame.delivery_sid()?;
            sid_topics.get(sid).cloned()
        };
        let coalesced = coalesce_ready_prefix(
            &mut self.out,
            first,
            budget,
            ws_ready_prefix_batch(),
            topic_for,
            || self.delivery_rx.try_recv(),
        );
        crate::stage_trace::g_note_session_ws_flush(&coalesced.trace_flush_keys);
        self.state
            .counters
            .transmitted
            .fetch_add(coalesced.frames, Ordering::Relaxed);
        self.flush().await;
        self.maybe_promote_pending_batch().await;
        if self
            .batch_handoff
            .as_ref()
            .is_some_and(|batch| batch.promoted)
        {
            self.batch_handoff
                .as_ref()
                .expect("batch handoff")
                .lane
                .refill_session_ring();
        }
    }

    /// Write the protected-topic frames that are ready, between steps of longer work.
    async fn deliver_critical(&mut self) {
        let budget = ReadyPrefixBudget::from_runtime();
        let sid_topics = &self.sid_topics;
        let coalesced = drain_ready_prefix(
            &mut self.out,
            budget,
            ws_ready_prefix_batch(),
            |frame: &OutFrame| -> Option<String> {
                let sid = frame.delivery_sid()?;
                sid_topics.get(sid).cloned()
            },
            || self.delivery_rx.critical.try_recv().ok(),
        );
        if coalesced.frames == 0 {
            return;
        }
        self.state
            .counters
            .transmitted
            .fetch_add(coalesced.frames, Ordering::Relaxed);
        self.flush().await;
    }

    async fn close(&mut self, code: u16) {
        self.out.push_close(code);
        self.flush().await;
    }

    /// Never hold already earned credits behind a later run's owner or WAL.
    async fn flush_ready_replies(&mut self) {
        if !self.out.is_empty() {
            self.flush().await;
        }
    }

    /// Queue a validated publish; consecutive same-topic publishes from one read burst are
    /// committed under a single write lock by [`Session::flush_publishes`].
    /// Prepare payloads before acquiring the engine lock. Keep a preparation
    /// error in its original position so replies still follow the write run.
    async fn queue_publish(&mut self, topic: Arc<str>, job: PublishJob) {
        self.pipeline.mark(PublishPipelineStage::Preparation);
        if self.multi_topic_staging_eligible(&job) {
            self.queue_independent_publish(topic, job).await;
            return;
        }
        if self.publish_stage.sink.live() > 0 && self.run.is_empty() {
            self.flush_independent_publishes().await;
            if self.broken {
                return;
            }
        }
        if self.run_topic.as_deref() != Some(topic.as_ref()) {
            self.flush_publish_barrier().await;
            self.flush_ready_replies().await;
            if self.publish_hot.as_ref().is_none_or(|c| c.topic != topic) {
                self.run_budget = PublishRunBudget::default();
            }
            self.run_topic = Some(topic.clone());
        } else if self.run.len() >= self.run_budget.limit {
            self.flush_publishes().await;
            self.flush_ready_replies().await;
            // A normal flush takes the previous run's topic. This job starts a
            // new run even if it is the last publish before the next barrier.
            self.run_topic = Some(topic.clone());
        }
        let expected = job.expected;
        let queued = prepare_publish_job(job);
        self.publish_stage
            .record_prepared(crate::publish_stage::PrepareSpec {
                rid: queued.rid.clone(),
                topic: topic.clone(),
                bytes: queued.bytes,
                receipt_floor: queued.receipt_floor,
                producer: queued.producer.clone(),
                expected,
                trace_ord: self.trace_publish_ord.wrapping_sub(1),
            });
        self.run.push(Some(queued));
    }

    fn multi_topic_staging_eligible(&self, job: &PublishJob) -> bool {
        self.state.desk_performance.multi_topic_publish
            && self.dx.desk.multi_topic
            && self.dx.desk.independent_request
            && self.state.cluster.is_none()
            && self.state.replication.sync_ack().is_none()
            && !self.state.replication.is_replica()
            && self.viewport_subs.is_empty()
            && self.preparing_sids.is_empty()
            && self.dx.live.handles.is_empty()
            && self.my_sids.is_empty()
            && !self.strict_receipt
            && job.receipt_floor.is_none()
            && job.producer.is_none()
            && self.independent_storage_eligible()
    }

    fn independent_storage_eligible(&self) -> bool {
        // Only local advisory receipts. The owner classifies each offset
        // against its own WAL install before returning the run.
        self.state.data_dir.is_none() || self.state.replication.standalone()
    }

    async fn queue_independent_publish(&mut self, topic: Arc<str>, job: PublishJob) {
        // A preceding serial run never inherits a later declaration of independence.
        if !self.run.is_empty() {
            self.flush_publishes().await;
        }
        if self.publish_stage.sink.is_full()
            || self.publish_stage.gather.buckets.len() >= crate::publish_stage::MAX_TOPIC_BUCKETS
        {
            self.flush_independent_publishes().await;
        }
        if self.broken {
            return;
        }
        let expected = job.expected;
        let queued = prepare_publish_job(job);
        let stage = &mut self.publish_stage;
        if stage.sink.live() == 0 {
            stage.revision = self.state.auth.revision();
        }
        let Some(ordinal) = stage.sink.prepare(crate::publish_stage::PrepareSpec {
            rid: queued.rid.clone(),
            topic: topic.clone(),
            bytes: queued.bytes,
            receipt_floor: queued.receipt_floor,
            producer: queued.producer.clone(),
            expected,
            trace_ord: self.trace_publish_ord.wrapping_sub(1),
        }) else {
            self.broken = true;
            return;
        };
        if !stage.sink.admit(ordinal) || !stage.gather.stage(topic, ordinal, queued.bytes) {
            stage.mark_unknown();
            self.broken = true;
            return;
        }
        stage.hold_write(ordinal, queued);
    }

    async fn flush_publish_barrier(&mut self) {
        // The current run may itself park. Include it before emitting a
        // schema error, a batch receipt, or a reply from another topic.
        self.flush_independent_publishes().await;
        self.flush_publishes().await;
        self.drain_all_strict_pending().await;
    }

    // Route lookup is part of the owned assignment. A cold open on A cannot
    // prevent a ready B from acquiring its byte and queue permits.
    fn dispatch_independent(&mut self) {
        let stage = &mut self.publish_stage;
        if !stage.gather.is_empty() {
            let (runs, counts) = stage.gather.take_ready_runs();
            #[cfg(test)]
            let (runs, counts) = track_a_tests::grouping(runs, counts);
            let counts = if self.state.data_dir.is_some() {
                stage.enqueue_journal_runs(runs, counts)
            } else {
                stage.ready.extend(runs);
                counts
            };
            self.state.publish_gather.record(&counts);
        }
        #[cfg(not(test))]
        let width = crate::publish_stage::MAX_DISPATCH_LANES;
        #[cfg(test)]
        let width = track_a_tests::WIDTH.get();
        while stage.active.len() < width {
            let Some(index) = stage
                .ready
                .iter()
                .position(|(t, _)| !stage.active.contains(t))
            else {
                break;
            };
            let (topic, ordinals) = stage.ready.remove(index).unwrap();
            let jobs = stage.take_held_run(&ordinals);
            if jobs.iter().any(Option::is_none) || !ordinals.iter().all(|&o| stage.sink.hand_off(o))
            {
                stage.mark_unknown();
                self.broken = true;
                return;
            }
            stage.active.insert(topic.clone());
            let topics = self.state.topics.clone();
            let lanes = self.state.commit_lanes.clone();
            let trace = self.state.stage_trace.clone();
            let auth = self.state.auth.clone();
            let revision = stage.revision;
            let journaled = self.state.data_dir.is_some();
            stage.flights.push(
                async move {
                    let work = async {
                        let engine = match topics.engine_for(Some(&topic)).await {
                            Ok(engine) => engine,
                            Err(e) => {
                                return Ok(jobs
                                    .into_iter()
                                    .flatten()
                                    .map(|j| (j.rid, Err(e.clone())))
                                    .collect())
                            }
                        };
                        if auth.revision() != revision {
                            return Err(OutcomeUnknown);
                        }
                        let tokens: Vec<_> = if trace.enabled() {
                            jobs.iter()
                                .flatten()
                                .map(|j| {
                                    if let Some(token) = j.trace_token {
                                        crate::stage_trace::mark_lane_enqueued(&trace, token);
                                    }
                                    j.trace_token
                                })
                                .collect()
                        } else {
                            Vec::new()
                        };
                        let lane = lanes.lane(&topic);
                        let reply = lane.commit_reusing(&engine, jobs, Vec::new()).await?;
                        // Never promote an advisory receipt or call a failed
                        // install a safe rejection. Other lanes may have committed.
                        if journaled
                            && (!reply.journaled
                                || reply.results.iter().any(|(_, result)| match result {
                                    Ok(ack) => {
                                        ack.applied_offset().is_some()
                                            && !ReceiptLevel::satisfies(
                                                ack.achieved,
                                                ReceiptLevel::Written,
                                            )
                                    }
                                    Err(err) => matches!(
                                        err.code(),
                                        ErrorCode::CorruptLog | ErrorCode::OutcomeUnknown
                                    ),
                                }))
                        {
                            return Err(OutcomeUnknown);
                        }
                        for (token, (_, result)) in tokens.into_iter().zip(&reply.results) {
                            if let (Some(token), Ok(ack)) = (token, result) {
                                if let Some(offset) = ack.applied_offset() {
                                    crate::stage_trace::finish_publish_commit(
                                        &trace, token, &topic, offset,
                                    );
                                }
                            }
                        }
                        Ok(reply.results)
                    };
                    let result = tokio::time::timeout(Duration::from_secs(30), work)
                        .await
                        .unwrap_or(Err(OutcomeUnknown));
                    (topic, ordinals, result)
                }
                .boxed(),
            );
        }
    }

    async fn flush_independent_publishes(&mut self) {
        if !self.publish_stage.gather.is_empty() || !self.publish_stage.active.is_empty() {
            self.progress_independent(false).await;
        }
    }

    // Only the inbound loop may accept another frame. Barriers always drain
    // without reading ahead, including when the next frame itself is a BATCH.
    async fn progress_independent(
        &mut self,
        read: bool,
    ) -> Option<Option<Result<WsMessage, WsError>>> {
        self.dispatch_independent();
        while !self.broken && !self.publish_stage.active.is_empty() {
            let can_read = read
                && !self.publish_stage.sink.is_full()
                && self.turn.ops < MAX_TURN_OPS
                && self.turn.bytes < MAX_TURN_BYTES;
            // Send an earned prefix before waiting for a slow owner. Coalesce
            // completions that are already ready without a socket flush per lane.
            let reply = if let Some(reply) = self.publish_stage.flights.next().now_or_never() {
                reply
            } else {
                self.flush_ready_replies().await;
                if self.broken {
                    break;
                }
                tokio::select! {
                biased;
                _ = self.state.shutting_down.wait_for(|v| *v) => None,
                reply = self.publish_stage.flights.next() => reply,
                msg = self.ws.next(), if can_read => return Some(msg),
                }
            };
            if self.state.data_dir.is_some()
                && reply.as_ref().is_some_and(|(_, _, results)| {
                    results
                        .as_ref()
                        .is_ok_and(|items| items.iter().any(|(_, item)| item.is_ok()))
                })
            {
                spawn_persist_app_state(&self.state);
            }
            if !reply.is_some_and(|r| self.publish_stage.finish_lane(r)) {
                self.publish_stage.mark_unknown();
                self.broken = true;
                break;
            }
            self.dispatch_independent();
            let mut transmitted = 0;
            let mut rejected = 0;
            let timeouts = HashMap::new();
            for (rid, result) in self.publish_stage.sink.take_ready_prefix() {
                self.feed_committed_result(
                    &rid,
                    result,
                    None,
                    &timeouts,
                    &mut transmitted,
                    &mut rejected,
                )
                .await;
            }
            if transmitted > 0 {
                self.state
                    .counters
                    .transmitted
                    .fetch_add(transmitted, Ordering::Relaxed);
            }
            if rejected > 0 {
                self.state
                    .counters
                    .rejected
                    .fetch_add(rejected, Ordering::Relaxed);
            }
        }
        None
    }

    async fn drain_all_strict_pending(&mut self) {
        while !self.strict_pending.is_empty() {
            self.await_strict_pending_head_progress().await;
            self.advance_strict_pending_head().await;
        }
    }

    async fn await_strict_pending_head_progress(&mut self) {
        while self.strict_pending.peek_front_status()
            == Some(crate::strict_receipt::StrictRunStatus::Waiting)
        {
            self.flush_ready_replies().await;
            tokio::select! {
                biased;
                _ = self.strict_pending.wait_for_head() => {}
                Some(frame) = self.delivery_rx.recv() => self.deliver(frame).await,
            }
        }
    }

    async fn advance_strict_pending_head(&mut self) {
        if self.strict_pending.is_empty() {
            return;
        }
        let status = self
            .strict_pending
            .peek_front_status()
            .unwrap_or(crate::strict_receipt::StrictRunStatus::Ready);
        if status == crate::strict_receipt::StrictRunStatus::Waiting {
            return;
        }
        let Some(mut run) = self.strict_pending.pop_front() else {
            return;
        };
        let strict_receipt_timeouts = if crate::strict_receipt::apply_strict_floors(&mut run) {
            HashMap::new()
        } else {
            crate::strict_receipt::finalize_strict_timeouts(&mut run)
        };
        self.emit_strict_run_acks(run, strict_receipt_timeouts)
            .await;
    }

    async fn emit_strict_run_acks(
        &mut self,
        mut run: crate::strict_receipt::PendingStrictRun,
        strict_receipt_timeouts: HashMap<String, (u64, ReceiptLevel, ReceiptLevel)>,
    ) {
        let replicated = run.replicated;
        let mut results = std::mem::take(&mut run.results);
        let mut committed = false;
        let mut transmitted = 0u64;
        let mut rejected = 0u64;
        if replicated {
            let topic = self
                .run_topic
                .as_deref()
                .map(|t| t.to_string())
                .unwrap_or_else(|| self.state.topics.default_topic().to_string());
            let repl = self.state.replication.clone();
            let stream = crate::ack_stream::AckStream::data_topic(&topic);
            repl.notify_appended();
            let mut pending_sync: Vec<(String, u64, Result<Ack, VoltsError>)> = Vec::new();
            for (rid, r) in results.drain(..) {
                committed |= r.is_ok();
                if r.as_ref().ok().and_then(|a| a.applied_offset()).is_some() {
                    let offset = r.as_ref().ok().and_then(|a| a.applied_offset()).unwrap();
                    pending_sync.push((rid, offset, r));
                } else {
                    self.feed_committed_result(
                        &rid,
                        r,
                        None,
                        &strict_receipt_timeouts,
                        &mut transmitted,
                        &mut rejected,
                    )
                    .await;
                }
            }
            let plan = partition_replica_sync_pending(pending_sync, &stream, &repl);
            for (rid, _, r) in plan.ready {
                self.feed_committed_result(
                    &rid,
                    r,
                    None,
                    &strict_receipt_timeouts,
                    &mut transmitted,
                    &mut rejected,
                )
                .await;
            }
            let pending_sync = plan.wait;
            if !pending_sync.is_empty() {
                let max_offset = plan.max_offset;
                let unconfirmed = self.await_replicated(&topic, max_offset).await;
                for (rid, _, r) in pending_sync {
                    self.feed_committed_result(
                        &rid,
                        r,
                        unconfirmed.as_deref(),
                        &strict_receipt_timeouts,
                        &mut transmitted,
                        &mut rejected,
                    )
                    .await;
                }
            }
        } else {
            for (rid, r) in results.drain(..) {
                committed |= r.is_ok();
                self.feed_committed_result(
                    &rid,
                    r,
                    None,
                    &strict_receipt_timeouts,
                    &mut transmitted,
                    &mut rejected,
                )
                .await;
            }
        }
        let counters = &self.state.counters;
        if transmitted > 0 {
            counters
                .transmitted
                .fetch_add(transmitted, Ordering::Relaxed);
        }
        if rejected > 0 {
            counters.rejected.fetch_add(rejected, Ordering::Relaxed);
        }
        if committed {
            spawn_persist_app_state(&self.state);
        }
    }

    async fn resolve_strict_local_floors(
        &mut self,
        lane: Option<&Arc<DurableLane>>,
        results: &mut [WriteResult],
        results_base: usize,
        receipt_floors: &[Option<ReceiptLevel>],
    ) -> HashMap<String, (u64, ReceiptLevel, ReceiptLevel)> {
        if !receipt_floors.iter().any(Option::is_some) {
            return HashMap::new();
        }
        let Some(lane) = lane else {
            return HashMap::new();
        };
        let install_progress = crate::sync::lock_unpoisoned(&lane.partition).wal_receipt_progress();
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            // Subscribe before classifying so a concurrent sync cannot be lost.
            let progress = lane.receipt_progress().notified();
            tokio::pin!(progress);
            progress.as_mut().enable();
            let mut classifier =
                crate::durable_lane::HoldReceiptClassifier::new(lane, install_progress.clone());
            let mut pending = false;
            for (i, floor) in receipt_floors.iter().enumerate() {
                let Some(required) = *floor else {
                    continue;
                };
                let Some((_, Ok(ack))) = results.get_mut(results_base + i) else {
                    continue;
                };
                let Some(offset) = ack.applied_offset() else {
                    continue;
                };
                let achieved = classifier.classify(offset);
                if ReceiptLevel::satisfies(achieved, required) {
                    ack.achieved = achieved;
                } else {
                    pending = true;
                }
            }
            if !pending {
                return HashMap::new();
            }
            if Instant::now() >= deadline {
                let mut scratch = crate::strict_receipt::PendingStrictRun {
                    results: results[results_base..].to_vec(),
                    receipt_floors: receipt_floors.to_vec(),
                    lane: lane.clone(),
                    install_progress: install_progress.clone(),
                    deadline,
                    outcome_bytes: 0,
                    replicated: false,
                };
                let timeouts = crate::strict_receipt::finalize_strict_timeouts(&mut scratch);
                for (j, (rid, r)) in scratch.results.into_iter().enumerate() {
                    if let Some(slot) = results.get_mut(results_base + j) {
                        *slot = (rid, r);
                    }
                }
                return timeouts;
            }
            let wake = deadline.min(Instant::now() + Duration::from_millis(50));
            tokio::select! {
                biased;
                _ = &mut progress => {}
                _ = tokio::time::sleep_until(wake) => {}
                Some(frame) = self.delivery_rx.recv() => self.deliver(frame).await,
            }
        }
    }

    async fn flush_publishes(&mut self) {
        if self.run.is_empty() {
            return;
        }
        let Some(topic) = self.run_topic.take() else {
            return;
        };
        self.pipeline.mark(PublishPipelineStage::OwnerEnqueue);
        let mut jobs = std::mem::take(&mut self.run);
        self.publish_stage.hand_off_run();
        if self.state.stage_trace.enabled() {
            for j in jobs.iter().flatten() {
                if let Some(token) = j.trace_token {
                    crate::stage_trace::mark_lane_enqueued(&self.state.stage_trace, token);
                }
            }
        }
        let (eng_arc, lane) = match self.publish_route(&topic).await {
            Ok(route) => route,
            Err(e) => {
                self.drain_all_strict_pending().await;
                let mut failed = Vec::new();
                for j in jobs.drain(..).flatten() {
                    self.state.counters.rejected.fetch_add(1, Ordering::Relaxed);
                    failed.push((j.rid.clone(), Err(e.clone())));
                    self.feed_value(&volts_error_frame(&j.rid, &e)).await;
                }
                if !self.publish_stage.complete_run(&failed) {
                    self.publish_stage.mark_unknown();
                    self.broken = true;
                    return;
                }
                let _ = self.publish_stage.take_ready_prefix();
                self.run = cap_run_writes_buffer(jobs);
                return;
            }
        };
        let mut results = std::mem::take(&mut self.run_results);
        let mut receipt_floors: Vec<Option<ReceiptLevel>> =
            if self.strict_receipt || jobs.iter().flatten().any(|j| j.receipt_floor.is_some()) {
                jobs.iter().flatten().map(|j| j.receipt_floor).collect()
            } else {
                Vec::new()
            };
        let results_base = results.len();
        let trace_tokens: Vec<Option<crate::stage_trace::SampleToken>> =
            if self.state.stage_trace.enabled() {
                jobs.iter().flatten().map(|j| j.trace_token).collect()
            } else {
                Vec::new()
            };
        let job_rids: Vec<String> = jobs.iter().flatten().map(|j| j.rid.clone()).collect();
        let outcome_bytes_estimate: usize = jobs.iter().flatten().map(|j| j.bytes).sum();
        let spare = if results_base == 0 {
            std::mem::take(&mut results)
        } else {
            Vec::new()
        };
        let committed = match lane.commit_reusing(&eng_arc, jobs, spare).await {
            Ok(committed) => committed,
            Err(OutcomeUnknown) => {
                // Closing without replies is how a client learns that a write may or may not
                // have been applied.
                self.publish_stage.mark_unknown();
                self.run = Vec::new();
                self.run_results = results;
                self.broken = true;
                return;
            }
        };
        if !crate::publish_stage::results_match_rids(
            job_rids.iter().map(String::as_str),
            &committed.results,
        ) || !self.publish_stage.complete_run(&committed.results)
        {
            self.publish_stage.mark_unknown();
            self.run = Vec::new();
            self.run_results = results;
            self.broken = true;
            return;
        }
        let ready = self.publish_stage.take_ready_prefix();
        if ready.len() != committed.results.len() {
            self.publish_stage.mark_unknown();
            self.run = Vec::new();
            self.run_results = results;
            self.broken = true;
            return;
        }
        self.run = cap_run_writes_buffer(committed.writes);
        if results_base == 0 {
            results = ready;
        } else {
            results.extend(ready);
        }
        let durable = committed.journaled;
        self.run_budget
            .on_reply(committed.contended, durable || self.strict_receipt);
        if self.state.stage_trace.enabled() {
            let topic_name = topic.as_ref().to_string();
            for (token, (_, result)) in trace_tokens.iter().zip(results[results_base..].iter()) {
                if let (Some(token), Ok(ack)) = (*token, result) {
                    if let Some(offset) = ack.applied_offset() {
                        crate::stage_trace::finish_publish_commit(
                            &self.state.stage_trace,
                            token,
                            &topic_name,
                            offset,
                        );
                    }
                }
            }
        }
        let replicated = durable && self.state.replication.sync_ack().is_some();
        let enforce_receipt_floors =
            self.strict_receipt || receipt_floors.iter().any(Option::is_some);
        let strict_receipt_timeouts = if enforce_receipt_floors {
            let lane_durable = eng_arc.read().await.durable_lane().cloned();
            // Charge the committed run once, before it can wait for FIFO space.
            // An over-cap run can fall back to inline resolution after this.
            if let Some(lane) = &lane_durable {
                crate::strict_receipt::record_strict_demand_for_run(
                    lane,
                    &receipt_floors,
                    &results[results_base..],
                );
            }
            let pipeline_ok = crate::strict_receipt::strict_pipeline_eligible(
                self.strict_receipt,
                durable,
                replicated,
                !self.my_sids.is_empty(),
            );
            if pipeline_ok && receipt_floors.iter().any(Option::is_some) {
                if let Some(lane) = lane_durable.clone() {
                    while self.strict_pending.is_full() {
                        self.await_strict_pending_head_progress().await;
                        self.advance_strict_pending_head().await;
                    }
                    if !self.strict_pending.is_full() {
                        let install_progress =
                            crate::sync::lock_unpoisoned(&lane.partition).wal_receipt_progress();
                        let outcome_bytes = outcome_bytes_estimate;
                        let run_slice = if results_base == 0 {
                            std::mem::take(&mut results)
                        } else {
                            results.split_off(results_base)
                        };
                        let mut pending = crate::strict_receipt::PendingStrictRun {
                            results: run_slice,
                            receipt_floors,
                            lane,
                            install_progress,
                            deadline: Instant::now() + Duration::from_secs(30),
                            outcome_bytes,
                            replicated,
                        };
                        if self.strict_pending.can_park(&pending) {
                            self.strict_pending.park(pending);
                            self.run_topic = Some(topic);
                            self.run_results = results;
                            std::mem::replace(&mut self.pipeline, PipelineSample::inactive())
                                .finish(self.state.publish_pipeline.as_ref());
                            return;
                        }
                        results.append(&mut pending.results);
                        receipt_floors = pending.receipt_floors;
                    }
                }
            }
            // A run over the byte cap must go inline without jumping ahead
            // of any previously parked replies.
            self.drain_all_strict_pending().await;
            self.flush_ready_replies().await;
            self.resolve_strict_local_floors(
                lane_durable.as_ref(),
                &mut results,
                results_base,
                &receipt_floors,
            )
            .await
        } else {
            HashMap::new()
        };
        let mut committed = false;
        let mut transmitted = 0u64;
        let mut rejected = 0u64;
        if replicated {
            let repl = self.state.replication.clone();
            let stream = crate::ack_stream::AckStream::data_topic(topic.as_ref());
            repl.notify_appended();
            let mut pending_sync: Vec<(String, u64, Result<Ack, VoltsError>)> = Vec::new();
            for (rid, r) in results.drain(..) {
                committed |= r.is_ok();
                if r.as_ref().ok().and_then(|a| a.applied_offset()).is_some() {
                    let offset = r.as_ref().ok().and_then(|a| a.applied_offset()).unwrap();
                    pending_sync.push((rid, offset, r));
                } else {
                    self.feed_committed_result(
                        &rid,
                        r,
                        None,
                        &strict_receipt_timeouts,
                        &mut transmitted,
                        &mut rejected,
                    )
                    .await;
                    self.pipeline.mark(PublishPipelineStage::AckWrite);
                }
            }
            let plan = partition_replica_sync_pending(pending_sync, &stream, &repl);
            for (rid, _, r) in plan.ready {
                self.feed_committed_result(
                    &rid,
                    r,
                    None,
                    &strict_receipt_timeouts,
                    &mut transmitted,
                    &mut rejected,
                )
                .await;
                self.pipeline.mark(PublishPipelineStage::AckWrite);
            }
            let pending_sync = plan.wait;
            if !pending_sync.is_empty() {
                let max_offset = plan.max_offset;
                let unconfirmed = self.await_replicated(&topic, max_offset).await;
                for (rid, _, r) in pending_sync {
                    self.feed_committed_result(
                        &rid,
                        r,
                        unconfirmed.as_deref(),
                        &strict_receipt_timeouts,
                        &mut transmitted,
                        &mut rejected,
                    )
                    .await;
                    self.pipeline.mark(PublishPipelineStage::AckWrite);
                }
            }
        } else {
            for (rid, r) in results.drain(..) {
                committed |= r.is_ok();
                self.feed_committed_result(
                    &rid,
                    r,
                    None,
                    &strict_receipt_timeouts,
                    &mut transmitted,
                    &mut rejected,
                )
                .await;
                self.pipeline.mark(PublishPipelineStage::AckWrite);
            }
        }
        let counters = &self.state.counters;
        if transmitted > 0 {
            counters
                .transmitted
                .fetch_add(transmitted, Ordering::Relaxed);
        }
        if rejected > 0 {
            counters.rejected.fetch_add(rejected, Ordering::Relaxed);
        }
        std::mem::replace(&mut self.pipeline, PipelineSample::inactive())
            .finish(self.state.publish_pipeline.as_ref());
        self.run_results = results;
        if committed {
            spawn_persist_app_state(&self.state);
        }
    }

    /// Answer a write. `unconfirmed` is why no replica confirmed it, if one had to.
    async fn feed_write_result(
        &mut self,
        rid: &str,
        result: Result<Ack, VoltsError>,
        unconfirmed: Option<&str>,
    ) {
        let mut transmitted = 0u64;
        let mut rejected = 0u64;
        self.feed_write_result_counted(rid, result, unconfirmed, &mut transmitted, &mut rejected)
            .await;
        let counters = &self.state.counters;
        if transmitted > 0 {
            counters
                .transmitted
                .fetch_add(transmitted, Ordering::Relaxed);
        }
        if rejected > 0 {
            counters.rejected.fetch_add(rejected, Ordering::Relaxed);
        }
    }

    async fn feed_committed_result(
        &mut self,
        rid: &str,
        result: Result<Ack, VoltsError>,
        unconfirmed: Option<&str>,
        strict_receipt_timeouts: &HashMap<String, (u64, ReceiptLevel, ReceiptLevel)>,
        transmitted: &mut u64,
        rejected: &mut u64,
    ) {
        if let Some((offset, achieved, required)) = strict_receipt_timeouts.get(rid) {
            *rejected += 1;
            *transmitted += 1;
            self.feed_value(&local_receipt_indeterminate(
                rid, *offset, *achieved, *required,
            ))
            .await;
            return;
        }
        self.feed_write_result_counted(rid, result, unconfirmed, transmitted, rejected)
            .await;
    }

    async fn feed_write_result_counted(
        &mut self,
        rid: &str,
        result: Result<Ack, VoltsError>,
        unconfirmed: Option<&str>,
        transmitted: &mut u64,
        rejected: &mut u64,
    ) {
        match (result, unconfirmed) {
            (Ok(ack), Some(why)) if ack.applied_offset().is_some() => {
                *rejected += 1;
                *transmitted += 1;
                self.feed_value(&replication_timeout(rid, ack.offset, why))
                    .await;
            }
            (Ok(ack), _) => {
                *transmitted += 1;
                self.out.push_ack(rid, ack);
            }
            (Err(e), _) => {
                *rejected += 1;
                self.feed_value(&volts_error_frame(rid, &e)).await;
            }
        }
    }

    /// Sync-ack mode: wait until a replica confirms `offset`. Returns why it was not
    /// confirmed, if it was not.
    async fn await_replicated(&mut self, topic: &str, offset: u64) -> Option<String> {
        let repl = self.state.replication.clone();
        repl.notify_appended();
        let confirmed = repl.await_replicated(topic, offset, ReceiptLevel::Written);
        tokio::pin!(confirmed);
        // A slow replica must not hold up this session's own live frames.
        loop {
            let frame = tokio::select! {
                biased;
                r = &mut confirmed => return r.err(),
                frame = self.delivery_rx.recv() => frame,
            };
            match frame {
                Some(frame) => self.deliver(frame).await,
                None => return confirmed.await.err(),
            }
        }
    }

    async fn engine(&mut self, topic: &str) -> Result<SharedEngine, VoltsError> {
        if let Some(e) = self.engines.get(topic) {
            return Ok(e.clone());
        }
        let e = self.state.topics.engine_for(Some(topic)).await?;
        self.engines.insert(topic.to_string(), e.clone());
        Ok(e)
    }

    /// Where publishes to `topic` go. The handles carry no authority and stay valid for the
    /// session: a topic keeps its engine and lane for the broker's lifetime, and the engine
    /// checks its own generation and leadership under its lock.
    async fn publish_route(
        &mut self,
        topic: &Arc<str>,
    ) -> Result<(SharedEngine, Arc<TopicCommitLane>), VoltsError> {
        if let Some(c) = self.publish_hot.as_ref().filter(|c| c.topic == *topic) {
            return Ok((c.engine.clone(), c.lane.clone()));
        }
        let engine = self.engine(topic).await?;
        let lane = self.state.commit_lanes.lane(topic);
        self.publish_hot = Some(PublishHotCache {
            topic: topic.clone(),
            engine: engine.clone(),
            lane: lane.clone(),
        });
        Ok((engine, lane))
    }

    /// [`Self::engine`], answering `rid` with the error when the topic will not open.
    async fn engine_or_reply(&mut self, topic: &str, rid: &str) -> Option<SharedEngine> {
        match self.engine(topic).await {
            Ok(e) => Some(e),
            Err(e) => {
                self.flush_publish_barrier().await;
                self.state.counters.rejected.fetch_add(1, Ordering::Relaxed);
                self.feed_value(&volts_error_frame(rid, &e)).await;
                None
            }
        }
    }

    /// Writes on a replica go to the primary; a fenced broker points at its successor.
    fn replica_write(&self, rid: &str) -> Option<Value> {
        self.state.replication.write_rejection(rid)
    }

    fn not_leader(&self, rid: &str) -> Option<Value> {
        let cluster = self.state.cluster.as_ref()?;
        (!cluster.is_leader()).then(|| {
            json!({
                "op": "ERROR",
                "rid": rid,
                "code": "NOT_LEADER",
                "retryable": true,
                "leaderWs": cluster.leader_ws_url(),
            })
        })
    }

    /// Every check a write passes before its topic sees it, single or in a batch: fills in
    /// `job.producer`, or returns the error frame to answer with.
    fn admit_write(
        &mut self,
        topic: &str,
        job: &mut PublishJob,
        producer_id: Option<String>,
        producer_seq: Option<u64>,
    ) -> Result<(), Value> {
        let rid = &job.rid;
        if let Some(err) = self
            .not_leader(rid)
            .or_else(|| self.replica_write(rid))
            .or_else(|| self.auth_denial(Action::Write, topic, rid, None))
        {
            return Err(err);
        }
        let refuse = |err: Value| {
            self.state.counters.rejected.fetch_add(1, Ordering::Relaxed);
            Err(err)
        };
        match producer_identity(producer_id, producer_seq) {
            Ok(p) => job.producer = p,
            Err(why) => {
                return refuse(json!({"op":"ERROR","rid":job.rid,"code":"BAD_SCHEMA",
                    "retryable":false,"message":why}))
            }
        }
        if self.state.disk_pressure.load(Ordering::Relaxed) {
            return refuse(
                json!({"op":"ERROR","rid":job.rid,"code":"DISK_PRESSURE","retryable":true}),
            );
        }
        let prepared = job.data.as_ref().map(|data| {
            self.state
                .safety
                .check_document_prepared(topic, &job.key, data)
        });
        match prepared {
            Some(Err(code)) => {
                refuse(json!({"op":"ERROR","rid":job.rid,"code":code,"retryable":false}))
            }
            Some(Ok(Some(_))) | Some(Ok(None)) | None => Ok(()),
        }
    }

    /// Admit a write into the session's publish run, or answer why not, in request order.
    async fn handle_publish(
        &mut self,
        topic: String,
        mut job: PublishJob,
        producer_id: Option<String>,
        producer_seq: Option<u64>,
    ) -> Flow {
        if !self.active {
            return Flow::Close;
        }
        let topic = self.resolve_topic(&topic);
        if job.receipt_floor == Some(ReceiptLevel::Durable) {
            // Opening or reading the next engine can block. Finish the old
            // topic first, without assigning this job a run before admission.
            if self.run_topic.as_deref() != Some(topic.as_ref())
                && (!self.run.is_empty()
                    || self.strict_pending.has_pending()
                    || !self.out.is_empty())
            {
                self.flush_publish_barrier().await;
                self.flush_ready_replies().await;
                if self.broken {
                    return Flow::Close;
                }
            }
            let Some(eng_arc) = self.engine_or_reply(&topic, &job.rid).await else {
                return Flow::Continue;
            };
            if eng_arc.read().await.durable_lane().is_none() {
                self.flush_publish_barrier().await;
                self.state.counters.rejected.fetch_add(1, Ordering::Relaxed);
                self.feed_value(&json!({
                    "op":"ERROR","rid":job.rid,"code":"UNSUPPORTED","retryable":false,
                    "message":"strict receipt DURABLE requires journal-backed storage on this topic"
                }))
                .await;
                return Flow::Continue;
            }
        }
        self.pipeline.mark(PublishPipelineStage::Authorization);
        match self.admit_write(&topic, &mut job, producer_id, producer_seq) {
            Ok(()) => self.queue_publish(topic, job).await,
            Err(err) => {
                self.flush_publish_barrier().await;
                self.feed_value(&err).await;
            }
        }
        Flow::Continue
    }

    fn insert_condition(
        &self,
        rid: &str,
        enabled: Option<bool>,
        delete: Option<bool>,
        expected: Option<&str>,
    ) -> Result<bool, Value> {
        if !enabled.unwrap_or(false) {
            return Ok(false);
        }
        if !self.dx.insert {
            return Err(dx::error(rid, "UNSUPPORTED_CAPABILITY"));
        }
        if delete.unwrap_or(false) || expected.is_some() {
            return Err(self.bad_schema(
                rid,
                "ifAbsent requires a document and excludes expectedVersion",
            ));
        }
        Ok(true)
    }

    async fn handle_message(&mut self, frame: Option<Result<WsMessage, WsError>>) -> Flow {
        self.dx.desk.independent_request = false;
        let Some(Ok(msg)) = frame else {
            self.flush_publish_barrier().await;
            return Flow::Close;
        };
        let text = match msg {
            WsMessage::Text(t) => t,
            #[cfg(feature = "native-codecs")]
            WsMessage::Binary(bytes) if self.native.negotiated && self.active => {
                self.state.counters.received.fetch_add(1, Ordering::Relaxed);
                self.turn.ops += 1;
                self.turn.bytes += bytes.len();
                self.flush_publish_barrier().await;
                self.native_publish(&bytes).await;
                return Flow::Continue;
            }
            WsMessage::Ping(payload) => {
                self.out.push_pong(&payload);
                self.flush().await;
                return Flow::Continue;
            }
            WsMessage::Pong(_) => return Flow::Continue,
            _ => {
                self.flush_publish_barrier().await;
                self.close(1000).await;
                return Flow::Close;
            }
        };
        self.state.counters.received.fetch_add(1, Ordering::Relaxed);
        self.turn.ops += 1;
        let frame_bytes = text.len();
        self.turn.bytes += frame_bytes;
        #[cfg(feature = "native-codecs")]
        if !self.state.topics.native.topics.is_empty() {
            if let Some(flow) = self.native_text(text.as_str()).await {
                return flow;
            }
        }
        if self.active && (text.contains("independentTopics") || text.contains("\"delivery\"")) {
            if let Ok(raw) = serde_json::from_str::<Value>(text.as_str()) {
                if let Some(err) = crate::desk_performance::reject_new_mode(
                    &raw,
                    &self.dx.desk,
                    &self.state.desk_performance,
                ) {
                    self.flush_publish_barrier().await;
                    self.state.counters.rejected.fetch_add(1, Ordering::Relaxed);
                    self.feed_value(&err).await;
                    return Flow::Continue;
                }
                if raw.get("op").and_then(Value::as_str) == Some("PUBLISH")
                    && raw.get("independentTopics") == Some(&Value::Bool(true))
                    && self.dx.desk.multi_topic
                {
                    self.dx.desk.independent_request = true;
                }
            }
        }
        let value =
            match crate::ws_inbound::decode_inbound_message(&self.state.limits, text.as_str()) {
                Ok(Decoded::Value(v)) => v,
                Ok(Decoded::Publish(p)) => {
                    if !self.active && Instant::now() > self.hello_deadline {
                        let err = json!({"op":"ERROR","code":"AUTH_EXPIRED","retryable":false});
                        self.feed_value(&err).await;
                        return Flow::Close;
                    }
                    let expiration = p.expiration.as_ref().and_then(parse_expiration);
                    let PublishFrame {
                        rid,
                        topic,
                        key,
                        data,
                        delete,
                        expected_version,
                        if_absent,
                        producer_id,
                        producer_seq,
                        receipt,
                        ..
                    } = *p;
                    let if_absent = match self.insert_condition(
                        &rid,
                        if_absent,
                        delete,
                        expected_version.as_deref(),
                    ) {
                        Ok(v) => v,
                        Err(err) => {
                            self.flush_publish_barrier().await;
                            self.feed_value(&err).await;
                            return Flow::Continue;
                        }
                    };
                    let expected = match parse_expected_version(expected_version.as_deref()) {
                        Ok(v) => v,
                        Err(why) => {
                            self.flush_publish_barrier().await;
                            self.feed_value(&self.bad_schema(&rid, why)).await;
                            return Flow::Continue;
                        }
                    };
                    let receipt_floor =
                        match self.parse_strict_receipt_floor(&rid, receipt.as_deref()) {
                            Ok(f) => f,
                            Err(err) => {
                                self.flush_publish_barrier().await;
                                self.feed_value(&err).await;
                                return Flow::Continue;
                            }
                        };
                    if self.state.publish_pipeline.should_sample() {
                        self.pipeline = PipelineSample::begin(
                            rid.clone(),
                            topic.clone(),
                            producer_id.clone(),
                            producer_seq,
                        );
                    }
                    let trace_ord = self.trace_publish_ord;
                    self.trace_publish_ord = trace_ord.wrapping_add(1);
                    crate::desk_performance::sample_publish(
                        self.trace_conn_id,
                        trace_ord,
                        "admit",
                        true,
                    );
                    let trace_token = crate::stage_trace::try_begin_publish(
                        &self.state.stage_trace,
                        self.trace_conn_id,
                        trace_ord,
                        &topic,
                    );
                    let job = PublishJob {
                        if_absent,
                        rid,
                        key,
                        data,
                        delete: delete.unwrap_or(false),
                        expected,
                        expiration,
                        receipt_floor,
                        producer: None,
                        bytes: frame_bytes,
                        trace_token,
                    };
                    self.pipeline.mark(PublishPipelineStage::FrameReceived);
                    return self
                        .handle_publish(topic, job, producer_id, producer_seq)
                        .await;
                }
                Err(_) => {
                    self.flush_publish_barrier().await;
                    self.state.counters.rejected.fetch_add(1, Ordering::Relaxed);
                    let err = json!({"op":"ERROR","code":"INVALID_FRAME","retryable":false});
                    self.feed_value(&err).await;
                    self.close(1008).await;
                    return Flow::Close;
                }
            };
        if !self.active && Instant::now() > self.hello_deadline {
            let err = json!({"op":"ERROR","code":"AUTH_EXPIRED","retryable":false});
            self.feed_value(&err).await;
            return Flow::Close;
        }
        let op = value.get("op").and_then(|v| v.as_str()).unwrap_or("");
        if op != "PUBLISH" {
            self.flush_publish_barrier().await;
            if self.broken {
                return Flow::Close;
            }
        }
        if self.active {
            if let Some(cap) = dx::capability(op) {
                self.dx_dispatch(value, cap).await;
                return Flow::Continue;
            }
        }
        if self.active && op == "SUBSCRIBE_VIEWPORT" {
            self.handle_subscribe_viewport(value).await;
            return Flow::Continue;
        }
        if self.active && op == "MOVE_VIEWPORT" {
            self.handle_move_viewport(value).await;
            return Flow::Continue;
        }
        if self.active && op == "BOOKMARK_ACK" {
            self.handle_bookmark_ack(&value).await;
            return Flow::Continue;
        }
        if self.active && op == "RESUME" {
            self.handle_resume(&value).await;
            return Flow::Continue;
        }
        if op == "BATCH" {
            if !self.active {
                return Flow::Close;
            }
            self.handle_batch(value, frame_bytes).await;
            return Flow::Continue;
        }
        let expiration = value.get("expiration").and_then(parse_expiration);
        let sub_extras = (op == "SUBSCRIBE").then(|| SubscribeExtras::from_value(&value));
        let client_epoch = (op == "HELLO")
            .then(|| value.get("epoch").and_then(|e| e.as_u64()))
            .flatten();
        let hello_token = (op == "HELLO")
            .then(|| {
                value
                    .get("token")
                    .and_then(Value::as_str)
                    .map(str::to_string)
            })
            .flatten();
        let rid_fallback = value
            .get("rid")
            .and_then(|v| v.as_str())
            .unwrap_or("0")
            .to_string();
        if self.active {
            if let Some(err) = crate::desk_performance::reject_new_mode(
                &value,
                &self.dx.desk,
                &self.state.desk_performance,
            ) {
                self.flush_publish_barrier().await;
                self.state.counters.rejected.fetch_add(1, Ordering::Relaxed);
                self.feed_value(&err).await;
                return Flow::Continue;
            }
            if value.get("op").and_then(Value::as_str) == Some("PUBLISH")
                && value.get("independentTopics") == Some(&Value::Bool(true))
                && self.dx.desk.multi_topic
            {
                self.dx.desk.independent_request = true;
            }
        }
        let cmd = match parse_command_owned(value) {
            Ok(c) => c,
            Err(_) => {
                self.flush_publish_barrier().await;
                self.state.counters.rejected.fetch_add(1, Ordering::Relaxed);
                let err = error_frame(&rid_fallback, ErrorCode::InvalidFrame, false);
                self.feed_value(&err).await;
                return Flow::Continue;
            }
        };
        match cmd {
            Command::Hello {
                rid,
                versions,
                client: _,
                capabilities,
            } => {
                if self.active {
                    return Flow::Continue;
                }
                if let Some(err) = self.not_leader(&rid) {
                    self.feed_value(&err).await;
                    return Flow::Continue;
                }
                let repl = &self.state.replication;
                let refused = if repl.is_fenced() {
                    repl.write_rejection(&rid)
                } else {
                    client_epoch.and_then(|e| repl.stale_for_client(&rid, e))
                };
                if let Some(err) = refused {
                    self.feed_value(&err).await;
                    return Flow::Continue;
                }
                if !versions.contains(&1) {
                    let err = json!({"op":"ERROR","rid":rid,"code":"UNSUPPORTED_VERSION","retryable":false});
                    self.feed_value(&err).await;
                    return Flow::Continue;
                }
                let hub = self.state.auth.clone();
                // Read first: any change after this point re-checks the session.
                self.hello_revision = hub.revision();
                self.grant_cache = PositiveGrantCache::default();
                self.strict_receipt = capabilities.iter().any(|c| c == "strict_receipt");
                if hub.required() {
                    match hub.authenticate(hello_token.as_deref()) {
                        Ok(cred) => self.cred = Some(cred),
                        Err(denial) => {
                            self.state
                                .counters
                                .auth
                                .hello_denied
                                .fetch_add(1, Ordering::Relaxed);
                            hub.audit(
                                "anonymous",
                                "auth.hello_denied",
                                denial.reason(),
                                &json!({"sessionId": self.session_id}),
                            );
                            let err = json!({"op":"ERROR","rid":rid,"code":"AUTH_FAILED",
                                "retryable":false,"reason":denial.reason(),
                                "message":denial.message()});
                            self.feed_value(&err).await;
                            return Flow::Close;
                        }
                    }
                }
                let principal = self.cred.as_ref().map(|c| c.principal.clone());
                self.auth_slot.set_principal(principal.clone());
                let policy_epoch = self
                    .state
                    .service
                    .policy
                    .lock()
                    .expect("policy lock")
                    .epoch()
                    .0;
                let mut welcome = json!({
                    "op": "WELCOME",
                    "rid": rid,
                    "version": 1,
                    "sessionId": self.session_id,
                    "generation": self.state.generation,
                    "capabilities": capabilities,
                    "limits": {
                        "maxFrameBytes": DEFAULT_LIMITS.max_frame_bytes,
                        "maxPayloadBytes": DEFAULT_LIMITS.max_payload_bytes,
                        "maxBatchEntries": DEFAULT_LIMITS.max_batch_entries,
                        "maxNesting": DEFAULT_LIMITS.max_nesting,
                        "maxSubscriptions": DEFAULT_LIMITS.max_subscriptions
                    },
                    "heartbeatSecs": 2,
                    "policyEpoch": policy_epoch,
                    "principal": principal,
                    "authRevision": self.hello_revision,
                    "epoch": self.state.replication.epoch(),
                    "role": self.state.replication.role(),
                    "leaderWs": self.state.replication.leader_ws(),
                });
                self.dx.negotiate(
                    &capabilities,
                    &mut welcome,
                    self.strict_receipt,
                    self.state.exact_history,
                    self.state.transactions,
                    !self.state.queues.is_empty(),
                );
                // Legacy WELCOME echoes client capability strings. These names
                // require explicit server agreement, including in JSON builds.
                if let Some(list) = welcome["capabilities"].as_array_mut() {
                    list.retain(|c| {
                        c != "codec_registry"
                            && c != volts_protocol::native::SBE_SUBPROTOCOL
                            && c != volts_protocol::native::PROTOBUF_SUBPROTOCOL
                            && c != volts_protocol::sbe_fixed::CAPABILITY
                            && c != volts_protocol::sbe_fixed::SUBPROTOCOL
                    });
                }
                #[cfg(feature = "native-codecs")]
                self.native.negotiate(&capabilities, &mut welcome);
                if let Some(versions) = welcome.get_mut("extensions") {
                    self.dx
                        .desk
                        .offer(&capabilities, versions, &self.state.desk_performance, true);
                }
                if self.dx.rpc_enabled {
                    self.dx.rpc.init(
                        self.state.request_router.clone(),
                        self.session_id.clone(),
                        self.hello_revision,
                    );
                }
                self.feed_value(&welcome).await;
                self.active = true;
                let hb = json!({"op":"HEARTBEAT","sessionId": self.session_id, "generation": self.state.generation});
                self.heartbeat_frame = Some(OutFrame::from_value(&hb));
                self.state
                    .counters
                    .transmitted
                    .fetch_add(1, Ordering::Relaxed);
            }
            Command::Ping { rid } => {
                if !self.active {
                    return Flow::Close;
                }
                self.feed_value(&json!({"op":"PONG","rid":rid})).await;
            }
            Command::Close { rid, reason: _ } => {
                self.feed_value(&json!({"op":"END","rid":rid})).await;
                return Flow::Close;
            }
            Command::Publish {
                rid,
                topic,
                key,
                data,
                delete,
                expected_version,
                if_absent,
                producer_id,
                producer_seq,
                receipt,
            } => {
                let if_absent = match self.insert_condition(
                    &rid,
                    if_absent,
                    delete,
                    expected_version.as_deref(),
                ) {
                    Ok(v) => v,
                    Err(err) => {
                        self.flush_publish_barrier().await;
                        self.feed_value(&err).await;
                        return Flow::Continue;
                    }
                };
                let expected = match parse_expected_version(expected_version.as_deref()) {
                    Ok(v) => v,
                    Err(why) => {
                        self.flush_publish_barrier().await;
                        self.feed_value(&self.bad_schema(&rid, why)).await;
                        return Flow::Continue;
                    }
                };
                let receipt_floor = match self.parse_strict_receipt_floor(&rid, receipt.as_deref())
                {
                    Ok(f) => f,
                    Err(err) => {
                        self.flush_publish_barrier().await;
                        self.feed_value(&err).await;
                        return Flow::Continue;
                    }
                };
                let trace_ord = self.trace_publish_ord;
                self.trace_publish_ord = trace_ord.wrapping_add(1);
                crate::desk_performance::sample_publish(
                    self.trace_conn_id,
                    trace_ord,
                    "admit",
                    true,
                );
                let trace_token = crate::stage_trace::try_begin_publish(
                    &self.state.stage_trace,
                    self.trace_conn_id,
                    trace_ord,
                    &topic,
                );
                let job = PublishJob {
                    if_absent,
                    rid,
                    key,
                    data,
                    delete: delete.unwrap_or(false),
                    expected,
                    expiration,
                    receipt_floor,
                    producer: None,
                    bytes: frame_bytes,
                    trace_token,
                };
                return self
                    .handle_publish(topic, job, producer_id, producer_seq)
                    .await;
            }
            Command::Patch {
                rid,
                topic,
                key,
                base_version,
                ops,
                expected_version,
            } => {
                if !self.active {
                    return Flow::Close;
                }
                let base = match parse_base_version(&base_version) {
                    Ok(v) => v,
                    Err(why) => {
                        self.feed_value(&self.bad_schema(&rid, why)).await;
                        return Flow::Continue;
                    }
                };
                let expected = match parse_expected_version(expected_version.as_deref()) {
                    Ok(v) => v,
                    Err(why) => {
                        self.feed_value(&self.bad_schema(&rid, why)).await;
                        return Flow::Continue;
                    }
                };
                let mut parsed_ops = Vec::with_capacity(ops.len());
                for (index, op) in ops.into_iter().enumerate() {
                    match serde_json::from_value::<PatchOp>(op) {
                        Ok(parsed) => parsed_ops.push(parsed),
                        Err(err) => {
                            let reply = json!({
                                "op":"ERROR",
                                "rid": rid,
                                "code":"BAD_SCHEMA",
                                "retryable": false,
                                "message": format!("ops[{index}] is not a valid patch operation: {err}")
                            });
                            self.feed_value(&reply).await;
                            return Flow::Continue;
                        }
                    }
                }
                if let Some(err) = self
                    .not_leader(&rid)
                    .or_else(|| self.replica_write(&rid))
                    .or_else(|| self.auth_denial(Action::Write, &topic, &rid, None))
                {
                    self.feed_value(&err).await;
                    return Flow::Continue;
                }
                let Some(eng_arc) = self.engine_or_reply(&topic, &rid).await else {
                    return Flow::Continue;
                };
                let write = PreparedWrite::patch(key, base, parsed_ops, expected);
                let (result, durable) = {
                    let mut eng = eng_arc.write().await;
                    let durable = eng.durable_lane().is_some();
                    (eng.write(write, None), durable)
                };
                let applied = result.as_ref().ok().and_then(Ack::applied_offset);
                let unconfirmed = match applied {
                    Some(offset) if durable && self.state.replication.sync_ack().is_some() => {
                        self.await_replicated(&topic, offset).await
                    }
                    _ => None,
                };
                if result.is_ok() {
                    spawn_persist_app_state(&self.state);
                }
                self.feed_write_result(&rid, result, unconfirmed.as_deref())
                    .await;
            }
            Command::Subscribe {
                rid,
                sid,
                topic,
                mode,
                r#where,
                select: _,
            } => {
                if !self.active {
                    return Flow::Close;
                }
                if let Some(err) = self.auth_denial(Action::Subscribe, &topic, &rid, Some(&sid)) {
                    self.feed_value(&err).await;
                    return Flow::Continue;
                }
                self.handle_subscribe(
                    rid,
                    sid,
                    topic,
                    mode,
                    r#where,
                    sub_extras.unwrap_or_default(),
                )
                .await;
            }
            Command::Unsubscribe { rid, sid, epoch } => {
                if !self.active {
                    return Flow::Close;
                }
                if self.dx.rpc.owns(&sid) {
                    self.dx_rpc_unsubscribe(&rid, &sid, epoch).await;
                    return Flow::Continue;
                }
                if self.dx.live.handles.contains_key(&sid) {
                    self.dx_unsubscribe(&rid, &sid, epoch).await;
                    return Flow::Continue;
                }
                self.settle_prepared(&sid).await;
                let topic = self
                    .sid_topics
                    .get(&sid)
                    .cloned()
                    .unwrap_or_else(|| self.state.topics.default_topic().to_string());
                let Some(eng_arc) = self.engine_or_reply(&topic, &rid).await else {
                    return Flow::Continue;
                };
                let unsub_result = {
                    let mut eng = eng_arc.write().await;
                    eng.unsubscribe(&sid, epoch)
                };
                match unsub_result {
                    Ok(Some(end)) => {
                        retire_subscription_wire_identity(&sid, epoch);
                        self.my_sids.remove(&sid);
                        self.sid_topics.remove(&sid);
                        self.sid_priority_wire.remove(&sid);
                        self.catching_up.retain(|c| c.sid != sid);
                        self.feed_value(&end).await;
                        self.feed_value(&json!({"op":"ACK","rid":rid})).await;
                    }
                    Ok(None) => {
                        self.feed_value(&error_frame(&rid, ErrorCode::BadSchema, false))
                            .await
                    }
                    Err(e) => self.feed_value(&volts_error_frame(&rid, &e)).await,
                }
            }
        }
        Flow::Continue
    }

    async fn handle_resume(&mut self, value: &Value) {
        let rid = value.get("rid").and_then(|v| v.as_str()).unwrap_or("0");
        let sid = value.get("sid").and_then(|v| v.as_str()).unwrap_or("");
        self.settle_prepared(sid).await;
        while self.catching_up.iter().any(|c| c.sid == sid) {
            self.catch_up_step().await;
            self.deliver_critical().await;
        }
        let gen_owned = value
            .get("generation")
            .and_then(|v| v.as_str())
            .map(str::to_string)
            .unwrap_or_else(|| self.state.generation.clone());
        let cursor = value
            .get("cursor")
            .and_then(|v| v.get("0"))
            .and_then(|v| v.as_str())
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0);
        let topic = self
            .sid_topics
            .get(sid)
            .cloned()
            .unwrap_or_else(|| self.state.topics.default_topic().to_string());
        if let Some(err) = self.auth_denial(Action::Subscribe, &topic, rid, Some(sid)) {
            self.feed_value(&err).await;
            return;
        }
        let Some(engine) = self.engine_or_reply(&topic, rid).await else {
            return;
        };
        let sid_owned = sid.to_string();
        let rid_owned = rid.to_string();
        let outcome = self
            .state
            .readers
            .try_run_heavy(async move {
                let mut eng = engine.write().await;
                eng.resume_live(&sid_owned, cursor, &gen_owned, &rid_owned)
            })
            .await;
        match outcome {
            Ok(Ok(frames)) => {
                for f in frames {
                    self.feed_value(&f).await;
                }
            }
            Ok(Err(e)) => self.feed_value(&volts_error_frame(rid, &e)).await,
            Err(()) => {
                let err = json!({
                    "op": "ERROR",
                    "code": "BUSY",
                    "retryable": true,
                    "message": "heavy reader shed"
                });
                self.feed_value(&err).await;
            }
        }
    }

    /// `BATCH {entries}`: each entry is answered as the `PUBLISH` it is, then the batch is
    /// acknowledged as received. `batch_bytes` is the size of its frame.
    async fn handle_batch(&mut self, value: Value, batch_bytes: usize) {
        let rid = value
            .get("rid")
            .and_then(|v| v.as_str())
            .unwrap_or("0")
            .to_string();
        let entries = match value {
            Value::Object(mut m) => match m.remove("entries") {
                Some(Value::Array(a)) => a,
                _ => Vec::new(),
            },
            _ => Vec::new(),
        };
        if entries.len() > self.state.limits.limits.max_batch_entries {
            self.state.counters.rejected.fetch_add(1, Ordering::Relaxed);
            self.feed_value(&error_frame(&rid, ErrorCode::TooLarge, false))
                .await;
            return;
        }
        let entry_bytes = batch_bytes / entries.len().max(1);
        for entry in entries {
            let expiration = entry.get("expiration").and_then(parse_expiration);
            let entry_rid = entry
                .get("rid")
                .and_then(Value::as_str)
                .unwrap_or("0")
                .to_string();
            match parse_command_owned(entry) {
                Ok(Command::Publish {
                    rid,
                    topic,
                    key,
                    data,
                    delete,
                    expected_version,
                    if_absent,
                    producer_id,
                    producer_seq,
                    receipt,
                }) => {
                    let if_absent = match self.insert_condition(
                        &rid,
                        if_absent,
                        delete,
                        expected_version.as_deref(),
                    ) {
                        Ok(v) => v,
                        Err(err) => {
                            self.flush_publish_barrier().await;
                            self.feed_value(&err).await;
                            continue;
                        }
                    };
                    let expected = match parse_expected_version(expected_version.as_deref()) {
                        Ok(v) => v,
                        Err(why) => {
                            self.flush_publish_barrier().await;
                            self.feed_value(&self.bad_schema(&entry_rid, why)).await;
                            continue;
                        }
                    };
                    let receipt_floor =
                        match self.parse_strict_receipt_floor(&rid, receipt.as_deref()) {
                            Ok(f) => f,
                            Err(err) => {
                                self.flush_publish_barrier().await;
                                self.feed_value(&err).await;
                                continue;
                            }
                        };
                    let trace_ord = self.trace_publish_ord;
                    self.trace_publish_ord = trace_ord.wrapping_add(1);
                    crate::desk_performance::sample_publish(
                        self.trace_conn_id,
                        trace_ord,
                        "admit",
                        true,
                    );
                    let trace_token = crate::stage_trace::try_begin_publish(
                        &self.state.stage_trace,
                        self.trace_conn_id,
                        trace_ord,
                        &topic,
                    );
                    let job = PublishJob {
                        if_absent,
                        rid,
                        key,
                        data,
                        delete: delete.unwrap_or(false),
                        expected,
                        expiration,
                        receipt_floor,
                        producer: None,
                        bytes: entry_bytes,
                        trace_token,
                    };
                    self.handle_publish(topic, job, producer_id, producer_seq)
                        .await;
                }
                _ => {
                    self.flush_publish_barrier().await;
                    self.state.counters.rejected.fetch_add(1, Ordering::Relaxed);
                    let err = json!({"op":"ERROR","rid":entry_rid,"code":"BAD_SCHEMA",
                        "retryable":false,"message":"a batch entry must be a PUBLISH"});
                    self.feed_value(&err).await;
                }
            }
            self.turn.ops += 1;
            if self.turn.started.elapsed() >= MAX_TURN_TIME {
                self.deliver_critical().await;
                self.turn.started = Instant::now();
            }
        }
        self.flush_publish_barrier().await;
        self.feed_value(&json!({"op":"ACK","rid":rid,"level":"RECEIVED"}))
            .await;
    }

    /// `BOOKMARK_ACK {topic, name, bookmark}`: the subscriber has processed everything
    /// through `bookmark`; persisted before the `ACK`. Only the replication leader takes
    /// bookmarks, and they stream to replicas; in sync-ack mode the `ACK` also waits for
    /// a replica to persist the bookmark (and the entries it covers), so a promoted
    /// replica resumes the subscriber strictly after it.
    async fn handle_bookmark_ack(&mut self, value: &Value) {
        let rid = value
            .get("rid")
            .and_then(Value::as_str)
            .unwrap_or("0")
            .to_string();
        if let Some(err) = self.not_leader(&rid).or_else(|| self.replica_write(&rid)) {
            self.feed_value(&err).await;
            return;
        }
        let name = value
            .get("name")
            .and_then(Value::as_str)
            .filter(|n| !n.is_empty());
        let offset = value.get("bookmark").and_then(Bookmark::parse);
        let (Some(name), Some(offset)) = (name, offset) else {
            let err = json!({"op":"ERROR","rid":rid,"code":"BAD_SCHEMA","retryable":false,
                "message":"BOOKMARK_ACK needs name and an offset bookmark"});
            self.feed_value(&err).await;
            return;
        };
        let topic = match value.get("topic").and_then(Value::as_str) {
            Some(t) if !t.is_empty() => t.to_string(),
            _ => self.state.topics.default_topic().to_string(),
        };
        if let Some(err) = self.auth_denial(Action::Subscribe, &topic, &rid, None) {
            self.feed_value(&err).await;
            return;
        }
        let Some(eng_arc) = self.engine_or_reply(&topic, &rid).await else {
            return;
        };
        let (generation, committed, durable) = {
            let eng = eng_arc.read().await;
            (
                eng.generation.clone(),
                eng.committed_offset(),
                eng.durable_lane().is_some(),
            )
        };
        let offset = offset.after_offset(committed);
        let store = self.state.bookmarks.clone();
        let stored = store.record(&topic, name, &generation, offset, DurableLane::now_ns());
        let version = store.version();
        if let Err(e) = store.persisted(version).await {
            let err = json!({"op":"ERROR","rid":rid,"code":"BUSY","retryable":true,
                "message":format!("bookmark store: {e}")});
            self.feed_value(&err).await;
            return;
        }
        let repl = self.state.replication.clone();
        repl.notify_appended();
        let mut unconfirmed = None;
        if durable && stored > 0 {
            unconfirmed = repl
                .await_coherent_bookmark(&topic, stored, version, ReceiptLevel::Written)
                .await
                .err();
        } else if durable {
            unconfirmed = repl
                .await_coherent_bookmark(&topic, 0, version, ReceiptLevel::Written)
                .await
                .err();
        }
        let reply = match unconfirmed {
            None => {
                json!({
                    "op":"ACK",
                    "rid":rid,
                    "level":"PERSISTED",
                    "achieved":"WRITTEN",
                    "bookmark":stored.to_string()
                })
            }
            Some(why) => json!({"op":"ERROR","rid":rid,"code":"REPLICATION_TIMEOUT",
                "retryable":true,"bookmark":stored.to_string(),"message":why}),
        };
        self.feed_value(&reply).await;
    }

    async fn handle_subscribe(
        &mut self,
        rid: String,
        sid: String,
        topic: String,
        mode: Option<String>,
        where_expr: Option<String>,
        extras: SubscribeExtras,
    ) {
        self.settle_prepared(&sid).await;
        let duplicate = self.dx.rpc.owns(&sid);
        #[cfg(feature = "native-codecs")]
        let duplicate = duplicate || self.native.subs.contains_key(&sid);
        if duplicate || self.dx.live.handles.contains_key(&sid) {
            self.feed_value(&self.bad_schema(&rid, "duplicate subscription"))
                .await;
            return;
        }
        let open = self.my_sids.len()
            + self.preparing_sids.len()
            + self.dx.live.handles.len()
            + self.dx.rpc.count();
        if open >= self.state.limits.limits.max_subscriptions {
            let err = json!({"op":"ERROR","rid":rid,"code":"NO_SPACE","retryable":true,"message":"session subscription limit"});
            self.feed_value(&err).await;
            return;
        }
        if let Some(message) = extras
            .conflation_error
            .clone()
            .or(extras.conflation_scope_error.clone())
            .or(extras.select_error.clone())
        {
            let err = json!({"op":"ERROR","rid":rid,"code":"BAD_SCHEMA","retryable":false,"message":message});
            self.feed_value(&err).await;
            return;
        }
        let conflated = matches!(mode.as_deref(), Some(m) if m.eq_ignore_ascii_case("latest") || m.eq_ignore_ascii_case("conflated"));
        let default_flush = if extras.conflation_scope == ConflationScope::ReplaceableState {
            DEFAULT_REPLACEABLE_FLUSH_MS
        } else {
            50
        };
        let delivery = if conflated || extras.conflation_ms.is_some() {
            DeliveryMode::LatestOnly {
                flush_ms: extras.conflation_ms.unwrap_or(default_flush),
            }
        } else {
            DeliveryMode::EveryEvent
        };
        let filter = match where_expr {
            Some(expr) => match Filter::parse(&expr) {
                Ok(f) => f,
                Err(_) => {
                    self.feed_value(&error_frame(&rid, ErrorCode::BadFilter, false))
                        .await;
                    return;
                }
            },
            None => Filter::match_all(),
        };
        let topic_name = self.state.topics.canonical_topic(Some(&topic)).to_string();
        if self.state.replication.topic_reads_quarantined(&topic_name) {
            let err = json!({
                "op": "ERROR",
                "rid": rid,
                "code": "NOT_SERVING",
                "retryable": true,
                "message": format!(
                    "topic {topic_name} is awaiting a replacement snapshot after divergence"
                ),
            });
            self.feed_value(&err).await;
            return;
        }
        let protected = is_protected_topic(&topic_name);
        let slow_client = if protected && matches!(delivery, DeliveryMode::LatestOnly { .. }) {
            Err(format!(
                "protected topic {topic_name} cannot be conflated; subscribe without a conflation window"
            ))
        } else {
            match &extras.slow_client {
                Some(v) => SlowClientPolicy::from_json(v, self.state.slow_client)
                    .and_then(|p| p.check_topic(&topic_name)),
                None => Ok(crate::ai_wiring::slow_client_for_topic(
                    &topic_name,
                    self.state.slow_client,
                )),
            }
        };
        let slow_client = match slow_client {
            Ok(p) => p,
            Err(message) => {
                let err = json!({"op":"ERROR","rid":rid,"code":"BAD_SCHEMA","retryable":false,"message":message});
                self.feed_value(&err).await;
                return;
            }
        };
        let Some(eng_arc) = self.engine_or_reply(&topic_name, &rid).await else {
            return;
        };
        let mut request = Subscribe {
            rid,
            sid,
            topic: topic_name,
            engine: eng_arc,
            filter,
            opts: SubscribeOptions {
                delivery,
                delta: extras.delta,
                bookmark: None,
                snapshot: extras.snapshot,
                slow_client,
                slow_client_kick: Some(self.slow_kick.clone()),
                conflation: extras.conflation.clone(),
                conflation_scope: extras.conflation_scope,
                critical_predicate: extras.critical_predicate.clone(),
                select: extras.select.clone(),
            },
            protected,
        };
        if request.sid.starts_with("view:") && !request.engine.read().await.live_views_active() {
            self.preparing_sids.insert(request.sid.clone());
            self.preparing.spawn(async move {
                activate_live_views(&request.engine).await;
                (request, Ok(None))
            });
            return;
        }
        match extras.bookmark {
            None => self.begin_subscribe(request, None, None).await,
            // Nothing to read, and the cut must be taken before the next request.
            Some(Ok(BookmarkSpec::Offset(Bookmark::Now))) => {
                request.opts.bookmark = Some(Bookmark::Now);
                self.begin_subscribe(request, None, None).await;
            }
            Some(spec) => {
                self.preparing_sids.insert(request.sid.clone());
                let state = self.state.clone();
                let name = extras.bookmark_name;
                self.preparing.spawn(async move {
                    let replay = prepare_replay(&state, &request, spec, name).await;
                    (request, replay.map(Some))
                });
            }
        }
    }

    /// Register a subscription whose replay has been read or whose views have been built.
    async fn prepared(
        &mut self,
        done: Result<(Subscribe, Result<Option<Replay>, VoltsError>), tokio::task::JoinError>,
    ) {
        let (mut request, replay) = match done {
            Ok(done) => done,
            Err(e) => {
                tracing::error!("subscribe preparation task: {e}");
                self.broken = true;
                return;
            }
        };
        self.preparing_sids.remove(&request.sid);
        // The entitlement may have been revoked meanwhile.
        if let Some(err) = self.auth_denial(
            Action::Subscribe,
            &request.topic,
            &request.rid,
            Some(&request.sid),
        ) {
            self.feed_value(&err).await;
            return;
        }
        match replay {
            Ok(None) => self.begin_subscribe(request, None, None).await,
            Ok(Some(replay)) => {
                request.opts.bookmark = Some(replay.bookmark);
                self.begin_subscribe(request, replay.wal, Some(replay.permit))
                    .await;
            }
            Err(e) => self.feed_value(&volts_error_frame(&request.rid, &e)).await,
        }
    }

    /// Finish preparing `sid`, so a request about it finds it registered.
    async fn settle_prepared(&mut self, sid: &str) {
        while self.preparing_sids.contains(sid) {
            let Some(done) = self.preparing.join_next().await else {
                break;
            };
            self.prepared(done).await;
        }
    }

    /// Register the subscription at the current cut and send what does not need a scan; the
    /// rest is sent by [`Self::catch_up_step`].
    async fn begin_subscribe(
        &mut self,
        request: Subscribe,
        wal: Option<ReplayCursor>,
        permit: Option<tokio::sync::OwnedSemaphorePermit>,
    ) {
        let Subscribe {
            rid,
            sid,
            topic,
            engine,
            filter,
            opts,
            protected,
        } = request;
        let started = Instant::now();
        let mut held = Duration::ZERO;
        if !protected && !self.my_sids.is_empty() {
            self.demote_batch_handoff().await;
        }
        let live_batch_ok = wal.is_none() && !opts.snapshot;
        if self.session_batch_lane_candidate(&topic, &wal, &opts, protected) {
            self.ensure_batch_handoff(self.state.delivery_queue_capacity);
            if live_batch_ok {
                if let Some(batch) = &mut self.batch_handoff {
                    batch.lane.set_session_ring_producer(true);
                    batch.promoted = true;
                }
            }
        }
        let priority_wire = Self::subscription_needs_priority_wire_sink(&opts, protected);
        let sink = if protected {
            DeliverySink::Wire(self.session_wire_sink(false, true))
        } else if live_batch_ok && self.batch_sink_eligible(&topic) {
            DeliverySink::WireQueue(
                self.batch_handoff
                    .as_ref()
                    .expect("batch handoff")
                    .lane
                    .clone(),
            )
        } else {
            DeliverySink::Wire(self.session_wire_sink(priority_wire, false))
        };
        let begun = {
            let mut eng = engine.write().await;
            let _hold = HoldTimer::start(&mut held);
            let heavy = opts.snapshot && eng.sow_len() >= LARGE_SNAPSHOT_ROWS;
            let run = || eng.subscribe_begin(sid.clone(), filter, opts, &rid, Some(sink), wal);
            if heavy && multi_thread_runtime() {
                tokio::task::block_in_place(run)
            } else {
                run()
            }
        };
        let (frames, scan) = match begun {
            Ok(begun) => begun,
            Err(e) => {
                self.feed_value(&volts_error_frame(&rid, &e)).await;
                return;
            }
        };
        self.my_sids.insert(sid.clone());
        self.sid_topics.insert(sid.clone(), topic.clone());
        if priority_wire {
            self.sid_priority_wire.insert(sid.clone());
        }
        let frames = self.send_pending(frames).await;
        self.state
            .counters
            .transmitted
            .fetch_add(frames, Ordering::Relaxed);
        match scan {
            Some(scan) => self.catching_up.push_back(CatchUp {
                rid,
                sid,
                topic,
                engine,
                scan,
                page: None,
                failed: None,
                _permit: permit,
                started,
                held,
                frames,
            }),
            None => {
                log_subscribed(&sid, &topic, frames, held, started);
                self.try_promote_batch_subscription(&sid).await;
            }
        }
    }

    /// Handle `msg` and what else has arrived, up to the limits of one turn, then write the
    /// replies.
    async fn inbound_turn(&mut self, msg: Option<Result<WsMessage, WsError>>) -> Flow {
        self.turn = Turn::start();
        let mut flow = self.handle_message(msg).await;
        while flow == Flow::Continue && !self.broken {
            if !self.turn.spent() && !self.publish_stage.sink.is_full() {
                if let Some(m) = self.ws.next().now_or_never() {
                    flow = self.handle_message(m).await;
                    continue;
                }
            }
            if self.publish_stage.gather.is_empty() && self.publish_stage.active.is_empty() {
                break;
            }
            let Some(m) = self.progress_independent(true).await else {
                break;
            };
            flow = self.handle_message(m).await;
        }
        // Merely reaching a read budget is not an ordering barrier. Leave
        // strict receipts in the bounded FIFO across publisher-only turns.
        self.flush_independent_publishes().await;
        self.flush_publishes().await;
        if flow == Flow::Close {
            self.drain_all_strict_pending().await;
        }
        self.flush().await;
        flow
    }

    /// One step of the next subscription still catching up. Its own live changes wait in the
    /// engine until the step that ends it, so frames of other subscriptions may be written
    /// between steps.
    async fn catch_up_step(&mut self) {
        if self.catching_up.is_empty() {
            return;
        }
        next_catch_up(&mut self.catching_up).await;
        let Some(mut c) = self.catching_up.pop_front() else {
            return;
        };
        let budget = if c.scan.is_replay() {
            MEMORY_REPLAY_STEP_KEYS
        } else {
            SNAPSHOT_SCAN_STEP_KEYS
        };
        let step = {
            let mut eng = c.engine.write().await;
            let _hold = HoldTimer::start(&mut c.held);
            match c.failed.take() {
                Some(e) => {
                    let _ = eng.abandon_subscription(&c.sid);
                    Err(e)
                }
                None => match eng.take_replay_page(&mut c.scan) {
                    Some(page) => {
                        c.page = Some(tokio::task::spawn_blocking(|| page.read()));
                        Ok((Vec::new(), false))
                    }
                    None => eng.session_step(&mut c.scan, budget),
                },
            }
        };
        match step {
            Ok((frames, done)) => {
                let n = self.send_pending(frames).await;
                c.frames += n;
                self.state
                    .counters
                    .transmitted
                    .fetch_add(n, Ordering::Relaxed);
                if done {
                    self.flush().await;
                    log_subscribed(&c.sid, &c.topic, c.frames, c.held, c.started);
                    self.try_promote_batch_subscription(&c.sid).await;
                } else {
                    self.catching_up.push_back(c);
                }
            }
            Err(e) => {
                self.my_sids.remove(&c.sid);
                self.sid_topics.remove(&c.sid);
                self.sid_priority_wire.remove(&c.sid);
                self.feed_value(&volts_error_frame(&c.rid, &e)).await;
                self.flush().await;
            }
        }
    }

    /// Render and send subscribe frames, flushing after each `ROWS` chunk and whenever
    /// replay frames have buffered [`SEND_PENDING_FLUSH_BYTES`].
    async fn send_pending(&mut self, frames: Vec<PendingFrame>) -> u64 {
        let mut n = 0;
        for mut f in frames {
            n += f.logical_frames();
            let chunk = matches!(f, PendingFrame::Rows { .. });
            match f {
                PendingFrame::DirectReplay { .. } => {
                    while !f.write_pending(&mut self.out, SEND_PENDING_FLUSH_BYTES) {
                        self.flush().await;
                        tokio::task::yield_now().await;
                    }
                }
                other => self.out.push(other.render()),
            }
            if chunk || self.out.buffered_bytes() >= SEND_PENDING_FLUSH_BYTES {
                // Loopback sockets rarely return Pending, so without this a large
                // snapshot renders on one worker without yielding to other sessions.
                self.flush().await;
                tokio::task::yield_now().await;
            }
        }
        // `SNAPSHOT_END` and other small terminal frames are not ROWS chunks; flush them
        // here so subscribers are not blocked until the whole SUBSCRIBE handler returns.
        if !self.out.is_empty() {
            self.flush().await;
        }
        n
    }
}

fn log_subscribed(sid: &str, topic: &str, frames: u64, held: Duration, started: Instant) {
    tracing::debug!(
        sid = %sid,
        topic = %topic,
        frames,
        held_us = held.as_micros() as u64,
        total_us = started.elapsed().as_micros() as u64,
        "subscribe"
    );
}

/// Adds the time from its creation to its drop: created once a lock is held, it measures the
/// hold without the wait for it.
struct HoldTimer<'a> {
    since: Instant,
    total: &'a mut Duration,
}

impl<'a> HoldTimer<'a> {
    fn start(total: &'a mut Duration) -> Self {
        Self {
            since: Instant::now(),
            total,
        }
    }
}

impl Drop for HoldTimer<'_> {
    fn drop(&mut self) {
        *self.total += self.since.elapsed();
    }
}

#[derive(Default)]
struct SubscribeExtras {
    delta: bool,
    bookmark: Option<Result<BookmarkSpec, String>>,
    bookmark_name: Option<String>,
    conflation_ms: Option<u64>,
    conflation: ConflationOptions,
    conflation_error: Option<String>,
    conflation_scope: ConflationScope,
    conflation_scope_error: Option<String>,
    critical_predicate: Option<Value>,
    snapshot: bool,
    slow_client: Option<Value>,
    select: Option<FieldSelect>,
    select_error: Option<String>,
}

impl SubscribeExtras {
    fn from_value(v: &Value) -> Self {
        Self {
            delta: v.get("delta").and_then(|d| d.as_bool()).unwrap_or(false),
            bookmark: v.get("bookmark").map(BookmarkSpec::parse),
            bookmark_name: v
                .get("bookmarkName")
                .and_then(Value::as_str)
                .filter(|n| !n.is_empty())
                .map(str::to_string),
            conflation_ms: None,
            conflation: ConflationOptions::default(),
            conflation_error: None,
            conflation_scope: ConflationScope::default(),
            conflation_scope_error: None,
            critical_predicate: v
                .get("criticalEvent")
                .or_else(|| v.get("criticalPredicate"))
                .cloned(),
            snapshot: v.get("snapshot").and_then(|d| d.as_bool()).unwrap_or(true),
            slow_client: v.get("slowClient").cloned(),
            select: None,
            select_error: None,
        }
        .with_conflation(v)
        .with_select(v)
    }

    fn with_select(mut self, v: &Value) -> Self {
        let Some(raw) = v.get("select") else {
            return self;
        };
        let Some(paths) = raw.as_array() else {
            self.select_error = Some("select must be an array of field paths".into());
            return self;
        };
        let paths: Option<Vec<String>> = paths
            .iter()
            .map(|p| {
                p.as_str()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
            })
            .collect();
        let Some(paths) = paths else {
            self.select_error = Some("select paths must be strings".into());
            return self;
        };
        if paths.is_empty() {
            self.select_error = Some("select must name at least one field".into());
            return self;
        }
        let strict = v
            .get("selectStrict")
            .and_then(Value::as_bool)
            .unwrap_or(true);
        match FieldSelect::negotiate(&paths, strict) {
            Ok(sel) => self.select = Some(sel),
            Err(e) => self.select_error = Some(e),
        }
        self
    }

    /// `conflationMs` (also `conflation_ms` or `conflation: "50ms"`),
    /// `conflationKey` (`"/symbol"` or `["/venue", "/symbol"]`) and `conflationMaxKeys`.
    fn with_conflation(mut self, v: &Value) -> Self {
        let window = ["conflationMs", "conflation_ms", "conflation"]
            .iter()
            .find_map(|name| v.get(*name).map(|w| (*name, w)));
        if let Some((name, w)) = window {
            match parse_conflation_window(w) {
                Ok(ms) => self.conflation_ms = ms,
                Err(e) => self.conflation_error = Some(format!("{name}: {e}")),
            }
        }
        if let Some(k) = v.get("conflationKey").or_else(|| v.get("conflation_key")) {
            let paths: Option<Vec<String>> = match k {
                Value::String(p) => Some(vec![p.clone()]),
                Value::Array(a) => a.iter().map(|p| p.as_str().map(str::to_string)).collect(),
                _ => None,
            };
            match paths {
                Some(p) if !p.is_empty() && p.iter().all(|p| p.starts_with('/') && p.len() > 1) => {
                    self.conflation.key_paths = Some(p);
                }
                _ => {
                    self.conflation_error = Some(
                        "conflationKey must be a field path like \"/symbol\" or a list of them"
                            .into(),
                    )
                }
            }
        }
        if let Some(m) = v.get("conflationMaxKeys") {
            match m.as_u64().filter(|m| *m > 0) {
                Some(m) => self.conflation.max_keys = m as usize,
                None => {
                    self.conflation_error =
                        Some("conflationMaxKeys must be a positive integer".into())
                }
            }
        }
        if let Some(v) = v
            .get("conflationScope")
            .or_else(|| v.get("conflation_scope"))
        {
            match ConflationScope::parse(v) {
                Ok(s) => self.conflation_scope = s,
                Err(e) => self.conflation_scope_error = Some(e),
            }
        }
        if self.conflation_scope == ConflationScope::ReplaceableState
            && self.conflation_ms.is_none()
        {
            self.conflation_ms = Some(DEFAULT_REPLACEABLE_FLUSH_MS);
        }
        if self.conflation.key_paths.is_some() && self.conflation_ms.is_none() {
            self.conflation_ms = Some(50);
        }
        self
    }
}

/// A conflation interval in milliseconds: `50`, `"50"`, `"50ms"`, `"1s"`; `0`, `"none"` or
/// `"off"` turn conflation off.
fn parse_conflation_window(v: &Value) -> Result<Option<u64>, String> {
    let ms = match v {
        Value::Number(n) => n.as_u64().ok_or("must be a non-negative integer")?,
        Value::String(s) => {
            let t = s.trim().to_ascii_lowercase();
            if t == "none" || t == "off" {
                return Ok(None);
            }
            let (num, scale) = if let Some(n) = t.strip_suffix("ms") {
                (n, 1)
            } else if let Some(n) = t.strip_suffix('s') {
                (n, 1_000)
            } else {
                (t.as_str(), 1)
            };
            num.trim()
                .parse::<u64>()
                .map_err(|_| format!("cannot parse interval {s:?}"))?
                .checked_mul(scale)
                .ok_or("interval too large")?
        }
        _ => return Err("must be milliseconds or a duration string".into()),
    };
    if ms > 60_000 {
        return Err("interval above 60000 ms".into());
    }
    Ok((ms > 0).then_some(ms))
}

/// Take a replay slot, resolve the bookmark and read what only the WAL holds.
async fn prepare_replay(
    state: &AppState,
    request: &Subscribe,
    spec: Result<BookmarkSpec, String>,
    name: Option<String>,
) -> Result<Replay, VoltsError> {
    let spec = spec.map_err(bad_bookmark)?;
    let permit = state
        .readers
        .replay_permit()
        .await
        .ok_or_else(|| VoltsError::Coded {
            code: ErrorCode::Busy,
            message: "too many bookmark replays in progress; retry".into(),
            retryable: true,
        })?;
    let bookmark = resolve_bookmark(
        state,
        &request.engine,
        &request.topic,
        spec,
        name.as_deref(),
    )
    .await?;
    let wal = prefetch_wal_replay(&request.engine, bookmark, &request.filter).await?;
    Ok(Replay {
        bookmark,
        wal,
        permit,
    })
}

fn bad_bookmark(message: String) -> VoltsError {
    VoltsError::Coded {
        code: ErrorCode::BadSchema,
        message,
        retryable: false,
    }
}

/// Resolve a subscription's bookmark (named `MOST_RECENT`, timestamp, or offset).
async fn resolve_bookmark(
    state: &AppState,
    engine: &SharedEngine,
    topic: &str,
    spec: BookmarkSpec,
    name: Option<&str>,
) -> Result<Bookmark, VoltsError> {
    match spec {
        BookmarkSpec::Offset(b) => Ok(b),
        BookmarkSpec::MostRecent => {
            let name = name.ok_or_else(|| bad_bookmark("MOST_RECENT needs bookmarkName".into()))?;
            let generation = engine.read().await.generation.clone();
            Ok(match state.bookmarks.get(topic, name, &generation) {
                Some(n) if n > 0 => Bookmark::After(n),
                _ => Bookmark::Epoch,
            })
        }
        BookmarkSpec::Timestamp(ts) => {
            let (hit, lane, committed) = {
                let eng = engine.read().await;
                (
                    eng.bookmark_at_time(ts),
                    eng.durable_lane().cloned(),
                    eng.committed_offset(),
                )
            };
            if let Some(b) = hit {
                return Ok(b);
            }
            let Some(lane) = lane else {
                return Ok(Bookmark::Epoch);
            };
            tokio::task::spawn_blocking(move || lane.bookmark_at_time(ts, committed))
                .await
                .map_err(|e| e.to_string())
                .and_then(|found| found.map_err(|e| e.to_string()))
                .map_err(|e| VoltsError::Coded {
                    code: ErrorCode::Busy,
                    message: format!("timestamp lookup: {e}"),
                    retryable: true,
                })
        }
    }
}

/// Read the first page of a bookmark replay that the topic no longer has in memory, without
/// holding the topic lock.
async fn prefetch_wal_replay(
    engine: &SharedEngine,
    bookmark: Bookmark,
    filter: &Filter,
) -> Result<Option<ReplayCursor>, VoltsError> {
    let page = {
        let eng = engine.read().await;
        eng.first_replay_page(eng.bookmark_after(bookmark), filter)
    };
    match page {
        Some(page) => replay_page_read(tokio::task::spawn_blocking(|| page.read()).await).map(Some),
        None => Ok(None),
    }
}

fn replay_page_read(
    done: Result<Result<ReplayCursor, VoltsError>, tokio::task::JoinError>,
) -> Result<ReplayCursor, VoltsError> {
    done.unwrap_or_else(|e| {
        Err(VoltsError::Coded {
            code: ErrorCode::Busy,
            message: format!("wal replay task: {e}"),
            retryable: true,
        })
    })
}

impl Session {
    async fn handle_subscribe_viewport(&mut self, value: Value) {
        let rid = value
            .get("rid")
            .and_then(Value::as_str)
            .unwrap_or("0")
            .to_string();
        let (sub_id, mut spec) = match parse_subscribe_viewport(&value) {
            Ok(v) => v,
            Err(message) => {
                let err = json!({"op":"ERROR","rid":rid,"code":"BAD_SCHEMA","retryable":false,"message":message});
                self.feed_value(&err).await;
                return;
            }
        };
        let catalog = self.state.topics.list_topics().await;
        let default = self.state.topics.default_topic();
        let pattern = value.get("topic").and_then(Value::as_str);
        spec.topics = resolve_topics(pattern, &spec.topics, &catalog, default);
        // Single-topic native viewports are handled before this legacy path.
        #[cfg(feature = "native-codecs")]
        if spec
            .topics
            .iter()
            .any(|t| self.state.topics.native_topic(t).is_some())
        {
            self.feed_value(
                &json!({"op":"ERROR","rid":rid,"code":"UNSUPPORTED","retryable":false}),
            )
            .await;
            return;
        }
        for topic in &spec.topics {
            if let Some(err) = self.auth_denial(Action::Subscribe, topic, &rid, Some(&sub_id)) {
                self.feed_value(&err).await;
                return;
            }
        }
        if self.viewport_subs.contains(&sub_id)
            || self.my_sids.contains(&sub_id)
            || self.dx.live.handles.contains_key(&sub_id)
            || self.dx.rpc.owns(&sub_id)
        {
            let err = json!({"op":"ERROR","rid":rid,"code":"CONFLICT","retryable":false,"message":"subId already active on this session"});
            self.feed_value(&err).await;
            return;
        }
        let registry = global_registry();
        let index_id = registry.prepare_shared_index(&spec.topics, &spec.filter, &spec.order_by);
        for (i, topic) in spec.topics.iter().enumerate() {
            if let Some(eng) = self.state.topics.existing(Some(topic.as_str())) {
                let eng = eng.read().await;
                registry.rebuild_index(index_id, topic, &eng, i == 0);
            }
        }
        registry.register_topic_feed(spec.topics.clone(), index_id);
        let sid_json: Arc<str> = json_string(&sub_id).into();
        let delivery_sid: Arc<str> = Arc::from(sub_id.as_str());
        let epoch = 1u32;
        let wire = SubscriptionWireIdentity::new(sid_json.clone(), delivery_sid.clone(), epoch);
        let sink = DeliverySink::Wire(self.session_wire_sink(true, false));
        if let Err(message) = registry.subscribe(
            sub_id.clone(),
            spec.clone(),
            wire,
            sid_json,
            delivery_sid,
            epoch,
            sink,
        ) {
            let err = json!({"op":"ERROR","rid":rid,"code":"BAD_SCHEMA","retryable":false,"message":message});
            self.feed_value(&err).await;
            return;
        }
        let refs = registry.window_refs(index_id, spec.offset, spec.limit);
        let mut rows = Vec::with_capacity(refs.len());
        for r in refs {
            let doc = if let Some(eng) = self.state.topics.existing(Some(r.topic.as_ref())) {
                eng.read().await.viewport_row_json(r.key.as_ref())
            } else {
                None
            };
            if let Some(data) = doc {
                rows.push(json!({"topic": &*r.topic, "key": &*r.key, "data": data}));
            }
        }
        let committed = if let Some(eng) = self
            .state
            .topics
            .existing(spec.topics.first().map(String::as_str))
        {
            eng.read().await.committed_offset()
        } else {
            0
        };
        self.feed_value(&json!({"op":"ACCEPTED","rid":rid,"sid":sub_id,"epoch":epoch}))
            .await;
        self.feed_value(&json!({
            "op":"VIEWPORT_BEGIN","rid":rid,"subId":sub_id,"offset":spec.offset,"limit":spec.limit,
            "committedOffset": committed,
        }))
        .await;
        self.feed_value(&json!({"op":"VIEWPORT_ROWS","rid":rid,"subId":sub_id,"rows":rows}))
            .await;
        self.feed_value(&json!({"op":"VIEWPORT_END","rid":rid,"subId":sub_id,"count":rows.len()}))
            .await;
        self.viewport_subs.insert(sub_id);
    }

    async fn handle_move_viewport(&mut self, value: Value) {
        let rid = value
            .get("rid")
            .and_then(Value::as_str)
            .unwrap_or("0")
            .to_string();
        if let Err(message) = parse_move_viewport_keys(&value) {
            let err = json!({"op":"ERROR","rid":rid,"code":"BAD_SCHEMA","retryable":false,"message":message});
            self.feed_value(&err).await;
            return;
        }
        let sub_id = value
            .get("subId")
            .or_else(|| value.get("sub_id"))
            .and_then(Value::as_str)
            .unwrap_or("");
        if !self.viewport_subs.contains(sub_id) {
            let err = json!({"op":"ERROR","rid":rid,"code":"UNKNOWN_SUBSCRIPTION","retryable":false,"message":"unknown viewport subId"});
            self.feed_value(&err).await;
            return;
        }
        let new_offset = value.get("offset").and_then(Value::as_u64).unwrap_or(0) as usize;
        let new_limit = value
            .get("limit")
            .and_then(Value::as_u64)
            .unwrap_or(50)
            .min(10_000) as usize;
        let registry = global_registry();
        let topics = self.state.topics.clone();
        let lookup = move |r: &crate::viewport::RowRef| -> Option<Value> {
            topics.existing(Some(r.topic.as_ref())).and_then(|eng| {
                eng.try_read()
                    .ok()
                    .and_then(|g| g.viewport_row_json(r.key.as_ref()))
            })
        };
        let Some(delta) = registry.move_viewport(sub_id, new_offset, new_limit, lookup) else {
            let err =
                json!({"op":"ERROR","rid":rid,"code":"UNKNOWN_SUBSCRIPTION","retryable":false});
            self.feed_value(&err).await;
            return;
        };
        let frame = wire_viewport_delta(sub_id, &rid, sub_id, &delta);
        self.feed_value(&frame).await;
    }
}

async fn cleanup_connection_subscriptions(
    state: &AppState,
    my_sids: &HashSet<String>,
    sid_topics: &HashMap<String, String>,
) {
    for sid in my_sids {
        let topic = sid_topics.get(sid).map(String::as_str);
        if let Some(eng) = state.topics.existing(topic) {
            eng.write().await.abandon_subscription(sid);
        }
    }
}

/// Offset of an `APPLIED` ack (a new commit), if `ack` is one.
/// Sync-ack failure: the write is committed (and visible) here but no replica confirmed it.
fn replication_timeout(rid: &str, offset: u64, why: &str) -> Value {
    json!({
        "op": "ERROR",
        "rid": rid,
        "code": "REPLICATION_TIMEOUT",
        "retryable": true,
        "offset": offset.to_string(),
        "message": why,
    })
}

/// Strict receipt wait ended without reaching the negotiated floor; the write may still land.
fn local_receipt_indeterminate(
    rid: &str,
    offset: u64,
    achieved: ReceiptLevel,
    required: ReceiptLevel,
) -> Value {
    json!({
        "op": "ERROR",
        "rid": rid,
        "code": "OUTCOME_UNKNOWN",
        "retryable": true,
        "offset": offset.to_string(),
        "achieved": achieved.wire_name(),
        "required": required.wire_name(),
        "message": "local receipt wait ended before the required level was confirmed; \
            reconcile with producer identity before resubmitting",
    })
}

fn error_frame(rid: &str, code: ErrorCode, retryable: bool) -> Value {
    json!({
        "op": "ERROR",
        "rid": rid,
        "code": error_code_str(code),
        "retryable": retryable,
    })
}

fn error_code_str(code: ErrorCode) -> &'static str {
    match code {
        ErrorCode::InvalidFrame => "INVALID_FRAME",
        ErrorCode::UnsupportedVersion => "UNSUPPORTED_VERSION",
        ErrorCode::TooLarge => "TOO_LARGE",
        ErrorCode::BadSchema => "BAD_SCHEMA",
        ErrorCode::BadFilter => "BAD_FILTER",
        ErrorCode::CursorExpired => "CURSOR_EXPIRED",
        ErrorCode::NoSpace => "NO_SPACE",
        ErrorCode::PlanChanged => "PLAN_CHANGED",
        ErrorCode::Busy => "BUSY",
        ErrorCode::CorruptLog => "CORRUPT_LOG",
        ErrorCode::Unsupported => "UNSUPPORTED",
        _ => "UNSUPPORTED",
    }
}

fn volts_error_frame(rid: &str, err: &VoltsError) -> Value {
    let code = match err.code() {
        ErrorCode::InvalidFrame => "INVALID_FRAME",
        ErrorCode::UnsupportedVersion => "UNSUPPORTED_VERSION",
        ErrorCode::TooLarge => "TOO_LARGE",
        ErrorCode::BadSchema => "BAD_SCHEMA",
        ErrorCode::BadFilter => "BAD_FILTER",
        ErrorCode::CursorExpired => "CURSOR_EXPIRED",
        ErrorCode::NoSpace => "NO_SPACE",
        ErrorCode::PlanChanged => "PLAN_CHANGED",
        ErrorCode::NotLeader => "NOT_LEADER",
        ErrorCode::CorruptLog => "CORRUPT_LOG",
        ErrorCode::SequenceConflict => "SEQUENCE_CONFLICT",
        ErrorCode::OutcomeUnknown => "OUTCOME_UNKNOWN",
        other => {
            let s = format!("{other:?}");
            return json!({"op":"ERROR","rid":rid,"code":s.to_uppercase(),"retryable":err.retryable()});
        }
    };
    json!({
        "op": "ERROR",
        "rid": rid,
        "code": code,
        "retryable": err.retryable()
    })
}

/// SIGINT / SIGTERM (Unix): shared by listeners and `main` for ready drain.
pub async fn await_os_shutdown() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    {
        let mut sigterm =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
        tokio::select! {
            _ = ctrl_c => {}
            _ = async {
                if let Some(stream) = sigterm.as_mut() {
                    stream.recv().await;
                }
            } => {}
        }
    }
    #[cfg(not(unix))]
    {
        ctrl_c.await;
    }
}

async fn shutdown_signal(mut shutting_down: watch::Receiver<bool>) {
    tokio::select! {
        _ = await_os_shutdown() => {},
        _ = shutting_down.changed() => {},
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn state(config: BrokerConfig) -> AppState {
        BrokerRuntime::new(config)
            .unwrap()
            .app_state(Arc::new(AtomicBool::new(true)), None)
    }

    #[tokio::test]
    async fn admin_observes_the_websocket_owner_but_keeps_separate_reader_limits() {
        let runtime = BrokerRuntime::new(BrokerConfig::default()).unwrap();
        let ready = Arc::new(AtomicBool::new(true));
        let admin = runtime.app_state(ready.clone(), None);
        let ws = runtime.app_state(ready, None);
        let topic = Arc::<str>::from("owner.test");
        let owner = ws.commit_lanes.lane(&topic);
        assert_eq!(admin.commit_lanes.stats(Some(&topic)).len(), 1);
        assert!(Arc::ptr_eq(&owner, &admin.commit_lanes.lane(&topic)));
        assert!(!Arc::ptr_eq(&admin.readers, &ws.readers));
    }

    #[test]
    fn default_session_keeps_hot_fields_ahead_of_dx_state() {
        use std::mem::{offset_of, size_of};
        assert_eq!(size_of::<Box<dx::Extensions>>(), size_of::<usize>());
        assert!(
            size_of::<Session>() < 2500,
            "default session grew to {} bytes",
            size_of::<Session>()
        );
        assert!(offset_of!(AppState, generation) < offset_of!(AppState, queues));
        assert!(
            offset_of!(crate::engine::Engine, topic_id)
                < offset_of!(crate::engine::Engine, topic_schema)
        );
    }

    #[test]
    fn default_broker_keeps_read_field_allowlists_empty() {
        let config = BrokerConfig::default();
        assert!(config.read_fields.is_empty());
        assert!(!config.transactions);
        assert!(config.work_queues.is_empty());
        assert!(config.query_indexes.is_empty());
        assert!(!config.exact_history);
        let state = state(config);
        assert!(!state.transactions);
        assert!(state.queues.is_empty());
        assert!(!state.exact_history);
    }

    fn queued(key: String, bytes: usize) -> QueuedWriteSlot {
        let data = Some(json!({"qty": 1}));
        Some(QueuedWrite {
            rid: key.clone(),
            write: PreparedWrite::publish(key, data, false, None, None),
            receipt_floor: None,
            producer: None,
            bytes,
            trace_token: None,
        })
    }

    #[tokio::test]
    async fn a_long_run_lets_a_waiting_writer_in_and_keeps_its_order() {
        let state = state(BrokerConfig::default());
        let engine = state.engine.clone();
        // Two writes reach the byte limit of one hold.
        let mut run: Vec<_> = (0..6)
            .map(|i| queued(format!("run{i}"), MAX_HOLD_BYTES / 2))
            .collect();
        run[1].as_mut().unwrap().write =
            PreparedWrite::publish("bad".into(), None, false, None, None);
        let mut results = Vec::new();
        let busy = engine.clone().write_owned().await;
        let rival = {
            let mut commit = std::pin::pin!(commit_run(&engine, &mut run, &mut results));
            let mut rival = std::pin::pin!(async {
                let write =
                    PreparedWrite::publish("rival".into(), Some(json!({})), false, None, None);
                engine.write().await.write(write.unwrap(), None).unwrap()
            });
            assert!(commit.as_mut().now_or_never().is_none());
            assert!(rival.as_mut().now_or_never().is_none());
            drop(busy);
            tokio::join!(commit, rival).1
        };
        assert_eq!(rival.offset, 2, "after the run's first hold");
        let outcome: Vec<_> = results
            .iter()
            .map(|(rid, r)| (rid.as_str(), r.as_ref().map(|a| a.offset).ok()))
            .collect();
        let want = [
            ("run0", Some(1)),
            ("run1", None),
            ("run2", Some(3)),
            ("run3", Some(4)),
            ("run4", Some(5)),
            ("run5", Some(6)),
        ];
        assert_eq!(outcome, want);
        assert!(run.is_empty() && run.capacity() >= 6, "the queue is reused");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn writes_wait_for_a_stuck_disk_without_holding_their_topic() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = BrokerConfig {
            data_dir: Some(dir.path().to_path_buf()),
            ..BrokerConfig::default()
        };
        config.memory.wal_group_commit_bytes = 4 * 1024;
        let state = state(config);
        let orders = state.topics.engine_for(Some("orders-2")).await.unwrap();
        let lane = orders.read().await.durable_lane().unwrap().clone();

        // The first fsync of the lane is stuck; the interval is too long to matter.
        let (release, gate) = std::sync::mpsc::channel::<()>();
        let gate = std::sync::Mutex::new(gate);
        let flusher = crate::wal_sync::WalSyncFlusher::with_runner(
            Duration::from_secs(3_600),
            1,
            state.counters.clone(),
            Arc::new(move |_, job| {
                let _ = gate.lock().unwrap().recv();
                job.run()
            }),
        );
        // Another topic, held by a writer throughout, does not keep the flusher from this one.
        let _held = state.engine.clone().write_owned().await;
        tokio::spawn(flusher.run(state.topics.wal_sync.clone()));

        let pad = "x".repeat(1_024);
        let mut run: Vec<_> = (0..60)
            .map(|i| {
                let mut write = queued(format!("k{i}"), 1_024);
                let data = Some(json!({"pad": pad}));
                write.as_mut().unwrap().write =
                    PreparedWrite::publish(format!("k{i}"), data, false, None, None);
                write
            })
            .collect();
        let writer = {
            let orders = orders.clone();
            tokio::spawn(async move {
                let mut results = Vec::new();
                commit_run(&orders, &mut run, &mut results).await;
                results
            })
        };
        let deadline = Instant::now() + Duration::from_secs(10);
        while !lane.partition.lock().unwrap().wal_sync_behind() {
            assert!(Instant::now() < deadline, "{:?}", lane.wal_sync_stats());
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!writer.is_finished(), "the run waits for the disk");
        let committed = orders
            .try_read()
            .expect("the topic is free meanwhile")
            .committed_offset();
        assert!((1..60).contains(&committed), "{committed}");

        drop(release);
        let results = writer.await.unwrap();
        assert!(results.len() == 60 && results.iter().all(|(_, r)| r.is_ok()));
        let stats = lane.wal_sync_stats();
        assert_eq!((stats.written_through, stats.inline_syncs), (60, 0));
        assert!(stats.background_syncs > 1, "{stats:?}");
    }

    /// `scrape` parks on `extra`'s engine, held by a writer. While it is parked no other
    /// topic's writer may have to wait for it.
    async fn scrape_parks_without_blocking<T>(
        state: &AppState,
        extra: SharedEngine,
        scrape: impl std::future::Future<Output = T>,
    ) -> T {
        let mut scrape = std::pin::pin!(scrape);
        let busy = extra.write_owned().await;
        assert!(
            scrape.as_mut().now_or_never().is_none(),
            "the scrape should be waiting for the busy topic"
        );
        state
            .engine
            .try_write()
            .expect("the default topic stays writable while a scrape waits elsewhere")
            .publish("O1".into(), Some(json!({"qty": 1})), false, None, "r1")
            .unwrap();
        drop(busy);
        tokio::time::timeout(Duration::from_secs(5), scrape)
            .await
            .expect("the scrape finishes once the busy topic frees up")
    }

    #[tokio::test]
    async fn a_scrape_waiting_on_one_topic_never_blocks_another_topics_writer() {
        let state = state(BrokerConfig::default());
        let extra = state.topics.engine_for(Some("trades")).await.unwrap();

        let Json(snapshot) =
            scrape_parks_without_blocking(&state, extra.clone(), metrics(State(state.clone())))
                .await;
        assert_eq!(snapshot.committed, 1, "the write landed mid-scrape");

        let query = Query(TopicQuery { topic: None });
        let Json(stats) =
            scrape_parks_without_blocking(&state, extra, admin_stats(State(state.clone()), query))
                .await;
        assert_eq!(stats["topics"].as_array().unwrap().len(), 2);
    }

    #[test]
    fn slow_close_drain_respects_frame_and_byte_bounds() {
        let (crit_tx, rx_crit) = tokio::sync::mpsc::channel(8);
        let (norm_tx, rx_norm) = tokio::sync::mpsc::channel(8);
        let mut rx = DeliveryRx {
            critical: rx_crit,
            normal: rx_norm,
            batch: WireQueueBatchRx::default(),
            pending_critical: None,
            pending_normal: None,
        };
        crit_tx
            .try_send(OutFrame::from_text("a".repeat(32_768)))
            .unwrap();
        norm_tx
            .try_send(OutFrame::from_text("b".repeat(32_768)))
            .unwrap();
        let mut out = WsOut::default();
        let slice = rx.drain_into(
            &mut out,
            DrainBudget {
                max_frames: 1,
                max_bytes: 40_000,
                critical_reserve: 64 * 1024,
            },
        );
        assert_eq!(slice.frames, 1);
        assert!(slice.critical_bytes > 0);
        assert_eq!(rx.queued_len(), 1);
    }

    #[test]
    fn slow_close_retains_oversized_second_frame_across_drain_slices() {
        let (_crit_tx, rx_crit) = tokio::sync::mpsc::channel(4);
        let (norm_tx, rx_norm) = tokio::sync::mpsc::channel(4);
        let mut rx = DeliveryRx {
            critical: rx_crit,
            normal: rx_norm,
            batch: WireQueueBatchRx::default(),
            pending_critical: None,
            pending_normal: None,
        };
        let budget = DrainBudget {
            max_frames: 256,
            max_bytes: 256 * 1024,
            critical_reserve: 64 * 1024,
        };
        norm_tx
            .try_send(OutFrame::from_text("a".repeat(200 * 1024)))
            .unwrap();
        norm_tx
            .try_send(OutFrame::from_text("b".repeat(100 * 1024)))
            .unwrap();
        let mut out = WsOut::default();
        let slice = rx.drain_into(&mut out, budget);
        assert_eq!(slice.frames, 1);
        assert_eq!(rx.queued_len(), 1);
        let mut out2 = WsOut::default();
        let slice2 = rx.drain_into(&mut out2, budget);
        assert_eq!(slice2.frames, 1);
        assert_eq!(rx.queued_len(), 0);
    }

    #[tokio::test]
    async fn stats_wait_for_a_busy_partition_without_holding_the_engine() {
        let tmp = tempfile::tempdir().unwrap();
        let state = state(BrokerConfig {
            data_dir: Some(tmp.path().into()),
            ..Default::default()
        });
        let lane = state.engine.read().await.durable_lane().unwrap().clone();
        let mut stats = std::pin::pin!(crate::engine::shared_stats(&state.engine));
        // An inline fsync holds the partition lock like this.
        let syncing = lane.partition.lock().unwrap();
        assert!(stats.as_mut().now_or_never().is_none());
        assert!(state.engine.try_write().is_ok());
        drop(syncing);
        assert_eq!(stats.await["durable"]["recoveryStatus"], "clean");
    }

    use crate::ack::{Ack, AckLevel};
    use crate::ack_stream::AckStream;
    use crate::replication::ReplicationState;

    fn sync_pending_entry(
        rid: &str,
        offset: u64,
        ok: bool,
    ) -> (String, u64, Result<Ack, VoltsError>) {
        if ok {
            (
                rid.into(),
                offset,
                Ok(Ack::new(AckLevel::Applied, offset, ReceiptLevel::Written)),
            )
        } else {
            (
                rid.into(),
                offset,
                Err(VoltsError::Coded {
                    code: ErrorCode::BadSchema,
                    message: "fail".into(),
                    retryable: false,
                }),
            )
        }
    }

    fn repl_primary() -> ReplicationState {
        ReplicationState::new(None, None, "ws://c".into(), "ws://a".into(), None)
    }

    fn legacy_partition(
        mut pending: Vec<(String, u64, Result<Ack, VoltsError>)>,
        stream: &AckStream,
        repl: &ReplicationState,
    ) -> ReplicaSyncPendingPlan {
        pending.sort_by_key(|(_, offset, _)| *offset);
        let mut ready = Vec::new();
        while pending.first().is_some_and(|(_, off, ok)| {
            ok.is_ok() && repl.any_replica_confirms(stream, *off, ReceiptLevel::Written)
        }) {
            ready.push(pending.remove(0));
        }
        let max_offset = pending
            .iter()
            .filter_map(|(_, off, ok)| ok.is_ok().then_some(*off))
            .max()
            .unwrap_or(0);
        ReplicaSyncPendingPlan {
            ready,
            wait: pending,
            max_offset,
        }
    }

    #[test]
    fn partition_replica_sync_pending_matches_legacy() {
        let repl = repl_primary();
        let replica = repl.register_replica();
        repl.confirm(replica, "orders", 32, ReceiptLevel::Written);
        let stream = AckStream::data_topic("orders");
        for len in [0usize, 1, 8, 32, 64] {
            let mut batch = Vec::new();
            for i in 0..len {
                batch.push(sync_pending_entry(&format!("r{i}"), (i as u64) + 1, true));
            }
            let legacy = legacy_partition(batch.clone(), &stream, &repl);
            let plan = partition_replica_sync_pending(batch, &stream, &repl);
            assert_eq!(legacy.ready.len(), plan.ready.len(), "len={len} ready");
            assert_eq!(legacy.wait.len(), plan.wait.len(), "len={len} wait");
            assert_eq!(legacy.max_offset, plan.max_offset, "len={len} max");
            for (a, b) in legacy.ready.iter().zip(&plan.ready) {
                assert_eq!(a.0, b.0);
                assert_eq!(a.1, b.1);
            }
        }
    }

    #[test]
    fn partition_replica_sync_pending_half_ready_batch() {
        let repl = repl_primary();
        let replica = repl.register_replica();
        repl.confirm(replica, "t", 4, ReceiptLevel::Written);
        let stream = AckStream::data_topic("t");
        let batch = vec![
            sync_pending_entry("a", 1, true),
            sync_pending_entry("b", 2, true),
            sync_pending_entry("c", 5, true),
            sync_pending_entry("d", 6, true),
        ];
        let plan = partition_replica_sync_pending(batch, &stream, &repl);
        assert_eq!(plan.ready.len(), 2);
        assert_eq!(plan.wait.len(), 2);
        assert_eq!(plan.max_offset, 6);
        assert_eq!(plan.ready[0].0, "a");
        assert_eq!(plan.ready[1].0, "b");
    }

    #[test]
    fn partition_replica_sync_pending_preserves_error_ordering() {
        let repl = repl_primary();
        let replica = repl.register_replica();
        repl.confirm(replica, "t", 10, ReceiptLevel::Written);
        let stream = AckStream::data_topic("t");
        let batch = vec![
            sync_pending_entry("ok", 3, true),
            sync_pending_entry("bad", 3, false),
            sync_pending_entry("late", 9, true),
        ];
        let plan = partition_replica_sync_pending(batch, &stream, &repl);
        assert_eq!(plan.ready.len(), 1);
        assert_eq!(plan.ready[0].0, "ok");
        assert_eq!(plan.wait.len(), 2);
        assert_eq!(plan.wait[0].0, "bad");
        assert_eq!(plan.wait[1].0, "late");
    }

    #[test]
    fn partition_replica_sync_pending_skips_sort_when_monotone() {
        let repl = repl_primary();
        let stream = AckStream::data_topic("t");
        let batch = vec![
            sync_pending_entry("x", 1, true),
            sync_pending_entry("y", 2, false),
            sync_pending_entry("z", 3, true),
        ];
        let plan = partition_replica_sync_pending(batch, &stream, &repl);
        assert_eq!(plan.wait.len(), 3);
        assert_eq!(
            plan.wait
                .iter()
                .map(|(r, _, _)| r.as_str())
                .collect::<Vec<_>>(),
            ["x", "y", "z"]
        );
    }

    async fn wait_for_wal_receipt(
        lane: Arc<DurableLane>,
        offset: u64,
        required: ReceiptLevel,
    ) -> ReceiptLevel {
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut wake = Instant::now() + Duration::from_millis(50);
        loop {
            let progress = lane.receipt_progress().notified();
            tokio::pin!(progress);
            progress.as_mut().enable();
            let achieved = ReceiptLevel::for_wal_offset(&lane.wal_sync_stats(), offset);
            if ReceiptLevel::satisfies(achieved, required) || Instant::now() >= deadline {
                return achieved;
            }
            wake = wake.min(deadline);
            tokio::select! {
                biased;
                _ = &mut progress => {}
                _ = tokio::time::sleep_until(wake) => {
                    wake = Instant::now() + Duration::from_millis(50);
                }
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn strict_local_receipt_wakes_on_wal_sync_without_subscribers() {
        let dir = tempfile::tempdir().unwrap();
        let state = state(BrokerConfig {
            data_dir: Some(dir.path().to_path_buf()),
            ..BrokerConfig::default()
        });
        let eng = state.topics.engine_for(Some("strict")).await.unwrap();
        let lane = eng.read().await.durable_lane().unwrap().clone();
        let mut run = vec![queued("k0".into(), 32)];
        let mut results = Vec::new();
        let durable = commit_run(&eng, &mut run, &mut results).await;
        assert!(durable);
        let offset = results[0].1.as_ref().unwrap().offset;
        let lane_wait = lane.clone();
        let waiter = tokio::spawn(async move {
            wait_for_wal_receipt(lane_wait, offset, ReceiptLevel::Durable).await
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!waiter.is_finished());
        lane.flush_wal().unwrap();
        let achieved = tokio::time::timeout(Duration::from_secs(5), waiter)
            .await
            .expect("wal sync should wake wait")
            .unwrap();
        assert!(
            ReceiptLevel::satisfies(achieved, ReceiptLevel::Durable),
            "{achieved:?}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn strict_local_receipt_barrier_orders_outstanding_waits() {
        let dir = tempfile::tempdir().unwrap();
        let state = state(BrokerConfig {
            data_dir: Some(dir.path().to_path_buf()),
            ..BrokerConfig::default()
        });
        let eng = state.topics.engine_for(Some("barrier")).await.unwrap();
        let lane = eng.read().await.durable_lane().unwrap().clone();
        for count in [1usize, 16, 64] {
            let mut run: Vec<_> = (0..count)
                .map(|i| queued(format!("k{count}-{i}"), 16))
                .collect();
            let mut results = Vec::new();
            commit_run(&eng, &mut run, &mut results).await;
            let offsets: Vec<u64> = results
                .iter()
                .map(|(_, r)| r.as_ref().unwrap().offset)
                .collect();
            let barrier = Arc::new(tokio::sync::Barrier::new(count + 1));
            let mut handles = Vec::new();
            for offset in &offsets {
                let lane = lane.clone();
                let barrier = barrier.clone();
                let offset = *offset;
                handles.push(tokio::spawn(async move {
                    barrier.wait().await;
                    wait_for_wal_receipt(lane, offset, ReceiptLevel::Durable).await
                }));
            }
            barrier.wait().await;
            lane.flush_wal().unwrap();
            let mut achieved = Vec::new();
            for h in handles {
                achieved.push(h.await.unwrap());
            }
            for level in achieved {
                assert!(
                    ReceiptLevel::satisfies(level, ReceiptLevel::Durable),
                    "count={count} {level:?}"
                );
            }
        }
    }

    #[tokio::test(flavor = "current_thread")]
    #[allow(clippy::await_holding_lock)]
    async fn indexed_write_cursor_partial_hold_preserves_fifo_and_o2_buffer() {
        let _guard = crate::runtime_tuning::tuning_env_lock();
        std::env::set_var("VOLTS_BOUNDED_COMMIT_RUNS", "1");
        std::env::set_var("VOLTS_TOPIC_OWNER_TURN_MAX_ITEMS", "3");
        let state = state(BrokerConfig::default());
        let engine = state.engine.clone();
        let mut run: Vec<_> = (0..10).map(|i| queued(format!("r{i}"), 64)).collect();
        let cap_before = run.capacity();
        let mut results = Vec::new();
        commit_run(&engine, &mut run, &mut results).await;
        assert_eq!(results.len(), 10);
        for (i, (rid, result)) in results.iter().enumerate() {
            assert_eq!(rid, &format!("r{i}"));
            assert!(result.is_ok());
        }
        assert!(run.is_empty());
        assert!(run.capacity() >= cap_before.min(crate::topic_commit::RUN_WRITES_CAP));
        std::env::remove_var("VOLTS_BOUNDED_COMMIT_RUNS");
        std::env::remove_var("VOLTS_TOPIC_OWNER_TURN_MAX_ITEMS");
    }

    #[tokio::test(flavor = "current_thread")]
    #[allow(clippy::await_holding_lock)]
    async fn indexed_write_cursor_keeps_error_positions_across_hold_splits() {
        let _guard = crate::runtime_tuning::tuning_env_lock();
        std::env::set_var("VOLTS_BOUNDED_COMMIT_RUNS", "1");
        std::env::set_var("VOLTS_TOPIC_OWNER_TURN_MAX_ITEMS", "2");
        let state = state(BrokerConfig::default());
        let engine = state.engine.clone();
        let bad = VoltsError::coded(ErrorCode::InvalidFrame, "injected", false);
        let mut run = vec![
            queued("ok-0".into(), 64),
            Some(QueuedWrite {
                rid: "bad-1".into(),
                write: Err(bad),
                receipt_floor: None,
                producer: None,
                bytes: 64,
                trace_token: None,
            }),
            queued("ok-2".into(), 64),
            queued("ok-3".into(), 64),
        ];
        let mut results = Vec::new();
        commit_run(&engine, &mut run, &mut results).await;
        assert_eq!(results.len(), 4);
        assert_eq!(results[0].0, "ok-0");
        assert!(results[0].1.is_ok());
        assert_eq!(results[1].0, "bad-1");
        assert!(results[1].1.is_err());
        assert_eq!(results[2].0, "ok-2");
        assert!(results[2].1.is_ok());
        assert_eq!(results[3].0, "ok-3");
        assert!(results[3].1.is_ok());
        assert!(run.is_empty());
        std::env::remove_var("VOLTS_BOUNDED_COMMIT_RUNS");
        std::env::remove_var("VOLTS_TOPIC_OWNER_TURN_MAX_ITEMS");
    }

    #[tokio::test(flavor = "current_thread")]
    #[allow(clippy::await_holding_lock)]
    async fn split_hold_keeps_prepared_errors_at_positions_two_and_five() {
        let _guard = crate::runtime_tuning::tuning_env_lock();
        std::env::set_var("VOLTS_BOUNDED_COMMIT_RUNS", "1");
        std::env::set_var("VOLTS_TOPIC_OWNER_TURN_MAX_ITEMS", "2");
        let state = state(BrokerConfig::default());
        let engine = state.engine.clone();
        let bad = VoltsError::coded(ErrorCode::BadSchema, "missing data", false);
        let mut run = vec![
            queued("r0".into(), 64),
            Some(QueuedWrite {
                rid: "r1".into(),
                write: Err(bad.clone()),
                receipt_floor: None,
                producer: None,
                bytes: 64,
                trace_token: None,
            }),
            queued("r2".into(), 64),
            queued("r3".into(), 64),
            Some(QueuedWrite {
                rid: "r4".into(),
                write: Err(bad),
                receipt_floor: None,
                producer: None,
                bytes: 64,
                trace_token: None,
            }),
            queued("r5".into(), 64),
        ];
        let mut results = Vec::new();
        commit_run(&engine, &mut run, &mut results).await;
        assert_eq!(results.len(), 6);
        assert_eq!(results[0].0, "r0");
        assert_eq!(results[0].1.as_ref().unwrap().offset, 1);
        assert_eq!(results[1].0, "r1");
        assert!(results[1].1.is_err());
        assert_eq!(results[2].0, "r2");
        assert_eq!(results[2].1.as_ref().unwrap().offset, 2);
        assert_eq!(results[3].0, "r3");
        assert_eq!(results[3].1.as_ref().unwrap().offset, 3);
        assert_eq!(results[4].0, "r4");
        assert!(results[4].1.is_err());
        assert_eq!(results[5].0, "r5");
        assert_eq!(results[5].1.as_ref().unwrap().offset, 4);
        std::env::remove_var("VOLTS_BOUNDED_COMMIT_RUNS");
        std::env::remove_var("VOLTS_TOPIC_OWNER_TURN_MAX_ITEMS");
    }
}
