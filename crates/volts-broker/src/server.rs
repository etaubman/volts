use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use crate::cluster::ClusterLeadership;
use std::time::Duration;

use axum::extract::ws::WebSocketUpgrade;
use axum::extract::{Query, State};
use axum::http::{Method, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::{watch, RwLock};
use tokio::time::Instant;
use tower_http::cors::{Any, CorsLayer};
use tracing::info;
use uuid::Uuid;
use volts_model::{DeliveryMode, Filter, OrderRow, PatchOp};
use volts_policy::RuntimeProfileConfig;
use volts_protocol::{
    decode_frame, encode_frame, parse_command, Command, ProtocolLimits, DEFAULT_LIMITS,
    SUBPROTOCOL, WS_PATH,
};
use volts_types::{ErrorCode, VoltsError};

use crate::config::BrokerConfig;
use crate::durable_lane::DurableLane;
use crate::durable_service::{
    load_service_snapshot, persist_service_snapshot, service_snapshot_path,
};
use crate::engine::{Engine, SharedEngine};
use crate::metrics::{CounterSnapshot, Counters};
use crate::reader_isolation::ReaderIsolation;
use crate::service_state::ServiceState;
use crate::topic_registry::TopicRegistry;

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
}

#[derive(Debug, thiserror::Error)]
pub enum BrokerInitError {
    #[error("failed to open durable partition lane: {0}")]
    Durable(#[from] volts_storage::partition::DurableError),
}

fn std_lock_err<T>(err: std::sync::PoisonError<T>) -> std::io::Error {
    std::io::Error::other(err.to_string())
}

#[derive(Clone)]
pub struct BrokerRuntime {
    pub config: BrokerConfig,
    pub engine: SharedEngine,
    pub topics: Arc<TopicRegistry>,
    pub counters: Arc<Counters>,
    pub service: Arc<ServiceState>,
    shutting_down_tx: watch::Sender<bool>,
    _partition_lock: Option<Arc<std::fs::File>>,
}

impl BrokerRuntime {
    pub fn new(config: BrokerConfig) -> Result<Self, BrokerInitError> {
        Self::new_with_lock(config, None)
    }

    pub fn new_with_lock(
        config: BrokerConfig,
        partition_lock: Option<Arc<std::fs::File>>,
    ) -> Result<Self, BrokerInitError> {
        let counters = Arc::new(Counters::default());
        let mut engine = Engine::new(
            config.generation.clone(),
            config.topic_name.clone(),
            config.topic_id.clone(),
            counters.clone(),
            config.volatile_retention_entries,
            config.delivery_queue_capacity,
        );
        let (shutting_down_tx, _shutting_down_rx) = watch::channel(false);
        let service = if let Some(ref data_dir) = config.data_dir {
            let snap = load_service_snapshot(data_dir);
            let lane = DurableLane::open(data_dir, &config.generation)?;
            engine.attach_durable(lane);
            Arc::new(ServiceState::from_snapshot(snap))
        } else {
            Arc::new(ServiceState::default())
        };
        let engine = Arc::new(RwLock::new(engine));
        let topics = Arc::new(TopicRegistry::new(
            config.topic_name.clone(),
            config.topic_id.clone(),
            config.generation.clone(),
            counters.clone(),
            config.volatile_retention_entries,
            config.delivery_queue_capacity,
            config.data_dir.clone(),
            engine.clone(),
        ));
        Ok(Self {
            config,
            engine,
            topics,
            counters,
            service,
            shutting_down_tx,
            _partition_lock: partition_lock,
        })
    }

    pub fn persist_service_state(&self) -> std::io::Result<()> {
        let Some(ref data_dir) = self.config.data_dir else {
            return Ok(());
        };
        let engine = self
            .engine
            .try_read()
            .map_err(|e| std::io::Error::other(format!("engine read lock: {e}")))?;
        let cut = engine.committed_offset();
        let checksum = engine.restore_live_views_checksum(cut);
        let snap = self.service.to_snapshot(&checksum);
        if engine.durable_lane().is_some() {
            let mut d = self.service.derived.lock().map_err(std_lock_err)?;
            d.source_cursor = cut;
            d.published_watermark = engine.live_views.join.published_watermark();
            d.plan_revision = self.service.policy.lock().map_err(std_lock_err)?.revision();
        }
        crate::persist::force_checkpoint_engine(&engine, &self.config.checkpoint_policy)?;
        persist_service_snapshot(&service_snapshot_path(data_dir), &snap)
    }

    /// Checkpoint every topic partition that has been opened (force=true).
    pub async fn checkpoint_all_durable(&self) -> std::io::Result<()> {
        let engines = self.topics.all_engines().await;
        let policy = &self.config.checkpoint_policy;
        for eng_arc in engines {
            let eng = eng_arc.read().await;
            crate::persist::force_checkpoint_engine(&eng, policy)?;
        }
        Ok(())
    }

    pub fn app_state(&self, ready: Arc<AtomicBool>) -> AppState {
        AppState {
            engine: self.engine.clone(),
            topics: self.topics.clone(),
            counters: self.counters.clone(),
            limits: ProtocolLimits::default(),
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
        }
    }

    pub fn mark_shutting_down(&self) {
        let _ = self.shutting_down_tx.send(true);
    }

    pub async fn run_admin(&self, state: AppState) -> anyhow::Result<()> {
        let app = admin_router(state);
        info!("admin listening on {}", self.config.admin_bind);
        let listener = tokio::net::TcpListener::bind(self.config.admin_bind).await?;
        axum::serve(listener, app)
            .with_graceful_shutdown(shutdown_signal(self.shutting_down_tx.subscribe()))
            .await?;
        Ok(())
    }

    pub async fn run_ws(&self, state: AppState) -> anyhow::Result<()> {
        let app = ws_router(state);
        info!("websocket listening on {}", self.config.ws_bind);
        let listener = tokio::net::TcpListener::bind(self.config.ws_bind).await?;
        axum::serve(listener, app)
            .with_graceful_shutdown(shutdown_signal(self.shutting_down_tx.subscribe()))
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
        .route("/readyz", get(readyz))
        .route("/metrics", get(metrics))
        .route("/stats", get(metrics))
        .route("/admin/v1/generation/bump", post(admin_bump_generation))
        .route("/admin/v1/policy", get(admin_policy))
        .route("/admin/v1/audit", get(admin_audit))
        .route("/admin/v1/queues", get(admin_queues))
        .route("/admin/v1/diagnostics", get(admin_diagnostics))
        .route("/admin/v1/cluster", get(admin_cluster))
        .route("/admin/v1/topics", get(admin_topics))
        .route("/admin/v1/sow", get(admin_sow))
        .route("/admin/v1/views", get(admin_views))
        .route("/admin/v1/sql", post(admin_sql))
        .route("/admin/v1/disk-pressure", post(admin_disk_pressure));

    if let Some(dir) = &state.static_ui_dir {
        if dir.exists() {
            router = router.fallback_service(tower_http::services::ServeDir::new(dir));
        }
    }
    router.layer(cors).with_state(state)
}

fn ws_router(state: AppState) -> Router {
    Router::new()
        .route(WS_PATH, get(ws_upgrade))
        .with_state(state)
}

async fn healthz() -> impl IntoResponse {
    (StatusCode::OK, "ok")
}

async fn readyz(State(state): State<AppState>) -> impl IntoResponse {
    if state.ready.load(Ordering::Relaxed) && !*state.shutting_down.borrow() {
        (StatusCode::OK, "ready")
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, "not ready")
    }
}

async fn metrics(State(state): State<AppState>) -> Json<CounterSnapshot> {
    let eng = state.engine.read().await;
    let recovery = if eng.volatile_log.retention_floor() > 0 {
        "catch_up"
    } else {
        "live"
    };
    Json(state.counters.snapshot_with_recovery(
        &eng.generation,
        eng.volatile_log.retention_floor(),
        recovery,
    ))
}

async fn admin_bump_generation(State(state): State<AppState>) -> impl IntoResponse {
    let mut eng = state.engine.write().await;
    let next = format!("g{}", uuid::Uuid::new_v4());
    eng.bump_generation(next);
    Json(json!({"generation": eng.generation, "status": "RESET_REQUIRED"}))
}

async fn admin_policy(State(state): State<AppState>) -> Json<Value> {
    let store = state.service.policy.lock().expect("policy lock");
    Json(json!({
        "revision": store.revision(),
        "epoch": store.epoch().0,
        "profile": format!("{:?}", state.runtime_profile),
    }))
}

async fn admin_audit(State(state): State<AppState>) -> Json<Value> {
    let log = state.service.audit.lock().expect("audit lock");
    Json(json!({
        "entries": log.entries(),
        "chainValid": log.verify_chain(),
    }))
}

async fn admin_queues(State(state): State<AppState>) -> Json<Value> {
    let q = state.service.queue.lock().expect("queue lock");
    let stats = q.stats();
    Json(json!({
        "stats": stats,
        "dlqLen": q.dlq().len(),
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

async fn admin_diagnostics(State(state): State<AppState>) -> Json<Value> {
    let store = state.service.policy.lock().expect("policy lock");
    let runtime_ok = matches!(state.runtime_profile, volts_policy::RuntimeProfile::Dev)
        || state.runtime_profile == volts_policy::RuntimeProfile::ProdHardened;
    Json(json!({
        "policyEpoch": store.epoch().0,
        "runtimeProfile": format!("{:?}", state.runtime_profile),
        "runtimeOk": runtime_ok,
        "tlsRequired": state.runtime_profile == volts_policy::RuntimeProfile::ProdHardened,
    }))
}

#[derive(Deserialize)]
struct TopicQuery {
    topic: Option<String>,
}

async fn admin_topics(State(state): State<AppState>) -> Json<Value> {
    let topics = state.topics.list_topics().await;
    Json(json!({ "topics": topics, "default": state.topics.default_topic() }))
}

#[derive(Deserialize)]
struct SowQuery {
    topic: Option<String>,
    #[serde(rename = "where")]
    where_expr: Option<String>,
    limit: Option<usize>,
}

async fn admin_sow(State(state): State<AppState>, Query(q): Query<SowQuery>) -> Json<Value> {
    let eng = state.topics.engine_for(q.topic.as_deref()).await;
    let guard = eng.read().await;
    let filter = parse_console_filter(q.where_expr.as_deref());
    let limit = q.limit.unwrap_or(500).min(10_000);
    let rows: Vec<Value> = guard
        .state
        .visible_rows(&filter)
        .into_iter()
        .take(limit)
        .map(order_row_json)
        .collect();
    Json(json!({
        "topic": guard.topic_name,
        "rowCount": rows.len(),
        "committedOffset": guard.committed_offset(),
        "rows": rows,
    }))
}

async fn admin_views(State(state): State<AppState>, Query(q): Query<TopicQuery>) -> Json<Value> {
    let eng = state.topics.engine_for(q.topic.as_deref()).await;
    let guard = eng.read().await;
    let lv = &guard.live_views;
    let grouped: Vec<Value> = lv
        .grouped
        .group_aggs()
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
    let joined: Vec<Value> = lv
        .join
        .joined()
        .values()
        .take(2_000)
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
    Json(json!({
        "grouped": grouped,
        "joined": joined,
        "joinLineage": {
            "sourceWatermark": lv.join.source_watermark(),
            "publishedWatermark": lv.join.published_watermark(),
            "stale": lv.join.is_stale(),
            "groupedCompletedWatermark": lv.grouped.completed_watermark(),
            "groupedSourceWatermark": lv.grouped.source_watermark(),
        },
    }))
}

#[derive(Deserialize)]
struct SqlBody {
    sql: String,
    explain: Option<bool>,
    topic: Option<String>,
}

async fn admin_sql(State(state): State<AppState>, Json(body): Json<SqlBody>) -> Json<Value> {
    let eng = state.topics.engine_for(body.topic.as_deref()).await;
    let guard = eng.read().await;
    let started = std::time::Instant::now();
    match run_console_sql(&body.sql, &guard, body.explain.unwrap_or(false)) {
        Ok(v) => {
            let mut out = v;
            if let Some(obj) = out.as_object_mut() {
                obj.insert(
                    "timingMs".into(),
                    json!(started.elapsed().as_secs_f64() * 1000.0),
                );
            }
            Json(out)
        }
        Err(e) => Json(json!({ "error": e, "rows": [], "rowCount": 0 })),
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

fn run_console_sql(sql: &str, eng: &crate::engine::Engine, explain: bool) -> Result<Value, String> {
    let trimmed = sql.trim();
    if trimmed.is_empty() {
        return Err("empty query".into());
    }
    if !trimmed.to_uppercase().starts_with("SELECT") {
        return Err("console SQL is read-only: only SELECT is allowed".into());
    }
    let limit = extract_sql_limit(trimmed).clamp(1, 10_000);
    let filter = parse_console_filter(extract_sql_where(trimmed).as_deref());
    let rows: Vec<Value> = eng
        .state
        .visible_rows(&filter)
        .into_iter()
        .take(limit)
        .map(order_row_json)
        .collect();
    let plan = json!({
        "operator": "IndexedVisibleScan",
        "filter": format!("{filter:?}"),
        "limit": limit,
        "topic": eng.topic_name,
        "committedOffset": eng.committed_offset(),
        "estimatedRows": rows.len(),
    });
    if explain {
        return Ok(json!({
            "mode": "explain",
            "plan": plan,
            "rows": [],
            "rowCount": 0,
        }));
    }
    Ok(json!({
        "mode": "execute",
        "plan": plan,
        "rows": rows,
        "rowCount": rows.len(),
    }))
}

#[derive(Deserialize)]
struct WsQuery {}

async fn ws_upgrade(
    ws: WebSocketUpgrade,
    State(state): State<AppState>,
    Query(_query): Query<WsQuery>,
) -> impl IntoResponse {
    ws.protocols([SUBPROTOCOL])
        .on_upgrade(move |socket| handle_socket(socket, state))
}

async fn handle_socket(socket: axum::extract::ws::WebSocket, state: AppState) {
    let (mut sender, mut receiver) = socket.split();
    let session_id = format!("sess-{}", Uuid::new_v4());
    let mut active = false;
    let hello_deadline = Instant::now() + Duration::from_secs(5);
    let queue_cap = {
        let eng = state.engine.read().await;
        eng.channel_capacity()
    };
    let (delivery_tx, mut delivery_rx) = tokio::sync::mpsc::channel(queue_cap);
    let mut my_sids: HashSet<String> = HashSet::new();
    let mut sid_topics: HashMap<String, String> = HashMap::new();

    let mut heartbeat = tokio::time::interval(tokio::time::Duration::from_secs(2));
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            _ = heartbeat.tick(), if active => {
                let hb = json!({"op":"HEARTBEAT","sessionId": session_id, "generation": state.generation});
                let _ = send_text(&mut sender, &hb).await;
            }
            frame = delivery_rx.recv() => {
                if !active { continue; }
                let Some(frame) = frame else { break };
                let _ = send_text(&mut sender, &frame).await;
                state.counters.transmitted.fetch_add(1, Ordering::Relaxed);
            }
            frame = receiver.next() => {
                let Some(Ok(msg)) = frame else { break };
                if !matches!(msg, axum::extract::ws::Message::Text(_)) {
                    let _ = sender.send(axum::extract::ws::Message::Close(None)).await;
                    break;
                }
                let bytes = match msg {
                    axum::extract::ws::Message::Text(t) => t.into_bytes(),
                    _ => continue,
                };
                state.counters.received.fetch_add(1, Ordering::Relaxed);
                let value = match decode_frame(&state.limits, &bytes) {
                    Ok(v) => v,
                    Err(_) => {
                        state.counters.rejected.fetch_add(1, Ordering::Relaxed);
                        let err = json!({"op":"ERROR","code":"INVALID_FRAME","retryable":false});
                        let _ = send_text(&mut sender, &err).await;
                        let _ = sender.send(axum::extract::ws::Message::Close(None)).await;
                        break;
                    }
                };
                if !active && Instant::now() > hello_deadline {
                    let err = json!({"op":"ERROR","code":"AUTH_EXPIRED","retryable":false});
                    let _ = send_text(&mut sender, &err).await;
                    break;
                }
                if active {
                    if let Some(op) = value.get("op").and_then(|v| v.as_str()) {
                        if op == "RESUME" {
                            let rid = value.get("rid").and_then(|v| v.as_str()).unwrap_or("0");
                            let sid = value.get("sid").and_then(|v| v.as_str()).unwrap_or("");
                            let gen = value
                                .get("generation")
                                .and_then(|v| v.as_str())
                                .unwrap_or(&state.generation);
                            let cursor = value
                                .get("cursor")
                                .and_then(|v| v.get("0"))
                                .and_then(|v| v.as_str())
                                .and_then(|s| s.parse::<u64>().ok())
                                .unwrap_or(0);
                            let topic = sid_topics
                                .get(sid)
                                .cloned()
                                .unwrap_or_else(|| state.topics.default_topic().to_string());
                            let engine = state.topics.engine_for(Some(&topic)).await;
                            let sid_owned = sid.to_string();
                            let gen_owned = gen.to_string();
                            let rid_owned = rid.to_string();
                            match state
                                .readers
                                .try_run_heavy(async move {
                                    let mut eng = engine.write().await;
                                    eng.resume_live(&sid_owned, cursor, &gen_owned, &rid_owned)
                                })
                                .await
                            {
                                Ok(Ok(frames)) => {
                                    for f in frames {
                                        let _ = send_text(&mut sender, &f).await;
                                    }
                                }
                                Ok(Err(e)) => {
                                    let _ = send_text(
                                        &mut sender,
                                        &volts_error_frame(rid, &e),
                                    )
                                    .await;
                                }
                                Err(()) => {
                                    let err = json!({
                                        "op": "ERROR",
                                        "code": "BUSY",
                                        "retryable": true,
                                        "message": "heavy reader shed"
                                    });
                                    let _ = send_text(&mut sender, &err).await;
                                }
                            }
                            continue;
                        }
                    }
                }

                let cmd = match parse_command(&value) {
                    Ok(c) => c,
                    Err(_) => {
                        state.counters.rejected.fetch_add(1, Ordering::Relaxed);
                        let rid = value.get("rid").and_then(|v| v.as_str()).unwrap_or("0");
                        let err = error_frame(rid, ErrorCode::InvalidFrame, false);
                        let _ = send_text(&mut sender, &err).await;
                        continue;
                    }
                };
                if value.get("op").and_then(|v| v.as_str()) == Some("BATCH") {
                    if !active {
                        break;
                    }
                    let rid = value
                        .get("rid")
                        .and_then(|v| v.as_str())
                        .unwrap_or("0")
                        .to_string();
                    let entries = value
                        .get("entries")
                        .and_then(|v| v.as_array())
                        .cloned()
                        .unwrap_or_default();
                    if entries.len() > state.limits.limits.max_batch_entries {
                        state.counters.rejected.fetch_add(1, Ordering::Relaxed);
                        let _ = send_text(&mut sender, &error_frame(&rid, ErrorCode::TooLarge, false)).await;
                        continue;
                    }
                    for entry in entries {
                        if let Ok(Command::Publish {
                            rid,
                            topic,
                            key,
                            data,
                            delete,
                            expected_version,
                        }) = parse_command(&entry)
                        {
                            let expected = expected_version
                                .as_deref()
                                .and_then(|s| s.parse().ok());
                            let eng_arc = state.topics.engine_for(Some(&topic)).await;
                            let ack = {
                                let mut eng = eng_arc.write().await;
                                eng.publish(
                                    key,
                                    data,
                                    delete.unwrap_or(false),
                                    expected,
                                    &rid,
                                )
                            };
                            match ack {
                                Ok(ack) => {
                                    let _ = send_text(&mut sender, &ack).await;
                                    let _ =
                                        crate::persist::persist_app_state(&state, &eng_arc).await;
                                }
                                Err(e) => {
                                    let _ = send_text(&mut sender, &volts_error_frame(&rid, &e)).await;
                                }
                            }
                        }
                    }
                    let _ = send_text(
                        &mut sender,
                        &json!({"op":"ACK","rid":rid,"level":"RECEIVED"}),
                    )
                    .await;
                    continue;
                }

                match cmd {
                    Command::Hello { rid, versions, client: _, capabilities } => {
                        if active {
                            continue;
                        }
                        if let Some(cluster) = &state.cluster {
                            if !cluster.is_leader() {
                                let err = json!({
                                    "op": "ERROR",
                                    "rid": rid,
                                    "code": "NOT_LEADER",
                                    "retryable": true,
                                    "leaderWs": cluster.leader_ws_url(),
                                });
                                let _ = send_text(&mut sender, &err).await;
                                continue;
                            }
                        }
                        if !versions.contains(&1) {
                            let err = json!({"op":"ERROR","rid":rid,"code":"UNSUPPORTED_VERSION","retryable":false});
                            let _ = send_text(&mut sender, &err).await;
                            continue;
                        }
                        let policy_epoch = state
                            .service
                            .policy
                            .lock()
                            .expect("policy lock")
                            .epoch()
                            .0;
                        let welcome = json!({
                            "op": "WELCOME",
                            "rid": rid,
                            "version": 1,
                            "sessionId": session_id,
                            "generation": state.generation,
                            "capabilities": capabilities,
                            "limits": {
                                "maxFrameBytes": DEFAULT_LIMITS.max_frame_bytes,
                                "maxPayloadBytes": DEFAULT_LIMITS.max_payload_bytes,
                                "maxBatchEntries": DEFAULT_LIMITS.max_batch_entries,
                                "maxNesting": DEFAULT_LIMITS.max_nesting,
                                "maxSubscriptions": DEFAULT_LIMITS.max_subscriptions
                            },
                            "heartbeatSecs": 2,
                            "policyEpoch": policy_epoch
                        });
                        let _ = send_text(&mut sender, &welcome).await;
                        active = true;
                        state.counters.transmitted.fetch_add(1, Ordering::Relaxed);
                    }
                    Command::Ping { rid } => {
                        if !active { break; }
                        let pong = json!({"op":"PONG","rid":rid});
                        let _ = send_text(&mut sender, &pong).await;
                    }
                    Command::Close { rid, reason: _ } => {
                        let end = json!({"op":"END","rid":rid});
                        let _ = send_text(&mut sender, &end).await;
                        break;
                    }
                    Command::Publish {
                        rid,
                        topic,
                        key,
                        data,
                        delete,
                        expected_version,
                    } => {
                        if !active { break; }
                        if let Some(cluster) = &state.cluster {
                            if !cluster.is_leader() {
                                let err = json!({
                                    "op": "ERROR",
                                    "rid": rid,
                                    "code": "NOT_LEADER",
                                    "retryable": true,
                                    "leaderWs": cluster.leader_ws_url(),
                                });
                                let _ = send_text(&mut sender, &err).await;
                                continue;
                            }
                        }
                        if state.disk_pressure.load(Ordering::Relaxed) {
                            state.counters.rejected.fetch_add(1, Ordering::Relaxed);
                            let err = json!({
                                "op": "ERROR",
                                "rid": rid,
                                "code": "DISK_PRESSURE",
                                "retryable": true,
                            });
                            let _ = send_text(&mut sender, &err).await;
                            continue;
                        }
                        let expected = expected_version
                            .as_deref()
                            .and_then(|s| s.parse().ok());
                        let eng_arc = state.topics.engine_for(Some(&topic)).await;
                        let result = {
                            let mut eng = eng_arc.write().await;
                            eng.publish(key, data, delete.unwrap_or(false), expected, &rid)
                        };
                        match result {
                            Ok(ack) => {
                                let _ = send_text(&mut sender, &ack).await;
                                state.counters.transmitted.fetch_add(1, Ordering::Relaxed);
                                let _ =
                                    crate::persist::persist_app_state(&state, &eng_arc).await;
                            }
                            Err(e) => {
                                state.counters.rejected.fetch_add(1, Ordering::Relaxed);
                                let _ = send_text(&mut sender, &volts_error_frame(&rid, &e)).await;
                            }
                        }
                    }
                    Command::Patch {
                        rid,
                        topic,
                        key,
                        base_version,
                        ops,
                        expected_version,
                    } => {
                        if !active { break; }
                        let base = base_version.parse::<u64>().unwrap_or(0);
                        let expected = expected_version
                            .as_deref()
                            .and_then(|s| s.parse().ok());
                        let parsed_ops: Vec<PatchOp> = ops
                            .iter()
                            .filter_map(|v| serde_json::from_value(v.clone()).ok())
                            .collect();
                        let eng_arc = state.topics.engine_for(Some(&topic)).await;
                        let patch_result = {
                            let mut eng = eng_arc.write().await;
                            eng.patch(key, base, parsed_ops, expected, &rid)
                        };
                        match patch_result {
                            Ok(ack) => {
                                let _ = send_text(&mut sender, &ack).await;
                                let _ =
                                    crate::persist::persist_app_state(&state, &eng_arc).await;
                            }
                            Err(e) => {
                                let _ = send_text(&mut sender, &volts_error_frame(&rid, &e)).await;
                            }
                        }
                    }
                    Command::Subscribe { rid, sid, topic, mode, r#where, select: _ } => {
                        if !active { break; }
                        let delivery = match mode.as_deref() {
                            Some(m) if m.eq_ignore_ascii_case("latest") || m.eq_ignore_ascii_case("conflated") => {
                                DeliveryMode::LatestOnly { flush_ms: 50 }
                            }
                            _ => DeliveryMode::EveryEvent,
                        };
                        let filter = match r#where {
                            Some(expr) => match Filter::parse(&expr) {
                                Ok(f) => f,
                                Err(_) => {
                                    let err = error_frame(&rid, ErrorCode::BadFilter, false);
                                    let _ = send_text(&mut sender, &err).await;
                                    continue;
                                }
                            },
                            None => Filter::match_all(),
                        };
                        let topic_name = if topic.is_empty() {
                            state.topics.default_topic().to_string()
                        } else {
                            topic.clone()
                        };
                        let eng_arc = state.topics.engine_for(Some(&topic_name)).await;
                        let sub_result = {
                            let mut eng = eng_arc.write().await;
                            eng.add_subscription(sid.clone(), filter, delivery, &rid)
                        };
                        match sub_result {
                            Ok(frames) => {
                                my_sids.insert(sid.clone());
                                sid_topics.insert(sid.clone(), topic_name);
                                let mut eng = eng_arc.write().await;
                                eng.register_delivery(&sid, delivery_tx.clone());
                                for f in frames {
                                    let _ = send_text(&mut sender, &f).await;
                                    state.counters.transmitted.fetch_add(1, Ordering::Relaxed);
                                }
                            }
                            Err(e) => {
                                let _ = send_text(&mut sender, &volts_error_frame(&rid, &e)).await;
                            }
                        }
                    }
                    Command::Unsubscribe { rid, sid, epoch } => {
                        if !active { break; }
                        let topic = sid_topics
                            .get(&sid)
                            .cloned()
                            .unwrap_or_else(|| state.topics.default_topic().to_string());
                        let eng_arc = state.topics.engine_for(Some(&topic)).await;
                        let unsub_result = {
                            let mut eng = eng_arc.write().await;
                            eng.unsubscribe(&sid, epoch)
                        };
                        match unsub_result {
                            Ok(Some(end)) => {
                                my_sids.remove(&sid);
                                sid_topics.remove(&sid);
                                let _ = send_text(&mut sender, &end).await;
                                let _ = send_text(&mut sender, &json!({"op":"ACK","rid":rid})).await;
                            }
                            Ok(None) => {
                                let _ = send_text(&mut sender, &error_frame(&rid, ErrorCode::BadSchema, false)).await;
                            }
                            Err(e) => {
                                let _ = send_text(&mut sender, &volts_error_frame(&rid, &e)).await;
                            }
                        }
                    }
                }
            }
        }
    }

    cleanup_connection_subscriptions(&state, &my_sids, &sid_topics).await;
}

async fn cleanup_connection_subscriptions(
    state: &AppState,
    my_sids: &HashSet<String>,
    sid_topics: &HashMap<String, String>,
) {
    for sid in my_sids {
        let topic = sid_topics
            .get(sid)
            .cloned()
            .unwrap_or_else(|| state.topics.default_topic().to_string());
        let eng_arc = state.topics.engine_for(Some(&topic)).await;
        let mut eng = eng_arc.write().await;
        eng.abandon_subscription(sid);
    }
}

async fn send_text(
    sender: &mut futures_util::stream::SplitSink<
        axum::extract::ws::WebSocket,
        axum::extract::ws::Message,
    >,
    value: &Value,
) -> Result<(), ()> {
    let text = encode_frame(value).map_err(|_| ())?;
    sender
        .send(axum::extract::ws::Message::Text(text))
        .await
        .map_err(|_| ())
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

async fn shutdown_signal(mut shutting_down: watch::Receiver<bool>) {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    tokio::select! {
        _ = ctrl_c => {},
        _ = shutting_down.changed() => {},
    }
}
