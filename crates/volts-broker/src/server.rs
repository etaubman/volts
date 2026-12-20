use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::extract::ws::WebSocketUpgrade;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::get;
use axum::{Json, Router};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::{watch, RwLock};
use tokio::time::Instant;
use tracing::info;
use uuid::Uuid;
use volts_model::Filter;
use volts_protocol::{
    decode_frame, encode_frame, parse_command, Command, ProtocolLimits, DEFAULT_LIMITS,
    SUBPROTOCOL, WS_PATH,
};
use volts_types::{ErrorCode, VoltsError};

use crate::config::BrokerConfig;
use crate::engine::{Engine, SharedEngine};
use crate::metrics::{CounterSnapshot, Counters};

#[derive(Clone)]
pub struct AppState {
    pub engine: SharedEngine,
    pub counters: Arc<Counters>,
    pub limits: ProtocolLimits,
    pub generation: String,
    pub ready: Arc<AtomicBool>,
    pub shutting_down: watch::Receiver<bool>,
}

#[derive(Clone)]
pub struct BrokerRuntime {
    pub config: BrokerConfig,
    pub engine: SharedEngine,
    pub counters: Arc<Counters>,
    shutting_down_tx: watch::Sender<bool>,
}

impl BrokerRuntime {
    pub fn new(config: BrokerConfig) -> Self {
        let counters = Arc::new(Counters::default());
        let engine = Engine::new(
            config.generation.clone(),
            config.topic_name.clone(),
            config.topic_id.clone(),
            counters.clone(),
        );
        let engine = Arc::new(RwLock::new(engine));
        let (shutting_down_tx, _shutting_down_rx) = watch::channel(false);
        Self {
            config,
            engine,
            counters,
            shutting_down_tx,
        }
    }

    pub fn app_state(&self, ready: Arc<AtomicBool>) -> AppState {
        AppState {
            engine: self.engine.clone(),
            counters: self.counters.clone(),
            limits: ProtocolLimits::default(),
            generation: self.config.generation.clone(),
            ready,
            shutting_down: self.shutting_down_tx.subscribe(),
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

fn admin_router(state: AppState) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/metrics", get(metrics))
        .route("/stats", get(metrics))
        .with_state(state)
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
    Json(state.counters.snapshot())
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
    let (delivery_tx, mut delivery_rx) = tokio::sync::mpsc::unbounded_channel();
    let mut my_sids: HashSet<String> = HashSet::new();

    loop {
        tokio::select! {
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
                        if let Ok(Command::Publish { rid, key, data, delete, .. }) =
                            parse_command(&entry)
                        {
                            let mut eng = state.engine.write().await;
                            match eng.publish(key, data, delete.unwrap_or(false), &rid) {
                                Ok(ack) => {
                                    let _ = send_text(&mut sender, &ack).await;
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
                        if !versions.contains(&1) {
                            let err = json!({"op":"ERROR","rid":rid,"code":"UNSUPPORTED_VERSION","retryable":false});
                            let _ = send_text(&mut sender, &err).await;
                            continue;
                        }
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
                            "policyEpoch": 1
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
                    Command::Publish { rid, topic: _, key, data, delete } => {
                        if !active { break; }
                        let mut eng = state.engine.write().await;
                        match eng.publish(key, data, delete.unwrap_or(false), &rid) {
                            Ok(ack) => {
                                let _ = send_text(&mut sender, &ack).await;
                                state.counters.transmitted.fetch_add(1, Ordering::Relaxed);
                            }
                            Err(e) => {
                                state.counters.rejected.fetch_add(1, Ordering::Relaxed);
                                let _ = send_text(&mut sender, &volts_error_frame(&rid, &e)).await;
                            }
                        }
                    }
                    Command::Subscribe { rid, sid, topic: _, mode: _, r#where, select: _ } => {
                        if !active { break; }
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
                        let mut eng = state.engine.write().await;
                        match eng.add_subscription(sid.clone(), filter, &rid) {
                            Ok(frames) => {
                                my_sids.insert(sid.clone());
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
                        let mut eng = state.engine.write().await;
                        match eng.unsubscribe(&sid, epoch) {
                            Ok(Some(end)) => {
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
