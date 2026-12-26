//! Live auth revocation: revoking or narrowing a token, principal, role or topic grant is
//! enforced on sessions and subscriptions that are already open (no reconnect needed),
//! later publishes and subscribes are refused with `AUTH_REVOKED`, and every change is
//! audited and counted. Includes a publisher racing the revocation, and restart
//! durability of revocations.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::task::JoinHandle;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use volts_broker::{BrokerConfig, BrokerRuntime};
use volts_policy::{PrincipalSpec, Role};

type Ws =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

struct Broker {
    url: String,
    admin_port: u16,
    tasks: Vec<JoinHandle<anyhow::Result<()>>>,
}

impl Drop for Broker {
    fn drop(&mut self) {
        for t in &self.tasks {
            t.abort();
        }
    }
}

/// Held from picking a broker's ports until it has bound them, so that brokers starting in
/// parallel tests cannot be handed the same port.
static STARTING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn principal(id: &str, roles: &[Role], topics: &[&str], token: &str) -> PrincipalSpec {
    PrincipalSpec {
        id: id.into(),
        tenant: "desk".into(),
        roles: roles.to_vec(),
        topics: topics.iter().map(|t| t.to_string()).collect(),
        tokens: vec![token.into()],
        token_sha256: vec![],
    }
}

fn principals() -> Vec<PrincipalSpec> {
    vec![
        principal(
            "trader",
            &[Role::Reader, Role::Writer],
            &["orders", "fx.*"],
            "t-trader",
        ),
        principal("viewer", &[Role::Reader], &["*"], "t-viewer"),
        principal("feed", &[Role::Writer], &["*"], "t-feed"),
    ]
}

async fn start(data_dir: Option<&Path>, auth: Option<Vec<PrincipalSpec>>) -> Broker {
    let _starting = STARTING.lock().await;
    let (ws_port, admin_port) = (free_port(), free_port());
    let config = BrokerConfig {
        ws_bind: format!("127.0.0.1:{ws_port}").parse().unwrap(),
        admin_bind: format!("127.0.0.1:{admin_port}").parse().unwrap(),
        data_dir: data_dir.map(Path::to_path_buf),
        auth_principals: auth,
        delivery_queue_capacity: 1 << 14,
        ..Default::default()
    };
    let rt = Arc::new(BrokerRuntime::new(config).unwrap());
    let ws_state = rt.app_state(Arc::new(AtomicBool::new(true)), None);
    let admin_state = rt.app_state(Arc::new(AtomicBool::new(true)), None);
    let ws_rt = rt.clone();
    let tasks = vec![
        tokio::spawn(async move { ws_rt.run_ws(ws_state).await }),
        tokio::spawn(async move { rt.run_admin(admin_state).await }),
    ];
    tokio::time::sleep(Duration::from_millis(150)).await;
    Broker {
        url: format!("ws://127.0.0.1:{ws_port}/v1/ws"),
        admin_port,
        tasks,
    }
}

fn http(port: u16, method: &str, path: &str, body: Option<&Value>) -> (u16, Value) {
    let body = body.map(Value::to_string).unwrap_or_default();
    let mut stream = TcpStream::connect(format!("127.0.0.1:{port}")).expect("connect admin");
    stream
        .write_all(
            format!(
                "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        )
        .unwrap();
    let mut buf = String::new();
    stream.read_to_string(&mut buf).ok();
    let status = buf
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let reply = buf.split("\r\n\r\n").nth(1).unwrap_or("").trim();
    (status, serde_json::from_str(reply).unwrap_or(Value::Null))
}

/// `POST` from a blocking thread, so the broker keeps running on this runtime.
async fn admin_post(broker: &Broker, path: &str, body: Value) -> Value {
    let (port, path) = (broker.admin_port, path.to_string());
    let (status, reply) =
        tokio::task::spawn_blocking(move || http(port, "POST", &path, Some(&body)))
            .await
            .unwrap();
    assert_eq!(status, 200, "{reply}");
    reply
}

async fn admin_get(broker: &Broker, path: &str) -> Value {
    let (port, path) = (broker.admin_port, path.to_string());
    tokio::task::spawn_blocking(move || http(port, "GET", &path, None).1)
        .await
        .unwrap()
}

async fn send(ws: &mut Ws, v: Value) {
    ws.send(Message::Text(v.to_string())).await.unwrap();
}

/// Next non-heartbeat frame; `None` once the session is closed. Panics after 5 s without
/// one (heartbeats do not extend it).
async fn next(ws: &mut Ws) -> Option<Value> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let msg = tokio::time::timeout_at(deadline, ws.next())
            .await
            .expect("frame within 5 s");
        match msg {
            Some(Ok(Message::Text(t))) => {
                let v: Value = serde_json::from_str(&t).unwrap();
                if v["op"] != "HEARTBEAT" {
                    return Some(v);
                }
            }
            Some(Ok(Message::Close(_))) | Some(Err(_)) | None => return None,
            Some(Ok(_)) => {}
        }
    }
}

/// Frames until (and including) the first matching `pred`.
async fn until(ws: &mut Ws, mut pred: impl FnMut(&Value) -> bool) -> Vec<Value> {
    let mut seen = Vec::new();
    loop {
        let v = next(ws).await.expect("session open");
        let done = pred(&v);
        seen.push(v);
        if done {
            return seen;
        }
    }
}

async fn hello_reply(url: &str, token: Option<&str>) -> (Ws, Value) {
    let (mut ws, _) = connect_async(url).await.unwrap();
    let mut frame = json!({"op":"HELLO","rid":"h","versions":[1]});
    if let Some(t) = token {
        frame["token"] = json!(t);
    }
    send(&mut ws, frame).await;
    let reply = next(&mut ws).await.expect("HELLO reply");
    (ws, reply)
}

async fn session(url: &str, token: Option<&str>) -> Ws {
    let (ws, reply) = hello_reply(url, token).await;
    assert_eq!(reply["op"], "WELCOME", "{reply}");
    ws
}

async fn subscribe(ws: &mut Ws, sid: &str, topic: &str) {
    send(
        ws,
        json!({"op":"SUBSCRIBE","rid":format!("s-{sid}"),"sid":sid,"topic":topic,
            "mode":"snapshot_live"}),
    )
    .await;
    let frames = until(ws, |v| v["op"] == "SNAPSHOT_END" || v["op"] == "ERROR").await;
    let last = frames.last().unwrap();
    assert_eq!(last["op"], "SNAPSHOT_END", "{last}");
}

async fn request(ws: &mut Ws, frame: Value) -> Value {
    let rid = frame["rid"].clone();
    send(ws, frame).await;
    until(ws, |v| v["rid"] == rid).await.pop().unwrap()
}

fn publish_frame(rid: &str, topic: &str, key: &str) -> Value {
    json!({"op":"PUBLISH","rid":rid,"topic":topic,"key":key,"data":{"key":key}})
}

/// The broker closes the session (after any final frames).
async fn closed(ws: &mut Ws) -> Vec<Value> {
    let mut rest = Vec::new();
    while let Some(v) = next(ws).await {
        rest.push(v);
    }
    rest
}

fn audit_actions(audit: &Value) -> Vec<String> {
    audit["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["action"].as_str().unwrap().to_string())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hello_requires_a_valid_token_once_auth_is_configured() {
    let broker = start(None, Some(principals())).await;
    for (token, reason) in [(None, "token_required"), (Some("nope"), "unknown_token")] {
        let (mut ws, reply) = hello_reply(&broker.url, token).await;
        assert_eq!(reply["code"], "AUTH_FAILED", "{reply}");
        assert_eq!(reply["reason"], reason);
        assert_eq!(reply["retryable"], false);
        assert!(closed(&mut ws).await.is_empty());
    }
    let (_ws, welcome) = hello_reply(&broker.url, Some("t-trader")).await;
    assert_eq!(welcome["op"], "WELCOME");
    assert_eq!(welcome["principal"], "trader");

    let mut viewer = session(&broker.url, Some("t-viewer")).await;
    let err = request(&mut viewer, publish_frame("p", "orders", "K")).await;
    assert_eq!(err["code"], "NOT_ENTITLED", "never granted: {err}");
    assert_eq!(err["reason"], "role_not_granted");
    let stats = admin_get(&broker, "/admin/v1/auth").await;
    assert_eq!(stats["counters"]["hello_denied"], 2, "{stats}");
    assert_eq!(stats["counters"]["publish_denied"], 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn topic_revocation_ends_a_live_subscription_while_a_publisher_races_it() {
    let broker = start(None, Some(principals())).await;
    let mut trader = session(&broker.url, Some("t-trader")).await;
    subscribe(&mut trader, "o", "orders").await;
    subscribe(&mut trader, "f", "fx.spot").await;

    // A feed keeps writing both topics through the revocation.
    let stop = Arc::new(AtomicBool::new(false));
    let written_after = Arc::new(AtomicU64::new(0));
    let revoked_at = Arc::new(AtomicBool::new(false));
    let feed = {
        let (url, stop, written_after, revoked_at) = (
            broker.url.clone(),
            stop.clone(),
            written_after.clone(),
            revoked_at.clone(),
        );
        tokio::spawn(async move {
            let mut ws = session(&url, Some("t-feed")).await;
            let mut n = 0u64;
            while !stop.load(Ordering::Acquire) {
                let after = revoked_at.load(Ordering::Acquire);
                for topic in ["orders", "fx.spot"] {
                    let ack = request(
                        &mut ws,
                        publish_frame(&format!("w{n}"), topic, &format!("K{n}")),
                    )
                    .await;
                    assert_eq!(ack["op"], "ACK", "{ack}");
                }
                if after {
                    written_after.fetch_add(1, Ordering::Relaxed);
                }
                n += 1;
            }
        })
    };
    until(&mut trader, |v| v["op"] == "UPSERT" && v["sid"] == "f").await;

    let reply = admin_post(
        &broker,
        "/admin/v1/auth/revoke",
        json!({"kind":"topic","principal":"trader","topic":"fx.*"}),
    )
    .await;
    revoked_at.store(true, Ordering::Release);
    assert_eq!(reply["enforced"], true, "{reply}");
    assert_eq!(reply["sessionsPending"], 0);
    assert_eq!(reply["subscriptionsRevoked"], 1);
    assert_eq!(reply["sessionsRevoked"], 0);

    let frames = until(&mut trader, |v| v["op"] == "ERROR" && v["sid"] == "f").await;
    let err = frames.last().unwrap();
    assert_eq!(err["code"], "AUTH_REVOKED", "{err}");
    assert_eq!(err["reason"], "topic_not_entitled");
    assert_eq!(err["topic"], "fx.spot");

    // Writes committed after the revocation returned keep reaching `orders` only.
    let mut after = Vec::new();
    while written_after.load(Ordering::Relaxed) < 20 {
        after.push(next(&mut trader).await.expect("session open"));
    }
    stop.store(true, Ordering::Release);
    feed.await.unwrap();
    // Not `request`: the frames ahead of the reply count too.
    send(&mut trader, publish_frame("m", "orders", "MARK")).await;
    after.extend(until(&mut trader, |v| v["rid"] == "m").await);
    let marker = after.last().unwrap();
    assert_eq!(marker["op"], "ACK", "orders is still writable: {marker}");
    if !after.iter().any(|v| v["key"] == "MARK") {
        after.extend(until(&mut trader, |v| v["op"] == "UPSERT" && v["key"] == "MARK").await);
    }
    assert!(
        after.iter().all(|v| v["sid"] != "f"),
        "no frame for the revoked subscription after its AUTH_REVOKED"
    );
    assert!(
        after.iter().filter(|v| v["sid"] == "o").count() >= 20,
        "the entitled subscription kept streaming"
    );

    let err = request(
        &mut trader,
        json!({"op":"SUBSCRIBE","rid":"again","sid":"f2","topic":"fx.spot"}),
    )
    .await;
    assert_eq!(
        (err["code"].as_str(), err["reason"].as_str()),
        (Some("AUTH_REVOKED"), Some("topic_not_entitled")),
        "{err}"
    );
    let err = request(&mut trader, publish_frame("pf", "fx.spot", "K")).await;
    assert_eq!(err["code"], "AUTH_REVOKED", "{err}");

    // Dropping the writer role keeps reads, refuses writes.
    let reply = admin_post(
        &broker,
        "/admin/v1/auth/revoke",
        json!({"kind":"role","principal":"trader","role":"writer"}),
    )
    .await;
    assert_eq!(reply["subscriptionsRevoked"], 0, "{reply}");
    let err = request(&mut trader, publish_frame("po", "orders", "K")).await;
    assert_eq!(
        (err["code"].as_str(), err["reason"].as_str()),
        (Some("AUTH_REVOKED"), Some("role_not_granted")),
        "{err}"
    );
    let mut feed = session(&broker.url, Some("t-feed")).await;
    request(&mut feed, publish_frame("x", "orders", "STILL")).await;
    until(&mut trader, |v| v["op"] == "UPSERT" && v["key"] == "STILL").await;

    let audit = admin_get(&broker, "/admin/v1/audit").await;
    assert_eq!(audit["chainValid"], true);
    let actions = audit_actions(&audit);
    for want in ["auth.revoked", "auth.subscription_revoked", "auth.denied"] {
        assert!(actions.iter().any(|a| a == want), "{want} in {actions:?}");
    }
    let status = admin_get(&broker, "/admin/v1/auth").await;
    assert_eq!(status["counters"]["subscriptions_revoked"], 1, "{status}");
    assert_eq!(status["counters"]["revisions"], 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn token_and_principal_revocation_close_live_sessions() {
    let broker = start(None, Some(principals())).await;
    let mut viewer = session(&broker.url, Some("t-viewer")).await;
    subscribe(&mut viewer, "vo", "orders").await;
    let mut trader = session(&broker.url, Some("t-trader")).await;
    subscribe(&mut trader, "to", "orders").await;

    let reply = admin_post(
        &broker,
        "/admin/v1/auth/revoke",
        json!({"kind":"token","token":"t-viewer"}),
    )
    .await;
    assert_eq!(reply["sessionsRevoked"], 1, "{reply}");
    assert_eq!(reply["subscriptionsRevoked"], 1);
    let rest = closed(&mut viewer).await;
    let err = rest.last().expect("AUTH_REVOKED before close");
    assert_eq!(
        (err["code"].as_str(), err["reason"].as_str()),
        (Some("AUTH_REVOKED"), Some("token_revoked")),
        "{err}"
    );
    let (_, reply) = hello_reply(&broker.url, Some("t-viewer")).await;
    assert_eq!(reply["reason"], "token_revoked", "{reply}");

    // The trader is untouched by the viewer's revocation.
    let ack = request(&mut trader, publish_frame("p1", "orders", "A")).await;
    assert_eq!(ack["op"], "ACK", "{ack}");

    let reply = admin_post(
        &broker,
        "/admin/v1/auth/revoke",
        json!({"kind":"principal","principal":"trader"}),
    )
    .await;
    assert_eq!(reply["sessionsRevoked"], 1, "{reply}");
    let rest = closed(&mut trader).await;
    assert_eq!(rest.last().unwrap()["reason"], "principal_revoked");

    let audit = audit_actions(&admin_get(&broker, "/admin/v1/audit").await);
    assert_eq!(
        audit
            .iter()
            .filter(|a| *a == "auth.session_revoked")
            .count(),
        2
    );
    let detail = admin_get(&broker, "/admin/v1/audit").await.to_string();
    assert!(!detail.contains("t-viewer"), "audit never holds a token");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn narrowing_upsert_and_enabling_auth_apply_to_open_sessions() {
    let broker = start(None, None).await;
    let mut anon = session(&broker.url, None).await;
    subscribe(&mut anon, "ao", "orders").await;

    let mut spec = serde_json::to_value(principal(
        "trader",
        &[Role::Reader],
        &["orders", "fx.*"],
        "t-trader",
    ))
    .unwrap();
    spec["tokens"] = json!(["t-trader"]);
    let reply = admin_post(&broker, "/admin/v1/auth/principals", spec).await;
    assert_eq!(reply["sessionsRevoked"], 1, "{reply}");
    let rest = closed(&mut anon).await;
    assert_eq!(rest.last().unwrap()["reason"], "token_required");

    let mut trader = session(&broker.url, Some("t-trader")).await;
    subscribe(&mut trader, "o", "orders").await;
    subscribe(&mut trader, "f", "fx.spot").await;
    let narrowed = json!({"id":"trader","tenant":"desk","roles":["reader"],"topics":["fx.*"]});
    let reply = admin_post(&broker, "/admin/v1/auth/principals", narrowed).await;
    assert_eq!(reply["subscriptionsRevoked"], 1, "{reply}");
    let frames = until(&mut trader, |v| v["op"] == "ERROR").await;
    assert_eq!(frames.last().unwrap()["sid"], "o");
    let status = admin_get(&broker, "/admin/v1/auth").await;
    assert!(
        !status.to_string().contains("\"t-trader\""),
        "status shows fingerprints only"
    );
    assert_eq!(status["sessions"].as_array().unwrap().len(), 1, "{status}");

    let (status, reply) = tokio::task::spawn_blocking({
        let port = broker.admin_port;
        move || {
            http(
                port,
                "POST",
                "/admin/v1/auth/revoke",
                Some(&json!({"kind":"principal","principal":"ghost"})),
            )
        }
    })
    .await
    .unwrap();
    assert_eq!(status, 400, "{reply}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn revocations_survive_restart_over_the_seed_file() {
    let dir = tempfile::TempDir::new().unwrap();
    let broker = start(Some(dir.path()), Some(principals())).await;
    session(&broker.url, Some("t-viewer")).await;
    admin_post(
        &broker,
        "/admin/v1/auth/revoke",
        json!({"kind":"token","token":"t-viewer"}),
    )
    .await;
    drop(broker);
    tokio::time::sleep(Duration::from_millis(100)).await;

    let broker = start(Some(dir.path()), Some(principals())).await;
    let (_, reply) = hello_reply(&broker.url, Some("t-viewer")).await;
    assert_eq!(reply["reason"], "token_revoked", "{reply}");
    session(&broker.url, Some("t-trader")).await;
    let state = std::fs::read_to_string(dir.path().join("auth_state.json")).unwrap();
    assert!(!state.contains("t-trader"), "no clear-text token on disk");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failover_client_stops_retrying_once_its_token_is_revoked() {
    use volts_client::failover::{ClientError, Event, FailoverClient, FailoverConfig, Start};
    let broker = start(None, Some(principals())).await;
    let config = FailoverConfig::new([broker.url.clone()]).with_token("t-trader");
    let mut client = FailoverClient::connect(config).await.unwrap();
    client
        .subscribe("cf", "fx.spot", None, Start::After(0))
        .await
        .unwrap();
    client
        .publish("orders", "K1", json!({"n": 1}))
        .await
        .unwrap();

    admin_post(
        &broker,
        "/admin/v1/auth/revoke",
        json!({"kind":"topic","principal":"trader","topic":"fx.*"}),
    )
    .await;
    let ev = client.next_event(Duration::from_secs(5)).await.unwrap();
    assert_eq!(
        ev,
        Some(Event::Revoked {
            sid: "cf".into(),
            reason: "topic_not_entitled".into()
        })
    );

    admin_post(
        &broker,
        "/admin/v1/auth/revoke",
        json!({"kind":"token","token":"t-trader"}),
    )
    .await;
    let started = std::time::Instant::now();
    let err = client
        .next_event(Duration::from_secs(10))
        .await
        .unwrap_err();
    assert!(
        matches!(err, ClientError::AuthRevoked(ref v) if v["reason"] == "token_revoked"),
        "{err}"
    );
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "no failover retry loop on a revoked credential"
    );
    let err =
        FailoverClient::connect(FailoverConfig::new([broker.url.clone()]).with_token("t-trader"))
            .await
            .err()
            .unwrap();
    assert!(matches!(err, ClientError::AuthRevoked(_)), "{err}");
}
