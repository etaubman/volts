//! Transport and credential hardening over real sockets: TLS with certificate rotation
//! that keeps established sessions, bounded TLS handshakes, request-header reads and
//! `HELLO`, an admin token on the admin listener (also presented by replicas), auth file
//! reloads that keep sessions on tokens still listed, and no secret in any log line,
//! error frame or admin reply.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::io::AsyncReadExt;
use tokio::task::JoinHandle;
use tokio_rustls::rustls::{ClientConfig, RootCertStore};
use tokio_rustls::TlsConnector;
use tokio_tungstenite::tungstenite::Message;
use volts_broker::auth::AdminToken;
use volts_broker::transport::{Timeouts, TlsFiles};
use volts_broker::{BrokerConfig, BrokerRuntime};

const ADMIN_SECRET: &str = "adm-secret-6c1d0f";
const TRADER_OLD: &str = "tok-trader-old-91ab";
const TRADER_NEW: &str = "tok-trader-new-27fe";
const VIEWER: &str = "tok-viewer-5d3c";
const BOGUS: &str = "tok-bogus-0e44";
const SECRETS: [&str; 5] = [ADMIN_SECRET, TRADER_OLD, TRADER_NEW, VIEWER, BOGUS];

/// Every log line of this test binary, at every level.
fn logs() -> &'static Arc<Mutex<Vec<u8>>> {
    static LOGS: OnceLock<Arc<Mutex<Vec<u8>>>> = OnceLock::new();
    LOGS.get_or_init(|| {
        let buf = Arc::new(Mutex::new(Vec::new()));
        let writer = buf.clone();
        // The broker's own filter, opened up to trace everything else.
        let filter = volts_broker::log_filter().add_directive(tracing::Level::TRACE.into());
        let _ = tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_ansi(false)
            .with_writer(move || LogWriter(writer.clone()))
            .try_init();
        buf
    })
}

struct LogWriter(Arc<Mutex<Vec<u8>>>);

impl Write for LogWriter {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn assert_no_secret(what: &str, text: &str) {
    for secret in SECRETS {
        assert!(!text.contains(secret), "{what} leaked a secret: {text}");
    }
}

fn assert_logs_clean() {
    let text = String::from_utf8_lossy(&logs().lock().unwrap()).into_owned();
    assert!(!text.is_empty(), "the log capture is wired");
    assert_no_secret("log", &text);
}

struct Broker {
    rt: Arc<BrokerRuntime>,
    ws_port: u16,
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

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

async fn start(tweak: impl FnOnce(&mut BrokerConfig)) -> Broker {
    logs();
    let (ws_port, admin_port) = (free_port(), free_port());
    let mut config = BrokerConfig {
        ws_bind: format!("127.0.0.1:{ws_port}").parse().unwrap(),
        admin_bind: format!("127.0.0.1:{admin_port}").parse().unwrap(),
        ..Default::default()
    };
    tweak(&mut config);
    let rt = Arc::new(BrokerRuntime::new(config).unwrap());
    let ws_state = rt.app_state(Arc::new(AtomicBool::new(true)), None);
    let admin_state = rt.app_state(Arc::new(AtomicBool::new(true)), None);
    let (ws_rt, admin_rt) = (rt.clone(), rt.clone());
    let tasks = vec![
        tokio::spawn(async move { ws_rt.run_ws(ws_state).await }),
        tokio::spawn(async move { admin_rt.run_admin(admin_state).await }),
    ];
    tokio::time::sleep(Duration::from_millis(150)).await;
    Broker {
        rt,
        ws_port,
        admin_port,
        tasks,
    }
}

/// Raw HTTP/1.1 on a blocking thread; returns the status and the body text.
async fn http(
    port: u16,
    method: &str,
    path: &str,
    auth: Option<&str>,
    body: &str,
) -> (u16, String) {
    let (method, path, auth, body) = (
        method.to_string(),
        path.to_string(),
        auth.map(|a| format!("Authorization: Bearer {a}\r\n"))
            .unwrap_or_default(),
        body.to_string(),
    );
    tokio::task::spawn_blocking(move || {
        let mut stream = TcpStream::connect(format!("127.0.0.1:{port}")).unwrap();
        stream
            .write_all(
                format!(
                    "{method} {path} HTTP/1.1\r\nHost: localhost\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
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
        (status, buf.split("\r\n\r\n").nth(1).unwrap_or("").to_string())
    })
    .await
    .unwrap()
}

struct Pki {
    ca: rcgen::Certificate,
    cert_pem: String,
    key_pem: String,
}

fn pki() -> Pki {
    let ca_key = rcgen::KeyPair::generate().unwrap();
    let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let ca = ca_params.self_signed(&ca_key).unwrap();
    let leaf_key = rcgen::KeyPair::generate().unwrap();
    let leaf = rcgen::CertificateParams::new(vec!["localhost".to_string()])
        .unwrap()
        .signed_by(&leaf_key, &ca, &ca_key)
        .unwrap();
    Pki {
        ca,
        cert_pem: leaf.pem(),
        key_pem: leaf_key.serialize_pem(),
    }
}

fn write_pki(dir: &Path, pki: &Pki) -> TlsFiles {
    let files = TlsFiles {
        cert_path: dir.join("server.crt"),
        key_path: dir.join("server.key"),
    };
    std::fs::write(&files.cert_path, &pki.cert_pem).unwrap();
    std::fs::write(&files.key_path, &pki.key_pem).unwrap();
    files
}

fn connector(trusted: &Pki) -> TlsConnector {
    let mut roots = RootCertStore::empty();
    roots.add(trusted.ca.der().clone()).unwrap();
    #[allow(deprecated)]
    let provider = Arc::new(tokio_rustls::rustls::crypto::ring::default_provider());
    let config = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    TlsConnector::from(Arc::new(config))
}

type TlsWs =
    tokio_tungstenite::WebSocketStream<tokio_rustls::client::TlsStream<tokio::net::TcpStream>>;

async fn wss(port: u16, trusted: &Pki) -> Result<TlsWs, String> {
    let tcp = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .map_err(|e| e.to_string())?;
    let name = tokio_rustls::rustls::pki_types::ServerName::try_from("localhost").unwrap();
    let tls = connector(trusted)
        .connect(name, tcp)
        .await
        .map_err(|e| e.to_string())?;
    let (ws, _) = tokio_tungstenite::client_async(format!("wss://localhost:{port}/v1/ws"), tls)
        .await
        .map_err(|e| e.to_string())?;
    Ok(ws)
}

async fn next_json<S>(ws: &mut tokio_tungstenite::WebSocketStream<S>) -> Option<Value>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    // Heartbeats do not extend the deadline.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let msg = tokio::time::timeout_at(deadline, ws.next())
            .await
            .ok()??
            .ok()?;
        match msg {
            Message::Text(t) => {
                let v: Value = serde_json::from_str(&t).unwrap();
                if v["op"] != "HEARTBEAT" {
                    return Some(v);
                }
            }
            Message::Close(_) => return None,
            _ => {}
        }
    }
}

async fn send<S>(ws: &mut tokio_tungstenite::WebSocketStream<S>, v: Value)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    ws.send(Message::Text(v.to_string())).await.unwrap();
}

async fn hello<S>(ws: &mut tokio_tungstenite::WebSocketStream<S>, token: Option<&str>) -> Value
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let mut frame = json!({"op":"HELLO","rid":"h","versions":[1],"client":"t"});
    if let Some(token) = token {
        frame["token"] = json!(token);
    }
    send(ws, frame).await;
    next_json(ws).await.expect("HELLO reply")
}

async fn subscribe<S>(ws: &mut tokio_tungstenite::WebSocketStream<S>)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    send(
        ws,
        json!({"op":"SUBSCRIBE","rid":"s","sid":"s1","topic":"orders"}),
    )
    .await;
    loop {
        let v = next_json(ws).await.expect("subscribe");
        assert_ne!(v["op"], "ERROR", "{v}");
        if v["op"] == "SNAPSHOT_END" {
            return;
        }
    }
}

async fn publish<S>(ws: &mut tokio_tungstenite::WebSocketStream<S>, key: &str) -> Value
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    send(
        ws,
        json!({"op":"PUBLISH","rid":"p","topic":"orders","key":key,"data":{"n":1}}),
    )
    .await;
    loop {
        let v = next_json(ws).await.expect("publish reply");
        if v["op"] == "ACK" || v["op"] == "ERROR" {
            return v;
        }
    }
}

async fn expect_upsert<S>(ws: &mut tokio_tungstenite::WebSocketStream<S>, key: &str)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    loop {
        let v = next_json(ws).await.expect("live session");
        if v["op"] == "UPSERT" && v["key"] == key {
            return;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn certificate_rotation_keeps_established_sessions_and_rejects_bad_files() {
    let dir = TempDir::new().unwrap();
    let (old, new) = (pki(), pki());
    let files = write_pki(dir.path(), &old);
    let broker = start(|c| c.tls = Some(files.clone())).await;
    let port = broker.ws_port;

    let mut established = wss(port, &old).await.unwrap();
    assert_eq!(hello(&mut established, None).await["op"], "WELCOME");
    subscribe(&mut established).await;
    let before = broker.rt.tls.as_ref().unwrap().status()["certSha256"].clone();

    write_pki(dir.path(), &new);
    let status = broker.rt.tls.as_ref().unwrap().reload().unwrap();
    assert_ne!(status["certSha256"], before);
    assert!(
        wss(port, &old).await.is_err(),
        "new connections get the new certificate"
    );
    let mut fresh = wss(port, &new).await.unwrap();
    assert_eq!(hello(&mut fresh, None).await["op"], "WELCOME");
    assert_eq!(publish(&mut fresh, "after-rotation").await["op"], "ACK");
    expect_upsert(&mut established, "after-rotation").await;

    // A broken file is refused without naming its contents; the current cert stays.
    std::fs::write(&files.key_path, format!("not a key {ADMIN_SECRET}")).unwrap();
    let err = broker.rt.tls.as_ref().unwrap().reload().unwrap_err();
    assert_no_secret("tls reload error", &err);
    let mut still = wss(port, &new).await.unwrap();
    assert_eq!(hello(&mut still, None).await["op"], "WELCOME");
    let (code, body) = http(broker.admin_port, "GET", "/admin/v1/tls", None, "").await;
    assert_eq!(code, 200);
    let status: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(status["reloads"], 1);
    assert_eq!(status["reloadFailures"], 1);
    assert_no_secret("tls status", &body);
    assert_logs_clean();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn certificate_files_are_watched_and_reloaded() {
    let dir = TempDir::new().unwrap();
    let (old, new) = (pki(), pki());
    let files = write_pki(dir.path(), &old);
    let broker = start(|c| {
        c.tls = Some(files.clone());
        c.reload_poll = Some(Duration::from_millis(50));
    })
    .await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    write_pki(dir.path(), &new);
    let deadline = Instant::now() + Duration::from_secs(5);
    while wss(broker.ws_port, &new).await.is_err() {
        assert!(
            Instant::now() < deadline,
            "watcher picked up the new certificate"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stalled_handshakes_header_reads_and_hellos_are_cut_off() {
    let dir = TempDir::new().unwrap();
    let files = write_pki(dir.path(), &pki());
    let timeouts = Timeouts {
        handshake: Duration::from_millis(300),
        header_read: Duration::from_millis(300),
    };
    let tls = start(|c| {
        c.tls = Some(files);
        c.transport_timeouts = timeouts;
    })
    .await;
    let plain = start(|c| {
        c.transport_timeouts = timeouts;
        c.hello_timeout_secs = 1;
    })
    .await;

    // TLS: connect and never send a ClientHello.
    let started = Instant::now();
    let mut idle = tokio::net::TcpStream::connect(("127.0.0.1", tls.ws_port))
        .await
        .unwrap();
    let mut buf = [0u8; 16];
    let n = tokio::time::timeout(Duration::from_secs(3), idle.read(&mut buf))
        .await
        .expect("server closes a stalled handshake")
        .unwrap_or(0);
    assert_eq!(n, 0);
    assert!(started.elapsed() < Duration::from_secs(2));
    // The listener drops the stream before it bumps the counter, so the close can be
    // observed first (seen on Windows CI).
    let counted = Instant::now();
    while tls.rt.transport.handshake_timeouts.load(Ordering::Relaxed) == 0
        && counted.elapsed() < Duration::from_millis(500)
    {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(
        tls.rt.transport.handshake_timeouts.load(Ordering::Relaxed),
        1
    );

    // Plain: send half a request line and stall.
    let mut slow = tokio::net::TcpStream::connect(("127.0.0.1", plain.ws_port))
        .await
        .unwrap();
    tokio::io::AsyncWriteExt::write_all(&mut slow, b"GET /v1/ws HTTP/1.1\r\nHost: x\r\n")
        .await
        .unwrap();
    let mut rest = Vec::new();
    tokio::time::timeout(Duration::from_secs(3), slow.read_to_end(&mut rest))
        .await
        .expect("server closes a stalled header read")
        .ok();

    // Upgraded but silent: closed with HELLO_TIMEOUT.
    let (mut ws, _) =
        tokio_tungstenite::connect_async(format!("ws://127.0.0.1:{}/v1/ws", plain.ws_port))
            .await
            .unwrap();
    let started = Instant::now();
    let err = next_json(&mut ws).await.expect("HELLO_TIMEOUT error");
    assert_eq!(err["code"], "HELLO_TIMEOUT");
    assert!(next_json(&mut ws).await.is_none(), "session closed");
    assert!(started.elapsed() < Duration::from_secs(3));
    assert_eq!(
        plain
            .rt
            .counters
            .auth
            .hello_timeouts
            .load(Ordering::Relaxed),
        1
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn admin_token_gates_the_admin_listener_without_echoing_secrets() {
    let broker = start(|c| c.admin_token = AdminToken::new(ADMIN_SECRET)).await;
    let port = broker.admin_port;
    assert_eq!(http(port, "GET", "/healthz", None, "").await.0, 200);
    assert_eq!(http(port, "GET", "/admin/v1/stats", None, "").await.0, 401);
    assert_eq!(
        http(port, "GET", "/admin/v1/stats", Some("wrong"), "")
            .await
            .0,
        401
    );
    assert_eq!(
        http(port, "GET", "/admin/v1/stats", Some(ADMIN_SECRET), "")
            .await
            .0,
        200
    );
    let (code, body) = http(port, "POST", "/admin/v1/auth/principals", None, "{}").await;
    assert_eq!(code, 401);
    assert_no_secret("401 reply", &body);

    // Malformed bodies are refused by position, never by quoting the value.
    let bad = json!({"id": "x", "tokens": TRADER_OLD}).to_string();
    let (code, body) = http(
        port,
        "POST",
        "/admin/v1/auth/principals",
        Some(ADMIN_SECRET),
        &bad,
    )
    .await;
    assert_eq!(code, 400, "{body}");
    assert_no_secret("admin 400 reply", &body);
    let bad = json!({"kind": "token", "token": ["x", BOGUS]}).to_string();
    let (code, body) = http(
        port,
        "POST",
        "/admin/v1/auth/revoke",
        Some(ADMIN_SECRET),
        &bad,
    )
    .await;
    assert_eq!(code, 400, "{body}");
    assert_no_secret("admin 400 reply", &body);
    assert!(broker.rt.counters.auth.admin_denied.load(Ordering::Relaxed) >= 3);
    assert_no_secret(
        "config debug",
        &format!("{:?}", broker.rt.config.admin_token),
    );
    assert_logs_clean();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replicas_present_the_admin_token_to_their_primary() {
    let dirs = [
        TempDir::new().unwrap(),
        TempDir::new().unwrap(),
        TempDir::new().unwrap(),
    ];
    let primary = start(|c| {
        c.admin_token = AdminToken::new(ADMIN_SECRET);
        c.data_dir = Some(dirs[0].path().to_path_buf());
    })
    .await;
    let follow = |token: &str, dir: &TempDir| {
        let primary = format!("ws://127.0.0.1:{}", primary.admin_port);
        let token = AdminToken::new(token);
        let dir = dir.path().to_path_buf();
        move |c: &mut BrokerConfig| {
            c.data_dir = Some(dir);
            c.replication = Some(volts_broker::replication::ReplicationConfig {
                primary,
                promote_after: None,
            });
            c.admin_token = token;
        }
    };
    let replica = start(follow(ADMIN_SECRET, &dirs[1])).await;
    let outsider = start(follow("not-the-token", &dirs[2])).await;

    let (mut ws, _) =
        tokio_tungstenite::connect_async(format!("ws://127.0.0.1:{}/v1/ws", primary.ws_port))
            .await
            .unwrap();
    hello(&mut ws, None).await;
    assert_eq!(publish(&mut ws, "replicated").await["op"], "ACK");
    let deadline = Instant::now() + Duration::from_secs(10);
    while replica.rt.engine.read().await.committed_offset() < 1 {
        assert!(
            Instant::now() < deadline,
            "replica caught up with the token: {}",
            replica.rt.replication.status()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(outsider.rt.engine.read().await.committed_offset(), 0);
    assert!(
        primary
            .rt
            .counters
            .auth
            .admin_denied
            .load(Ordering::Relaxed)
            > 0
    );
    assert_logs_clean();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auth_file_reload_keeps_sessions_on_listed_tokens() {
    let dir = TempDir::new().unwrap();
    let file = dir.path().join("auth.json");
    let write = |principals: Value| {
        std::fs::write(&file, json!({ "principals": principals }).to_string()).unwrap();
    };
    let trader = |tokens: &[&str]| json!({"id":"trader","roles":["reader","writer"],"topics":["orders"],"tokens":tokens});
    let viewer = json!({"id":"viewer","roles":["reader"],"topics":["*"],"tokens":[VIEWER]});
    write(json!([trader(&[TRADER_OLD]), viewer]));
    let principals = volts_policy::parse_auth_file(&std::fs::read(&file).unwrap()).unwrap();
    let broker = start(|c| {
        c.auth_principals = Some(principals);
        c.auth_file = Some(file.clone());
        c.reload_poll = None;
    })
    .await;
    let url = format!("ws://127.0.0.1:{}/v1/ws", broker.ws_port);
    let connect = || async {
        tokio_tungstenite::connect_async(url.as_str())
            .await
            .unwrap()
            .0
    };

    let mut bogus = connect().await;
    let denied = hello(&mut bogus, Some(BOGUS)).await;
    assert_eq!(denied["op"], "ERROR");
    assert_no_secret("HELLO denial", &denied.to_string());

    let mut t = connect().await;
    assert_eq!(hello(&mut t, Some(TRADER_OLD)).await["op"], "WELCOME");
    subscribe(&mut t).await;
    let mut v = connect().await;
    assert_eq!(hello(&mut v, Some(VIEWER)).await["op"], "WELCOME");

    // Rotate: the trader gains a new token and keeps the old one; the viewer is dropped.
    write(json!([trader(&[TRADER_OLD, TRADER_NEW])]));
    let reply = broker.rt.auth.reload_file().await.unwrap();
    assert_eq!(reply["changed"], true);
    assert_eq!(reply["sessionsRevoked"], 1);
    let revoked = next_json(&mut v).await.expect("viewer told why");
    assert_eq!(revoked["code"], "AUTH_REVOKED");
    assert_eq!(publish(&mut t, "still-here").await["op"], "ACK");
    expect_upsert(&mut t, "still-here").await;
    let mut t2 = connect().await;
    assert_eq!(hello(&mut t2, Some(TRADER_NEW)).await["op"], "WELCOME");

    // Same file again: nothing changes, nobody is touched.
    assert_eq!(
        broker.rt.auth.reload_file().await.unwrap()["changed"],
        false
    );

    // Retire the old token: only sessions on it end.
    write(json!([trader(&[TRADER_NEW])]));
    broker.rt.auth.reload_file().await.unwrap();
    assert_eq!(
        next_json(&mut t).await.expect("old token revoked")["code"],
        "AUTH_REVOKED"
    );
    assert_eq!(publish(&mut t2, "rotated").await["op"], "ACK");

    // A broken file is refused by position; current principals stay.
    std::fs::write(
        &file,
        format!("{{\"principals\":[{{\"id\":\"x\",\"tokens\":\"{BOGUS}\"}}]}}"),
    )
    .unwrap();
    let err = broker.rt.auth.reload_file().await.unwrap_err();
    assert_no_secret("auth reload error", &err);
    assert_eq!(publish(&mut t2, "after-bad-file").await["op"], "ACK");

    let (_, status) = http(broker.admin_port, "GET", "/admin/v1/auth", None, "").await;
    assert_no_secret("auth status", &status);
    let (_, audit) = http(broker.admin_port, "GET", "/admin/v1/audit", None, "").await;
    assert_no_secret("audit", &audit);
    assert_logs_clean();
}
