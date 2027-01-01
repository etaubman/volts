//! Replicated durable bookmarks across processes: a subscriber's named bookmark
//! (`BOOKMARK_ACK` + `MOST_RECENT`) and timestamp bookmarks resume strictly after what it
//! acknowledged on a promoted replica after the primary is SIGKILLed, including after the
//! replica itself restarts, with no lost and no replayed entries.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio_tungstenite::{connect_async, tungstenite::Message};

#[path = "support/ports.rs"]
mod ports;

type Ws =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

struct Broker {
    child: Child,
    ws_port: u16,
    admin_port: u16,
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Broker {
    fn spawn(data_dir: &Path, ws_port: u16, admin_port: u16, extra: &[&str]) -> Self {
        let (ws_port, admin_port) = (ports::port(ws_port), ports::port(admin_port));
        let child = Command::new(PathBuf::from(env!("CARGO_BIN_EXE_volts-broker")))
            .arg("--ws-bind")
            .arg(format!("127.0.0.1:{ws_port}"))
            .arg("--admin-bind")
            .arg(format!("127.0.0.1:{admin_port}"))
            .arg("--data-dir")
            .arg(data_dir)
            .args(extra)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn broker");
        let broker = Self {
            child,
            ws_port,
            admin_port,
        };
        wait_for(Duration::from_secs(10), "admin and WS up", || {
            http_json(broker.admin_port, "GET", "/admin/v1/replication").is_ok()
                && TcpStream::connect(("127.0.0.1", broker.ws_port)).is_ok()
        });
        broker
    }

    fn ws_url(&self) -> String {
        format!("ws://127.0.0.1:{}/v1/ws", self.ws_port)
    }

    fn admin_ws(&self) -> String {
        format!("ws://127.0.0.1:{}", self.admin_port)
    }

    fn get(&self, path: &str) -> Value {
        http_json(self.admin_port, "GET", path).expect("admin GET")
    }

    fn promote(&self) {
        let reply =
            http_json(self.admin_port, "POST", "/admin/v1/replication/promote").expect("promote");
        assert_eq!(reply["promoted"], true, "{reply}");
    }

    fn committed(&self) -> u64 {
        self.get("/admin/v1/stats?topic=orders")["topics"][0]["committedOffset"]
            .as_u64()
            .unwrap()
    }

    fn replication(&self) -> Value {
        self.get("/admin/v1/replication")
    }

    fn bookmarks_applied(&self) -> u64 {
        self.replication()["bookmarks"]["appliedVersion"]
            .as_u64()
            .unwrap()
    }
}

fn http_json(port: u16, method: &str, path: &str) -> Result<Value, ()> {
    let mut stream = TcpStream::connect(format!("127.0.0.1:{port}")).map_err(|_| ())?;
    stream
        .write_all(
            format!(
                "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            )
            .as_bytes(),
        )
        .map_err(|_| ())?;
    let mut buf = String::new();
    stream.read_to_string(&mut buf).ok();
    let body = buf.split("\r\n\r\n").nth(1).unwrap_or("");
    serde_json::from_str(body.trim()).map_err(|_| ())
}

fn wait_for(timeout: Duration, what: &str, mut ok: impl FnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if ok() {
            return;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("timed out waiting for {what}");
}

fn caught_up(primary: &Broker, replica: &Broker) -> bool {
    let head = primary.committed();
    replica.replication()["topics"]["events"]["appliedOffset"].as_u64() == Some(head)
        && replica.committed() == head
}

fn now_ns() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64
}

/// Next non-heartbeat frame; panics after 10 s without one (heartbeats do not extend it).
async fn next_frame(ws: &mut Ws) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let msg = tokio::time::timeout_at(deadline, ws.next())
            .await
            .expect("frame within 10 s");
        match msg {
            Some(Ok(Message::Text(t))) => {
                let v: Value = serde_json::from_str(&t).unwrap();
                if v["op"] != "HEARTBEAT" {
                    return v;
                }
            }
            Some(Ok(Message::Close(_))) | Some(Err(_)) | None => panic!("session closed"),
            Some(Ok(_)) => {}
        }
    }
}

async fn session(url: &str) -> Ws {
    let (mut ws, _) = connect_async(url).await.expect("connect");
    let frame = json!({"op":"HELLO","rid":"h","versions":[1]});
    ws.send(Message::Text(frame.to_string())).await.unwrap();
    let reply = next_frame(&mut ws).await;
    assert_eq!(reply["op"], "WELCOME", "{reply}");
    ws
}

/// Publish `n` in `from..to` (offsets `n + 1` on a fresh topic); every write must be acked.
async fn publish(url: &str, from: u64, to: u64) {
    let mut ws = session(url).await;
    for n in from..to {
        let frame = json!({"op":"PUBLISH","rid":format!("p{n}"),"topic":"orders",
            "key":format!("K{n:04}"),"data":{"n":n}});
        ws.send(Message::Text(frame.to_string())).await.unwrap();
    }
    for _ in from..to {
        let ack = next_frame(&mut ws).await;
        assert_eq!(ack["op"], "ACK", "{ack}");
    }
}

async fn bookmark_ack(url: &str, name: &str, offset: u64) -> Value {
    let mut ws = session(url).await;
    let frame = json!({"op":"BOOKMARK_ACK","rid":"b","topic":"orders","name":name,
        "bookmark":offset.to_string()});
    ws.send(Message::Text(frame.to_string())).await.unwrap();
    next_frame(&mut ws).await
}

/// Subscribe with `bookmark` and return the `n` of every replayed UPSERT, in order.
async fn replay(url: &str, bookmark: Value, name: Option<&str>) -> Vec<u64> {
    let mut ws = session(url).await;
    let mut sub =
        json!({"op":"SUBSCRIBE","rid":"s","sid":"replay","topic":"orders","bookmark":bookmark});
    if let Some(name) = name {
        sub["bookmarkName"] = json!(name);
    }
    ws.send(Message::Text(sub.to_string())).await.unwrap();
    let mut got = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        assert!(
            Instant::now() < deadline,
            "no REPLAY_END after {} rows",
            got.len()
        );
        let v = next_frame(&mut ws).await;
        match v["op"].as_str() {
            Some("UPSERT") => got.push(v["data"]["n"].as_u64().unwrap()),
            Some("REPLAY_END") => {
                // REPLAY_END transitions to live delivery. Require the
                // server to release this SID before the next independent
                // reader uses it. An extra delivery here is also a failure.
                let end = json!({"op":"UNSUBSCRIBE","rid":"done","sid":"replay","epoch":1});
                ws.send(Message::Text(end.to_string())).await.unwrap();
                let ended = next_frame(&mut ws).await;
                assert_eq!(ended["op"], "END", "{ended}");
                assert_eq!(ended["sid"], "replay", "{ended}");
                let ack = next_frame(&mut ws).await;
                assert_eq!(ack["op"], "ACK", "{ack}");
                assert_eq!(ack["rid"], "done", "{ack}");
                return got;
            }
            Some("ERROR") => panic!("subscribe failed: {v}"),
            _ => {}
        }
    }
}

fn is_acked(reply: &Value, bookmark: u64) -> bool {
    reply["op"] == "ACK"
        && reply["level"] == "PERSISTED"
        && reply["bookmark"] == bookmark.to_string().as_str()
}

const SYNC: [&str; 3] = [
    "--replication-sync-ack",
    "--replication-sync-timeout-ms",
    "3000",
];

#[test]
fn sync_ack_named_bookmark_resumes_strictly_after_the_ack_on_a_promoted_replica() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (pdir, rdir) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let primary = Broker::spawn(pdir.path(), 37701, 37801, &SYNC);
    rt.block_on(async {
        let started = Instant::now();
        let err = bookmark_ack(&primary.ws_url(), "risk", 0).await;
        assert_eq!(err["code"], "REPLICATION_TIMEOUT", "{err}");
        assert_eq!(err["retryable"], true);
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "no replica connected: fails fast"
        );
    });

    let replica = Broker::spawn(
        rdir.path(),
        37702,
        37802,
        &["--replicate-from", &primary.admin_ws()],
    );
    wait_for(Duration::from_secs(10), "replica attached", || {
        primary.replication()["replicasConnected"] == 1 && caught_up(&primary, &replica)
    });
    rt.block_on(async {
        publish(&primary.ws_url(), 0, 40).await;
        let ack = bookmark_ack(&primary.ws_url(), "risk", 25).await;
        assert!(is_acked(&ack, 25), "{ack}");
    });

    // SIGKILL the primary the moment the bookmark ack arrived; promote with no catch-up.
    drop(primary);
    replica.promote();
    rt.block_on(async {
        let url = replica.ws_url();
        assert_eq!(
            replay(&url, json!("MOST_RECENT"), Some("risk")).await,
            (25..40).collect::<Vec<_>>(),
            "resumes at offset 26: nothing acked replays, nothing after it is lost"
        );
        assert_eq!(
            replay(&url, json!("MOST_RECENT"), Some("other")).await,
            (0..40).collect::<Vec<_>>(),
            "an unknown name still starts at EPOCH"
        );
        publish(&url, 40, 45).await;
        let ack = bookmark_ack(&url, "risk", 42).await;
        assert!(is_acked(&ack, 42), "the new leader takes bookmarks: {ack}");
        assert_eq!(
            replay(&url, json!("MOST_RECENT"), Some("risk")).await,
            vec![42, 43, 44]
        );
    });
}

#[test]
fn replicas_reject_bookmark_acks_and_mirrored_bookmarks_survive_a_replica_restart() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (pdir, rdir) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let primary = Broker::spawn(pdir.path(), 37703, 37803, &[]);
    let follow = ["--replicate-from".to_string(), primary.admin_ws()];
    let follow: Vec<&str> = follow.iter().map(String::as_str).collect();
    let replica = Broker::spawn(rdir.path(), 37704, 37804, &follow);
    wait_for(Duration::from_secs(10), "replica attached", || {
        primary.replication()["replicasConnected"] == 1
    });
    rt.block_on(async {
        publish(&primary.ws_url(), 0, 20).await;
        let err = bookmark_ack(&replica.ws_url(), "risk", 5).await;
        assert_eq!(err["code"], "NOT_LEADER", "{err}");
        for (name, offset) in [("risk", 12), ("pnl", 7), ("risk", 3)] {
            let ack = bookmark_ack(&primary.ws_url(), name, offset).await;
            assert_eq!(ack["op"], "ACK", "{ack}");
        }
    });
    // Two changes (`risk`, `pnl`); the backwards `risk` ack changed nothing.
    wait_for(Duration::from_secs(10), "bookmarks mirrored", || {
        caught_up(&primary, &replica) && replica.bookmarks_applied() >= 2
    });

    drop(primary);
    drop(replica);
    let replica = Broker::spawn(rdir.path(), 37704, 37804, &follow);
    replica.promote();
    rt.block_on(async {
        let url = replica.ws_url();
        assert_eq!(
            replay(&url, json!("MOST_RECENT"), Some("risk")).await,
            (12..20).collect::<Vec<_>>()
        );
        assert_eq!(
            replay(&url, json!("MOST_RECENT"), Some("pnl")).await,
            (7..20).collect::<Vec<_>>()
        );
    });
}

#[test]
fn timestamp_bookmarks_use_primary_commit_times_on_a_late_replica_after_failover() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (pdir, rdir) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let primary = Broker::spawn(pdir.path(), 37705, 37805, &[]);
    let mark = rt.block_on(async {
        publish(&primary.ws_url(), 0, 10).await;
        tokio::time::sleep(Duration::from_millis(30)).await;
        let mark = now_ns();
        tokio::time::sleep(Duration::from_millis(30)).await;
        publish(&primary.ws_url(), 10, 20).await;
        mark
    });
    // Joins after every write: it applies them all well after `mark`.
    std::thread::sleep(Duration::from_millis(100));
    let follow = ["--replicate-from".to_string(), primary.admin_ws()];
    let follow: Vec<&str> = follow.iter().map(String::as_str).collect();
    let replica = Broker::spawn(rdir.path(), 37706, 37806, &follow);
    wait_for(Duration::from_secs(10), "replica caught up", || {
        caught_up(&primary, &replica)
    });

    drop(primary);
    replica.promote();
    let expect: Vec<u64> = (10..20).collect();
    rt.block_on(async {
        let url = replica.ws_url();
        assert_eq!(
            replay(&url, json!({ "timestampNs": mark }), None).await,
            expect
        );
        assert_eq!(
            replay(&url, json!({ "timestampNs": 1 }), None).await,
            (0..20).collect::<Vec<_>>()
        );
    });

    // After restart, the promoted replica resolves time-based bookmarks from its WAL.
    drop(replica);
    let replica = Broker::spawn(rdir.path(), 37706, 37806, &[]);
    rt.block_on(async {
        let url = replica.ws_url();
        assert_eq!(
            replay(&url, json!({ "timestampNs": mark }), None).await,
            expect
        );
    });
}

#[test]
fn w0_catch_up_promote_restart_preserves_epoch_and_exact_suffix() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (pdir, rdir) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let primary = Broker::spawn(pdir.path(), 37707, 37807, &[]);
    let epoch = primary.replication()["epoch"].as_u64().unwrap();
    rt.block_on(async {
        publish(&primary.ws_url(), 0, 12).await;
        assert!(is_acked(&bookmark_ack(&primary.ws_url(), "w0", 7).await, 7));
    });
    let replica = Broker::spawn(
        rdir.path(),
        37708,
        37808,
        &["--replicate-from", &primary.admin_ws()],
    );
    wait_for(Duration::from_secs(10), "data and bookmark cut", || {
        caught_up(&primary, &replica) && replica.bookmarks_applied() >= 1
    });
    drop(primary);
    replica.promote();
    assert_eq!(replica.replication()["epoch"], epoch + 1);
    rt.block_on(async {
        let url = replica.ws_url();
        assert_eq!(
            replay(&url, json!("MOST_RECENT"), Some("w0")).await,
            (7..12).collect::<Vec<_>>()
        );
        publish(&url, 12, 18).await;
        assert!(is_acked(&bookmark_ack(&url, "w0", 14).await, 14));
    });
    assert_eq!(replica.committed(), 18);
    drop(replica);
    let restored = Broker::spawn(rdir.path(), 37708, 37808, &[]);
    assert_eq!(restored.replication()["epoch"], epoch + 1);
    rt.block_on(async {
        let url = restored.ws_url();
        assert_eq!(
            replay(&url, json!("MOST_RECENT"), Some("w0")).await,
            (14..18).collect::<Vec<_>>()
        );
        assert_eq!(
            replay(&url, json!("0"), None).await,
            (0..18).collect::<Vec<_>>()
        );
    });
}
