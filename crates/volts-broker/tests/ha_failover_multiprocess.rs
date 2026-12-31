//! High availability across processes: sync-ack durability through a primary crash, leader
//! epoch fencing of a stale primary, re-seeding a diverged former primary, and client
//! failover with no gaps or duplicates.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use volts_client::failover::{Event, FailoverClient, FailoverConfig, Start};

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

    fn promote(&self) -> Value {
        http_json(self.admin_port, "POST", "/admin/v1/replication/promote").expect("promote")
    }

    fn committed(&self) -> u64 {
        self.get("/admin/v1/stats?topic=orders")["topics"][0]["committedOffset"]
            .as_u64()
            .unwrap()
    }

    fn replication(&self) -> Value {
        self.get("/admin/v1/replication")
    }

    fn keys(&self) -> Vec<String> {
        let mut keys: Vec<String> = self.get("/admin/v1/sow?topic=orders&limit=10000")["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["key"].as_str().unwrap().to_string())
            .collect();
        keys.sort();
        keys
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

/// POST a JSON body; returns the HTTP status and the JSON reply.
fn http_post(port: u16, path: &str, body: &Value) -> (u16, Value) {
    let body = body.to_string();
    let mut stream = TcpStream::connect(format!("127.0.0.1:{port}")).expect("connect admin");
    stream
        .write_all(
            format!(
                "POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        )
        .expect("send");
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
    replica.replication()["topics"]["orders"]["appliedOffset"].as_u64() == Some(head)
        && replica.committed() == head
}

/// Next non-heartbeat frame; `None` once the broker closed the session. Panics after 10 s
/// without one (heartbeats do not extend it).
async fn next_frame(ws: &mut Ws) -> Option<Value> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let msg = tokio::time::timeout_at(deadline, ws.next())
            .await
            .expect("frame within 10 s");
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

/// Open a session; returns it with the broker's reply to `HELLO` (`WELCOME` or `ERROR`).
async fn hello(url: &str, epoch: Option<u64>) -> (Ws, Value) {
    let (mut ws, _) = connect_async(url).await.expect("connect");
    let mut frame = json!({"op":"HELLO","rid":"h","versions":[1]});
    if let Some(e) = epoch {
        frame["epoch"] = json!(e);
    }
    ws.send(Message::Text(frame.to_string())).await.unwrap();
    let reply = next_frame(&mut ws).await.expect("HELLO reply");
    (ws, reply)
}

async fn session(url: &str) -> Ws {
    let (ws, reply) = hello(url, None).await;
    assert_eq!(reply["op"], "WELCOME", "{reply}");
    ws
}

fn publish_frame(key: &str) -> Message {
    Message::Text(
        json!({"op":"PUBLISH","rid":key,"topic":"orders","key":key,"data":{"desk":"rates","key":key}})
            .to_string(),
    )
}

async fn publish(ws: &mut Ws, key: &str) -> Value {
    ws.send(publish_frame(key)).await.unwrap();
    next_frame(ws).await.expect("publish reply")
}

fn offset(ack: &Value) -> u64 {
    ack["offset"].as_str().unwrap().parse().unwrap()
}

#[test]
fn sync_ack_writes_survive_a_primary_crash() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (pdir, rdir) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let sync = [
        "--replication-sync-ack",
        "--replication-sync-timeout-ms",
        "3000",
    ];
    let primary = Broker::spawn(pdir.path(), 37501, 37601, &sync);
    rt.block_on(async {
        let mut ws = session(&primary.ws_url()).await;
        let started = Instant::now();
        let err = publish(&mut ws, "LONE").await;
        assert_eq!(err["code"], "REPLICATION_TIMEOUT", "{err}");
        assert_eq!(err["retryable"], true);
        assert_eq!(err["offset"], "1", "committed locally, not confirmed");
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "no replica connected: fails fast instead of waiting out the timeout"
        );
    });

    let replica = Broker::spawn(
        rdir.path(),
        37502,
        37602,
        &["--replicate-from", &primary.admin_ws()],
    );
    wait_for(Duration::from_secs(10), "replica attached", || {
        primary.replication()["replicasConnected"] == 1 && caught_up(&primary, &replica)
    });

    let (acked, last) = rt.block_on(async {
        let mut ws = session(&primary.ws_url()).await;
        let mut acked = Vec::new();
        let mut last = 0;
        for i in 0..100 {
            let key = format!("S{i:03}");
            let ack = publish(&mut ws, &key).await;
            assert_eq!(ack["op"], "ACK", "{ack}");
            last = last.max(offset(&ack));
            acked.push(key);
        }
        // Pipelined: one replica confirmation covers each batch the session flushes. Windows
        // of 100 keep unread acks from filling both loopback socket buffers.
        let keys: Vec<String> = (100..400).map(|i| format!("S{i:03}")).collect();
        for window in keys.chunks(100) {
            for key in window {
                tokio::time::timeout(Duration::from_secs(10), ws.send(publish_frame(key)))
                    .await
                    .expect("send within 10 s")
                    .unwrap();
            }
            for key in window {
                let ack = next_frame(&mut ws).await.unwrap();
                assert_eq!(ack["op"], "ACK", "{ack}");
                assert_eq!(ack["rid"], key.as_str());
                last = last.max(offset(&ack));
                acked.push(key.clone());
            }
        }
        (acked, last)
    });
    let sync_status = primary.replication()["syncAck"].clone();
    assert_eq!(sync_status["timeoutMs"], 3000);
    assert_eq!(sync_status["timeouts"], 1, "{sync_status}");

    // SIGKILL the primary the moment the last ack arrived; promote without catching up.
    drop(primary);
    let promoted = replica.promote();
    assert_eq!(promoted["promoted"], true, "{promoted}");
    assert!(
        replica.committed() >= last,
        "replica holds every acknowledged offset (have {}, acked {last})",
        replica.committed()
    );
    let keys = replica.keys();
    for key in &acked {
        assert!(keys.binary_search(key).is_ok(), "acknowledged {key} lost");
    }
}

#[test]
fn promotion_fences_the_old_primary_and_redirects_clients() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (pdir, rdir) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let mut primary = Broker::spawn(pdir.path(), 37503, 37603, &[]);
    let replica = Broker::spawn(
        rdir.path(),
        37504,
        37604,
        &["--replicate-from", &primary.admin_ws()],
    );
    rt.block_on(async {
        let mut ws = session(&primary.ws_url()).await;
        for i in 0..10 {
            assert_eq!(publish(&mut ws, &format!("F{i}")).await["op"], "ACK");
        }
    });
    wait_for(Duration::from_secs(10), "replica catch-up", || {
        caught_up(&primary, &replica)
    });
    assert_eq!(primary.replication()["epoch"], 1);

    rt.block_on(async {
        let mut before = session(&primary.ws_url()).await;
        let promoted = replica.promote();
        assert_eq!(promoted["promoted"], true, "{promoted}");
        assert_eq!(promoted["status"]["epoch"], 2);

        // The old primary's open session is told where the leader went, then closed.
        let notice = next_frame(&mut before).await.expect("NOT_LEADER notice");
        assert_eq!(notice["code"], "NOT_LEADER", "{notice}");
        assert_eq!(notice["leaderWs"], replica.ws_url());
        assert_eq!(notice["epoch"], 2);
        assert!(next_frame(&mut before).await.is_none(), "session closed");
    });
    let status = primary.replication();
    assert_eq!(status["role"], "fenced", "{status}");
    assert_eq!(status["fencedBy"]["epoch"], 2);

    rt.block_on(async {
        let (_, refused) = hello(&primary.ws_url(), None).await;
        assert_eq!(refused["code"], "NOT_LEADER", "{refused}");
        assert_eq!(refused["leaderWs"], replica.ws_url());

        let mut ws = session(&replica.ws_url()).await;
        let ack = publish(&mut ws, "AFTER").await;
        assert_eq!(ack["op"], "ACK", "{ack}");
        assert_eq!(offset(&ack), 11, "offsets continue on the new leader");

        let (_, ahead) = hello(&replica.ws_url(), Some(3)).await;
        assert_eq!(
            ahead["code"], "NOT_LEADER",
            "a client that saw epoch 3: {ahead}"
        );
        let (_, welcome) = hello(&replica.ws_url(), Some(2)).await;
        assert_eq!(welcome["op"], "WELCOME");
        assert_eq!(welcome["epoch"], 2);
        assert_eq!(welcome["role"], "primary");
    });
    assert_eq!(primary.committed(), 10, "fenced primary took no writes");

    // The fence is durable: a restarted old primary still refuses writes.
    drop(primary);
    primary = Broker::spawn(pdir.path(), 37503, 37603, &[]);
    assert_eq!(primary.replication()["role"], "fenced");
    rt.block_on(async {
        let (_, refused) = hello(&primary.ws_url(), None).await;
        assert_eq!(refused["code"], "NOT_LEADER", "{refused}");
        assert_eq!(refused["leaderWs"], replica.ws_url());
    });
}

#[test]
fn diverged_former_primary_rejoins_as_replica_and_reseeds() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (pdir, rdir) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let primary = Broker::spawn(pdir.path(), 37505, 37605, &[]);
    let primary_admin = primary.admin_ws();
    let replica = Broker::spawn(
        rdir.path(),
        37506,
        37606,
        &["--replicate-from", &primary_admin],
    );
    rt.block_on(async {
        let mut ws = session(&primary.ws_url()).await;
        for i in 0..10 {
            assert_eq!(publish(&mut ws, &format!("D{i}")).await["op"], "ACK");
        }
    });
    wait_for(Duration::from_secs(10), "replica catch-up", || {
        caught_up(&primary, &replica)
    });
    drop(replica);
    // Asynchronous replication: these acknowledged writes never reach the replica.
    rt.block_on(async {
        let mut ws = session(&primary.ws_url()).await;
        for i in 0..5 {
            assert_eq!(publish(&mut ws, &format!("X{i}")).await["op"], "ACK");
        }
    });
    assert_eq!(primary.committed(), 15);
    drop(primary);

    let leader = Broker::spawn(
        rdir.path(),
        37506,
        37606,
        &["--replicate-from", &primary_admin],
    );
    let promoted = leader.promote();
    assert_eq!(promoted["promoted"], true, "{promoted}");
    assert_eq!(promoted["status"]["epoch"], 2);
    rt.block_on(async {
        let mut ws = session(&leader.ws_url()).await;
        for i in 0..3 {
            let ack = publish(&mut ws, &format!("Y{i}")).await;
            assert_eq!(ack["op"], "ACK", "{ack}");
            assert_eq!(offset(&ack), 11 + i, "epoch 2 reuses offsets 11..");
        }
    });

    let former = Broker::spawn(
        pdir.path(),
        37505,
        37605,
        &["--replicate-from", &leader.admin_ws()],
    );
    wait_for(Duration::from_secs(15), "reseeded catch-up", || {
        caught_up(&leader, &former) && former.keys() == leader.keys()
    });
    let keys = former.keys();
    assert!(keys.iter().all(|k| !k.starts_with('X')), "{keys:?}");
    assert_eq!(keys.len(), 13);
    let status = former.replication();
    assert_eq!(status["role"], "replica", "{status}");
    assert_eq!(status["epoch"], 2);
    assert_eq!(status["pendingReseed"], json!([]));

    // The new leader keeps leading although its fencer reaches the former primary.
    std::thread::sleep(Duration::from_millis(1_500));
    assert_eq!(leader.replication()["role"], "promoted");
    rt.block_on(async {
        let mut ws = session(&leader.ws_url()).await;
        assert_eq!(publish(&mut ws, "Z").await["op"], "ACK");
    });
    wait_for(Duration::from_secs(5), "live catch-up", || {
        caught_up(&leader, &former)
    });
}

#[test]
fn client_fails_over_with_no_gaps_or_duplicates() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (pdir, rdir) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let primary = Broker::spawn(
        pdir.path(),
        37507,
        37607,
        &[
            "--replication-sync-ack",
            "--replication-sync-timeout-ms",
            "3000",
        ],
    );
    let replica = Broker::spawn(
        rdir.path(),
        37508,
        37608,
        &[
            "--replicate-from",
            &primary.admin_ws(),
            "--promote-after-ms",
            "500",
        ],
    );
    wait_for(Duration::from_secs(10), "replica attached", || {
        primary.replication()["replicasConnected"] == 1
    });
    let endpoints = [primary.ws_url(), replica.ws_url()];
    let mut primary = Some(primary);

    rt.block_on(async {
        let mut publisher = FailoverClient::connect(FailoverConfig::new(endpoints.clone()))
            .await
            .expect("publisher");
        let mut subscriber = FailoverClient::connect(FailoverConfig::new(endpoints.clone()))
            .await
            .expect("subscriber");
        assert_eq!(publisher.leader(), endpoints[0]);
        subscriber
            .subscribe("all", "orders", None, Start::After(0))
            .await
            .expect("subscribe");

        let mut published = Vec::new();
        for i in 0..200u64 {
            if i == 100 {
                // SIGKILL the primary; the replica promotes itself after 500 ms of silence.
                drop(primary.take());
            }
            let key = format!("C{i:03}");
            let off = publisher
                .publish("orders", &key, json!({"desk": "rates", "n": i}))
                .await
                .expect("publish survives failover");
            published.push((off.offset, key));
        }
        assert_eq!(publisher.leader(), endpoints[1]);
        assert_eq!(publisher.epoch(), 2);
        let expected: Vec<u64> = (1..=200).collect();
        assert_eq!(
            published.iter().map(|p| p.0).collect::<Vec<_>>(),
            expected,
            "no publish lost or applied twice"
        );

        let mut delivered = Vec::new();
        let mut failovers = Vec::new();
        while delivered.len() < published.len() {
            match subscriber
                .next_event(Duration::from_secs(20))
                .await
                .unwrap()
            {
                Some(Event::Upsert { offset, key, .. }) => delivered.push((offset, key)),
                Some(Event::FailedOver { leader, epoch }) => failovers.push((leader, epoch)),
                Some(other) => panic!("unexpected {other:?}"),
                None => panic!("stalled after {} of {}", delivered.len(), published.len()),
            }
        }
        assert_eq!(delivered, published, "every change once, in order");
        assert_eq!(failovers, vec![(endpoints[1].clone(), 2)]);
        assert!(subscriber
            .next_event(Duration::from_millis(300))
            .await
            .unwrap()
            .is_none());
    });

    // The old primary comes back on its old address: the new leader fences it and clients
    // that list it first still land on the new leader.
    let restarted = Broker::spawn(pdir.path(), 37507, 37607, &[]);
    rt.block_on(async {
        let (_, stale) = hello(&restarted.ws_url(), Some(2)).await;
        assert_eq!(stale["code"], "NOT_LEADER", "{stale}");
    });
    wait_for(Duration::from_secs(10), "stale primary fenced", || {
        restarted.replication()["role"] == "fenced"
    });
    rt.block_on(async {
        let client = FailoverClient::connect(FailoverConfig::new(endpoints.clone()))
            .await
            .expect("connect");
        assert_eq!(client.leader(), endpoints[1]);
        assert_eq!(client.epoch(), 2);
    });
}

/// Release Gate V1: a fence that cannot be persisted is not confirmed and takes no writes,
/// and a broker restarted with an unverifiable epoch record serves reads but rejects writes
/// until an operator promotes it with an explicit epoch.
#[test]
fn unpersisted_fence_and_unknown_ownership_restart_reject_writes() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let pdir = TempDir::new().unwrap();
    let mut primary = Broker::spawn(pdir.path(), 37509, 37609, &[]);
    rt.block_on(async {
        let mut ws = session(&primary.ws_url()).await;
        for i in 0..5 {
            assert_eq!(publish(&mut ws, &format!("W{i}")).await["op"], "ACK");
        }
    });
    let before = primary.keys();

    // Fault injection: the epoch record's temp path is a directory, so its save fails.
    let blocker = pdir.path().join("replication_epoch.json.tmp");
    std::fs::create_dir(&blocker).unwrap();
    let (code, fenced) = http_post(
        primary.admin_port,
        "/admin/v1/replication/fence",
        &json!({"epoch": 2, "leaderWs": "ws://127.0.0.1:1/v1/ws"}),
    );
    assert_eq!(code, 503, "{fenced}");
    assert_eq!(fenced["reply"]["accepted"], false, "{fenced}");
    assert!(fenced["reply"]["error"].is_string(), "{fenced}");
    let status = primary.replication();
    assert_eq!(status["role"], "fenced", "{status}");
    assert_eq!(status["fenceUnpersisted"], true, "{status}");
    rt.block_on(async {
        let (_, refused) = hello(&primary.ws_url(), None).await;
        assert_eq!(refused["code"], "NOT_LEADER", "{refused}");
    });
    assert_eq!(
        primary.committed(),
        5,
        "no stale write after the failed fence"
    );

    // Restart with an epoch record that cannot be verified.
    drop(primary);
    std::fs::remove_dir(&blocker).unwrap();
    std::fs::write(pdir.path().join("replication_epoch.json"), b"{\"node\":").unwrap();
    primary = Broker::spawn(pdir.path(), 37509, 37609, &[]);
    let status = primary.replication();
    assert_eq!(status["role"], "read_only", "{status}");
    assert_eq!(status["ownership"], "unknown", "{status}");
    rt.block_on(async {
        let (mut ws, welcome) = hello(&primary.ws_url(), None).await;
        assert_eq!(welcome["op"], "WELCOME", "reads still served: {welcome}");
        assert_eq!(welcome["role"], "read_only");
        let refused = publish(&mut ws, "STALE").await;
        assert_eq!(refused["code"], "NOT_LEADER", "{refused}");
        assert_eq!(refused["leaderWs"], Value::Null, "{refused}");
    });
    assert_eq!(primary.keys(), before);
    assert_eq!(primary.committed(), 5);

    let (code, refused) = http_post(
        primary.admin_port,
        "/admin/v1/replication/promote",
        &json!({}),
    );
    assert_eq!(code, 409, "{refused}");
    assert_eq!(refused["promoted"], false);
    assert_eq!(primary.replication()["role"], "read_only");

    let (code, promoted) = http_post(
        primary.admin_port,
        "/admin/v1/replication/promote",
        &json!({"epoch": 3}),
    );
    assert_eq!(code, 200, "{promoted}");
    assert_eq!(promoted["promoted"], true, "{promoted}");
    assert_eq!(promoted["status"]["epoch"], 3);
    assert_eq!(promoted["status"]["role"], "primary");
    rt.block_on(async {
        let mut ws = session(&primary.ws_url()).await;
        let ack = publish(&mut ws, "AFTER").await;
        assert_eq!(ack["op"], "ACK", "{ack}");
        assert_eq!(offset(&ack), 6);
    });
}

/// Every journal entry of `orders` replayed from bookmark 0, as `(offset, key)`.
async fn replay_all(url: &str) -> Vec<(u64, String)> {
    let mut ws = session(url).await;
    let sub = json!({"op":"SUBSCRIBE","rid":"r","sid":"audit","topic":"orders","bookmark":"0"});
    ws.send(Message::Text(sub.to_string())).await.unwrap();
    let mut entries = Vec::new();
    loop {
        let msg = match tokio::time::timeout(Duration::from_millis(750), ws.next()).await {
            Ok(Some(Ok(Message::Text(t)))) => serde_json::from_str::<Value>(&t).unwrap(),
            Ok(Some(Ok(_))) => continue,
            _ => break,
        };
        if msg["op"] == "UPSERT" {
            let off = msg["offset"].as_str().unwrap().parse().unwrap();
            entries.push((off, msg["key"].as_str().unwrap().to_string()));
        }
    }
    entries
}

/// WebSocket proxy in front of `upstream` that forwards every frame except the `ACK` for
/// the publish of `key`: it reports that acknowledged offset on `committed`, then holds the
/// connection until `cut` fires and drops it. Later connections are forwarded normally while
/// `upstream` is reachable, and dropped otherwise.
async fn drop_after_commit_proxy(
    upstream: String,
    key: &'static str,
    committed: tokio::sync::mpsc::UnboundedSender<u64>,
    cut: std::sync::Arc<tokio::sync::Notify>,
) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/v1/ws", listener.local_addr().unwrap());
    let armed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
    tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
            let (upstream, committed, cut, armed) = (
                upstream.clone(),
                committed.clone(),
                cut.clone(),
                armed.clone(),
            );
            tokio::spawn(async move {
                let Ok(client) = tokio_tungstenite::accept_async(tcp).await else {
                    return;
                };
                let Ok((server, _)) = connect_async(&upstream).await else {
                    return;
                };
                let (mut client_tx, mut client_rx) = client.split();
                let (mut server_tx, mut server_rx) = server.split();
                let target_rid = std::sync::Arc::new(parking_lot::Mutex::new(None::<String>));
                let watch_rid = target_rid.clone();
                let to_server = async move {
                    while let Some(Ok(msg)) = client_rx.next().await {
                        if let Message::Text(t) = &msg {
                            let v: Value = serde_json::from_str(t).unwrap_or_default();
                            if v["op"] == "PUBLISH" && v["key"] == key {
                                *watch_rid.lock() = v["rid"].as_str().map(str::to_string);
                            }
                        }
                        if server_tx.send(msg).await.is_err() {
                            return;
                        }
                    }
                };
                let to_client = async move {
                    while let Some(Ok(msg)) = server_rx.next().await {
                        if let Message::Text(t) = &msg {
                            let v: Value = serde_json::from_str(t).unwrap_or_default();
                            let is_target = v["op"] == "ACK"
                                && target_rid.lock().as_deref() == v["rid"].as_str()
                                && v["rid"].is_string();
                            if is_target && armed.swap(false, std::sync::atomic::Ordering::SeqCst) {
                                committed.send(offset(&v)).unwrap();
                                cut.notified().await;
                                return;
                            }
                        }
                        if client_tx.send(msg).await.is_err() {
                            return;
                        }
                    }
                };
                tokio::select! {
                    _ = to_server => {}
                    _ = to_client => {}
                }
            });
        }
    });
    url
}

/// Review finding V2: the connection drops after the leader committed a publish but before
/// the client saw its acknowledgement, the leader then dies, and the client's retry lands on
/// the promoted replica. The retry carries the same producer identity, so the result is one
/// logical publish: one journal entry, one SOW row, one subscriber delivery, and the
/// original offset returned to the publisher.
#[test]
fn drop_after_commit_failover_retry_is_one_logical_publish() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (pdir, rdir) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let sync = [
        "--replication-sync-ack",
        "--replication-sync-timeout-ms",
        "3000",
    ];
    let primary = Broker::spawn(pdir.path(), 37511, 37611, &sync);
    let replica = Broker::spawn(
        rdir.path(),
        37512,
        37612,
        &["--replicate-from", &primary.admin_ws()],
    );
    wait_for(Duration::from_secs(10), "replica attached", || {
        primary.replication()["replicasConnected"] == 1
    });
    let (primary_ws, replica_ws) = (primary.ws_url(), replica.ws_url());
    let mut primary = Some(primary);

    let sow_keys = rt.block_on(async {
        let (committed_tx, mut committed_rx) = tokio::sync::mpsc::unbounded_channel();
        let cut = std::sync::Arc::new(tokio::sync::Notify::new());
        let proxy =
            drop_after_commit_proxy(primary_ws.clone(), "DROP", committed_tx, cut.clone()).await;
        let mut subscriber = FailoverClient::connect(FailoverConfig::new([
            primary_ws.clone(),
            replica_ws.clone(),
        ]))
        .await
        .expect("subscriber");
        subscriber
            .subscribe("all", "orders", None, Start::After(0))
            .await
            .expect("subscribe");
        let mut publisher =
            FailoverClient::connect(FailoverConfig::new([proxy.clone(), replica_ws.clone()]))
                .await
                .expect("publisher");
        assert_eq!(publisher.leader(), proxy);

        let mut keys: Vec<String> = (0..5).map(|i| format!("P{i}")).collect();
        for (i, key) in keys.iter().enumerate() {
            let off = publisher
                .publish("orders", key, json!({"n": i}))
                .await
                .unwrap();
            assert_eq!(off.offset, i as u64 + 1);
        }

        let retried = tokio::spawn(async move {
            let off = publisher.publish("orders", "DROP", json!({"n": 5})).await;
            (publisher, off)
        });
        let committed = tokio::time::timeout(Duration::from_secs(10), committed_rx.recv())
            .await
            .expect("DROP committed")
            .unwrap();
        assert_eq!(committed, 6);
        // The ACK only went out once the replica journaled offset 6 (sync-ack).
        drop(primary.take());
        let promoted = replica.promote();
        assert_eq!(promoted["promoted"], true, "{promoted}");
        cut.notify_one();

        let (mut publisher, off) = retried.await.unwrap();
        assert_eq!(
            off.expect("retry succeeds on the new leader").offset,
            committed,
            "the retry is acknowledged at the original offset"
        );
        assert_eq!(publisher.leader(), replica_ws);
        keys.push("DROP".into());
        for i in 5..10 {
            let key = format!("P{i}");
            let off = publisher
                .publish("orders", &key, json!({"n": i + 1}))
                .await
                .unwrap();
            assert_eq!(
                off.offset,
                i as u64 + 2,
                "no offset was spent on a duplicate"
            );
            keys.push(key);
        }
        let expected: Vec<(u64, String)> = keys
            .iter()
            .enumerate()
            .map(|(i, k)| (i as u64 + 1, k.clone()))
            .collect();

        let mut delivered = Vec::new();
        while delivered.len() < expected.len() {
            match subscriber
                .next_event(Duration::from_secs(20))
                .await
                .unwrap()
            {
                Some(Event::Upsert { offset, key, .. }) => delivered.push((offset, key)),
                Some(Event::FailedOver { .. }) => {}
                Some(other) => panic!("unexpected {other:?}"),
                None => panic!("stalled after {delivered:?}"),
            }
        }
        assert_eq!(delivered, expected, "subscriber sees DROP exactly once");
        assert!(subscriber
            .next_event(Duration::from_millis(300))
            .await
            .unwrap()
            .is_none());

        assert_eq!(
            replay_all(&replica_ws).await,
            expected,
            "one journal entry each"
        );
        keys.sort();
        keys
    });
    assert_eq!(replica.committed(), 11);
    assert_eq!(replica.keys(), sow_keys, "one SOW row per logical publish");
}

/// The same producer identity sent twice to one broker, including across a restart, is
/// applied once; reusing it for another key is a conflict.
#[test]
fn producer_identity_dedups_retries_across_restart() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let dir = TempDir::new().unwrap();
    let frame = |rid: &str, key: &str, seq: u64| {
        Message::Text(
            json!({"op":"PUBLISH","rid":rid,"topic":"orders","key":key,"data":{"desk":"fx"},
                   "producerId":"p-1","producerSeq":seq})
            .to_string(),
        )
    };
    let mut broker = Broker::spawn(dir.path(), 37513, 37613, &[]);
    rt.block_on(async {
        let mut ws = session(&broker.ws_url()).await;
        ws.send(frame("a", "K1", 1)).await.unwrap();
        let first = next_frame(&mut ws).await.unwrap();
        assert_eq!(first["op"], "ACK", "{first}");
        assert_eq!(first.get("duplicate"), None);
        ws.send(frame("b", "K1", 1)).await.unwrap();
        let again = next_frame(&mut ws).await.unwrap();
        assert_eq!(again["op"], "ACK", "{again}");
        assert_eq!(again["offset"], first["offset"]);
        assert_eq!(again["duplicate"], true);
        ws.send(frame("c", "K2", 1)).await.unwrap();
        let conflict = next_frame(&mut ws).await.unwrap();
        assert_eq!(conflict["code"], "SEQUENCE_CONFLICT", "{conflict}");
        ws.send(frame("d", "K2", 2)).await.unwrap();
        assert_eq!(offset(&next_frame(&mut ws).await.unwrap()), 2);
        let half = json!({"op":"PUBLISH","rid":"e","topic":"orders","key":"K3","data":{},
                          "producerId":"p-1"});
        ws.send(Message::Text(half.to_string())).await.unwrap();
        assert_eq!(next_frame(&mut ws).await.unwrap()["code"], "BAD_SCHEMA");
    });
    assert_eq!(broker.committed(), 2);

    drop(broker);
    broker = Broker::spawn(dir.path(), 37513, 37613, &[]);
    rt.block_on(async {
        let mut ws = session(&broker.ws_url()).await;
        ws.send(frame("f", "K1", 1)).await.unwrap();
        let replayed = next_frame(&mut ws).await.unwrap();
        assert_eq!(replayed["duplicate"], true, "{replayed}");
        assert_eq!(offset(&replayed), 1);
        ws.send(frame("g", "K3", 3)).await.unwrap();
        assert_eq!(offset(&next_frame(&mut ws).await.unwrap()), 3);
    });
    assert_eq!(broker.committed(), 3);
}
