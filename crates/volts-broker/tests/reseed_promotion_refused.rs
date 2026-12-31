//! V02: promotion is refused while replacement snapshots are pending (W12-08).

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
        Self::spawn_env(data_dir, ws_port, admin_port, extra, &[])
    }

    fn spawn_env(
        data_dir: &Path,
        ws_port: u16,
        admin_port: u16,
        extra: &[&str],
        env: &[(&str, &str)],
    ) -> Self {
        let (ws_port, admin_port) = (ports::port(ws_port), ports::port(admin_port));
        let child = Command::new(PathBuf::from(env!("CARGO_BIN_EXE_volts-broker")))
            .envs(env.iter().copied())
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
        wait_for(Duration::from_secs(15), "admin and WS up", || {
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

    fn promote(&self) -> (u16, Value) {
        http_post(self.admin_port, "/admin/v1/replication/promote", &json!({}))
    }

    fn replication(&self) -> Value {
        self.get("/admin/v1/replication")
    }

    fn rows(&self) -> Vec<Value> {
        let mut rows = self.get("/admin/v1/sow?topic=orders&limit=10000")["rows"]
            .as_array()
            .unwrap()
            .clone();
        rows.sort_by(|a, b| a["key"].as_str().cmp(&b["key"].as_str()));
        rows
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
        .expect("write");
    let mut buf = String::new();
    stream.read_to_string(&mut buf).unwrap();
    let status = buf
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|c| c.parse().ok())
        .unwrap_or(0);
    let json_body = buf.split("\r\n\r\n").nth(1).unwrap_or("{}");
    (
        status,
        serde_json::from_str(json_body.trim()).unwrap_or(json!({})),
    )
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

fn caught_up(leader: &Broker, replica: &Broker) -> bool {
    let l = leader.replication();
    let r = replica.replication();
    let topics = l["topics"].as_object().expect("leader topics");
    topics.iter().all(|(t, lv)| {
        let lag = lv["lagEntries"].as_u64().unwrap_or(0);
        let applied = r["topics"][t]["appliedOffset"].as_u64().unwrap_or(0);
        let head = lv["primaryHead"].as_u64().unwrap_or(0);
        lag == 0 || applied >= head
    })
}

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

async fn session(url: &str) -> Ws {
    let (mut ws, _) = connect_async(url).await.expect("ws connect");
    ws.send(Message::Text(
        json!({"op":"HELLO","rid":"h","versions":[1]}).to_string(),
    ))
    .await
    .unwrap();
    let reply = next_frame(&mut ws).await.expect("HELLO reply");
    assert_eq!(reply["op"], "WELCOME", "{reply}");
    ws
}

async fn publish(ws: &mut Ws, key: &str) -> Value {
    let frame = json!({
        "op": "PUBLISH",
        "rid": key,
        "topic": "orders",
        "key": key,
        "data": {"desk": "rates", "key": key},
    });
    ws.send(Message::Text(frame.to_string())).await.unwrap();
    next_frame(ws).await.expect("publish reply")
}

async fn subscribe_not_serving(url: &str) -> Value {
    let mut ws = session(url).await;
    let sub = json!({
        "op": "SUBSCRIBE",
        "rid": "sub-1",
        "sid": "s1",
        "topic": "orders",
        "snapshot": true,
    });
    ws.send(Message::Text(sub.to_string())).await.unwrap();
    loop {
        let v = next_frame(&mut ws).await.expect("subscribe frame");
        if v["op"] == "ERROR" {
            return v;
        }
        if v["op"] == "SNAPSHOT_END" {
            panic!("subscribe served stale snapshot during reseed: {v}");
        }
    }
}

#[test]
fn refuse_promotion_while_reseed_pending_then_complete() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (pdir, rdir) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let primary = Broker::spawn(pdir.path(), 38505, 38605, &[]);
    let primary_admin = primary.admin_ws();
    let replica = Broker::spawn(
        rdir.path(),
        38506,
        38606,
        &["--replicate-from", &primary_admin],
    );
    rt.block_on(async {
        let mut ws = session(&primary.ws_url()).await;
        for i in 0..10 {
            assert_eq!(publish(&mut ws, &format!("D{i}")).await["op"], "ACK");
        }
    });
    wait_for(Duration::from_secs(15), "initial catch-up", || {
        caught_up(&primary, &replica)
    });
    drop(replica);
    rt.block_on(async {
        let mut ws = session(&primary.ws_url()).await;
        for i in 0..5 {
            assert_eq!(publish(&mut ws, &format!("X{i}")).await["op"], "ACK");
        }
    });
    drop(primary);

    let leader = Broker::spawn(
        rdir.path(),
        38506,
        38606,
        &["--replicate-from", &primary_admin],
    );
    let (code, promoted) = leader.promote();
    assert_eq!(code, 200, "{promoted}");
    assert_eq!(promoted["promoted"], true);

    let former = Broker::spawn_env(
        pdir.path(),
        38505,
        38605,
        &[
            "--replicate-from",
            &leader.admin_ws(),
            "--promote-after-ms",
            "300",
        ],
        &[("VOLTS_REPL_HOLD_RESEED", "1")],
    );

    wait_for(Duration::from_secs(10), "reseed pending while held", || {
        former.replication()["pendingReseed"]
            .as_array()
            .is_some_and(|a| !a.is_empty())
    });

    let (code, reply) = former.promote();
    assert_eq!(code, 409, "{reply}");
    assert_eq!(reply["promoted"], false);
    assert_eq!(reply["promotionRefused"]["reason"], "reseed_pending");
    let err = rt.block_on(subscribe_not_serving(&former.ws_url()));
    assert_eq!(err["code"], "NOT_SERVING");

    drop(former);
    let restarted = Broker::spawn_env(
        pdir.path(),
        38505,
        38605,
        &[
            "--replicate-from",
            &leader.admin_ws(),
            "--promote-after-ms",
            "300",
        ],
        &[("VOLTS_REPL_HOLD_RESEED", "1")],
    );
    let (code, reply) = restarted.promote();
    assert_eq!(code, 409, "{reply}");
    assert_eq!(reply["promotionRefused"]["reason"], "reseed_pending");

    std::fs::write(pdir.path().join("reseed-hold.release"), b"go").unwrap();

    wait_for(Duration::from_secs(20), "reseed complete", || {
        restarted.replication()["pendingReseed"]
            .as_array()
            .is_some_and(|a| a.is_empty())
            && caught_up(&leader, &restarted)
    });

    assert_eq!(restarted.rows(), leader.rows());

    let (code, ok) = restarted.promote();
    assert_eq!(code, 200, "{ok}");
    assert_eq!(ok["promoted"], true);
    assert_eq!(restarted.replication()["servingState"]["state"], "serving");
}
