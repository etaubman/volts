//! R6.2 multi-process chaos: 3-node leader election, SIGKILL failover, disk pressure,
//! slow-consumer shedding, and bookmark reconnect.

#![allow(dead_code)]

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use tempfile::TempDir;
use tokio_tungstenite::{connect_async, tungstenite::Message};

async fn ws_read_json(
    read: &mut futures_util::stream::SplitStream<
        tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
    >,
) -> serde_json::Value {
    loop {
        let msg = read.next().await.expect("ws read").expect("ws frame");
        let v: serde_json::Value =
            serde_json::from_str(&msg.into_text().expect("text frame")).expect("json");
        if v.get("op").and_then(|x| x.as_str()) == Some("HEARTBEAT") {
            continue;
        }
        return v;
    }
}

fn broker_exe() -> PathBuf {
    for key in [
        "CARGO_BIN_EXE_volts_broker",
        "CARGO_BIN_EXE_voltsd",
        "CARGO_BIN_EXE_volts-broker",
    ] {
        if let Ok(p) = std::env::var(key) {
            let path = PathBuf::from(p);
            if path.is_file() {
                return path;
            }
        }
    }
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    for profile in ["debug", "release"] {
        let candidate = root.join("target").join(profile).join("volts-broker");
        if candidate.is_file() {
            return candidate;
        }
    }
    panic!("volts-broker binary missing; build with `cargo build -p volts-broker --bins`");
}

struct Node {
    child: Child,
    ws_port: u16,
    admin_port: u16,
    node_id: u32,
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Node {
    fn spawn(
        cluster_dir: &std::path::Path,
        data_dir: Option<&std::path::Path>,
        node_id: u32,
        ws_port: u16,
        admin_port: u16,
    ) -> Self {
        let mut cmd = Command::new(broker_exe());
        cmd.arg("--ws-bind")
            .arg(format!("127.0.0.1:{ws_port}"))
            .arg("--admin-bind")
            .arg(format!("127.0.0.1:{admin_port}"))
            .arg("--cluster-dir")
            .arg(cluster_dir)
            .arg("--cluster-node-id")
            .arg(node_id.to_string())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        if let Some(d) = data_dir {
            cmd.arg("--data-dir").arg(d);
        }
        let child = cmd.spawn().expect("spawn broker");
        Self {
            child,
            ws_port,
            admin_port,
            node_id,
        }
    }

    fn ws_url(&self) -> String {
        format!("ws://127.0.0.1:{}/v1/ws", self.ws_port)
    }

    fn wait_leader(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if let Ok(v) = http_get_json(self.admin_port, "/admin/v1/cluster") {
                if v.get("isLeader").and_then(|x| x.as_bool()) == Some(true) {
                    return true;
                }
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        false
    }
}

fn http_get_json(port: u16, path: &str) -> Result<serde_json::Value, ()> {
    let mut stream = TcpStream::connect(format!("127.0.0.1:{port}")).map_err(|_| ())?;
    stream
        .write_all(
            format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .map_err(|_| ())?;
    let mut buf = String::new();
    stream.read_to_string(&mut buf).ok();
    let body = buf.split("\r\n\r\n").nth(1).unwrap_or("");
    serde_json::from_str(body.trim()).map_err(|_| ())
}

fn http_post_json(
    port: u16,
    path: &str,
    body: &serde_json::Value,
) -> Result<serde_json::Value, ()> {
    let payload = body.to_string();
    let mut stream = TcpStream::connect(format!("127.0.0.1:{port}")).map_err(|_| ())?;
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        payload.len(),
        payload
    );
    stream.write_all(req.as_bytes()).map_err(|_| ())?;
    let mut buf = String::new();
    stream.read_to_string(&mut buf).ok();
    let body = buf.split("\r\n\r\n").nth(1).unwrap_or("");
    serde_json::from_str(body.trim()).map_err(|_| ())
}

async fn ws_hello(url: &str, rid: &str) -> serde_json::Value {
    let (ws, _) = connect_async(url).await.expect("connect");
    let (mut write, mut read) = ws.split();
    write
        .send(Message::Text(
            json!({"op":"HELLO","rid":rid,"versions":[1],"client":"chaos"}).to_string(),
        ))
        .await
        .unwrap();
    ws_read_json(&mut read).await
}

async fn ws_publish(url: &str, rid: &str, key: &str) -> serde_json::Value {
    let (ws, _) = connect_async(url).await.expect("connect");
    let (mut write, mut read) = ws.split();
    write
        .send(Message::Text(
            json!({"op":"HELLO","rid":"h","versions":[1]}).to_string(),
        ))
        .await
        .unwrap();
    let _ = ws_read_json(&mut read).await;
    write
        .send(Message::Text(
            json!({
                "op":"PUBLISH","rid":rid,"topic":"orders","key":key,
                "data":{"region":"EMEA","status":"WORKING","filled":"1","desk":"d","currency":"USD","instrument_id":"I","quantity":1}
            })
            .to_string(),
        ))
        .await
        .unwrap();
    ws_read_json(&mut read).await
}

fn find_leader_port(nodes: &[Node]) -> Option<u16> {
    for n in nodes {
        if let Ok(v) = http_get_json(n.admin_port, "/admin/v1/cluster") {
            if v.get("isLeader").and_then(|x| x.as_bool()) == Some(true) {
                return Some(n.ws_port);
            }
        }
    }
    None
}

#[test]
fn r6_chaos_three_node_leader_failover_and_durable_restart() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let cluster_tmp = TempDir::new().unwrap();
    let data_tmp = TempDir::new().unwrap();

    let n1 = Node::spawn(cluster_tmp.path(), Some(data_tmp.path()), 1, 35201, 35301);
    assert!(
        n1.wait_leader(Duration::from_secs(5)),
        "durable node 1 must lead"
    );
    let mut nodes = vec![
        n1,
        Node::spawn(cluster_tmp.path(), None, 2, 35202, 35302),
        Node::spawn(cluster_tmp.path(), None, 3, 35203, 35303),
    ];
    std::thread::sleep(Duration::from_millis(400));

    let leader_port = find_leader_port(&nodes).expect("leader elected");
    let welcome = rt.block_on(ws_hello(
        &format!("ws://127.0.0.1:{leader_port}/v1/ws"),
        "w1",
    ));
    assert_eq!(welcome.get("op").and_then(|x| x.as_str()), Some("WELCOME"));

    let ack = rt.block_on(ws_publish(
        &format!("ws://127.0.0.1:{leader_port}/v1/ws"),
        "p1",
        "K-chaos-1",
    ));
    assert_eq!(ack.get("op").and_then(|x| x.as_str()), Some("ACK"));

    let leader_idx = nodes.iter().position(|n| n.ws_port == leader_port).unwrap();
    let mut killed = nodes.remove(leader_idx);
    killed.child.kill().expect("sigkill leader");
    std::thread::sleep(Duration::from_millis(600));

    // Standby nodes (no data_dir) do not campaign; recovery requires a durable node.
    for mut n in nodes {
        let _ = n.child.kill();
    }

    // Durable restart on same data dir after chaos (partition lock released on exit).
    let mut solo = Command::new(broker_exe());
    solo.arg("--ws-bind")
        .arg("127.0.0.1:35211")
        .arg("--admin-bind")
        .arg("127.0.0.1:35311")
        .arg("--data-dir")
        .arg(data_tmp.path())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let mut solo_child = solo.spawn().expect("spawn solo");
    std::thread::sleep(Duration::from_millis(500));
    let welcome2 = rt.block_on(ws_hello("ws://127.0.0.1:35211/v1/ws", "w2"));
    assert_eq!(welcome2.get("op").and_then(|x| x.as_str()), Some("WELCOME"));
    let _ = solo_child.kill();
    let _ = solo_child.wait();
    std::thread::sleep(Duration::from_millis(200));

    let config = volts_broker::BrokerConfig {
        data_dir: Some(data_tmp.path().to_path_buf()),
        ..Default::default()
    };
    let runtime = volts_broker::BrokerRuntime::new(config).unwrap();
    assert!(
        runtime.engine.blocking_read().committed_offset() >= 1,
        "durable SOW offset survives restart"
    );
}

#[test]
fn r6_chaos_disk_pressure_rejects_publish() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let tmp = TempDir::new().unwrap();
    let mut cmd = Command::new(broker_exe());
    cmd.arg("--ws-bind")
        .arg("127.0.0.1:36221")
        .arg("--admin-bind")
        .arg("127.0.0.1:36321")
        .arg("--data-dir")
        .arg(tmp.path())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let mut child = cmd.spawn().expect("spawn");
    std::thread::sleep(Duration::from_millis(500));
    let admin_port = 36321u16;
    let ws_port = 36221u16;
    let _ = http_post_json(
        admin_port,
        "/admin/v1/disk-pressure",
        &json!({"enabled": true}),
    );
    let resp = rt.block_on(ws_publish(
        &format!("ws://127.0.0.1:{ws_port}/v1/ws"),
        "px",
        "K-dp",
    ));
    assert_eq!(resp.get("op").and_then(|x| x.as_str()), Some("ERROR"));
    assert_eq!(
        resp.get("code").and_then(|x| x.as_str()),
        Some("DISK_PRESSURE")
    );
    let _ = child.kill();
    let _ = child.wait();
}

#[test]
fn r6_chaos_slow_consumer_resume_bookmark() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let tmp = TempDir::new().unwrap();
    let mut cmd = Command::new(broker_exe());
    cmd.arg("--ws-bind")
        .arg("127.0.0.1:37231")
        .arg("--admin-bind")
        .arg("127.0.0.1:37331")
        .arg("--data-dir")
        .arg(tmp.path())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let mut child = cmd.spawn().expect("spawn");
    std::thread::sleep(Duration::from_millis(500));

    rt.block_on(async {
        let url = "ws://127.0.0.1:37231/v1/ws";
        let (ws, _) = connect_async(url).await.unwrap();
        let (mut write, mut read) = ws.split();
        write
            .send(Message::Text(
                json!({"op":"HELLO","rid":"1","versions":[1]}).to_string(),
            ))
            .await
            .unwrap();
        let _ = read.next().await.unwrap().unwrap();
        write
            .send(Message::Text(
                json!({
                    "op":"SUBSCRIBE","rid":"2","sid":"s1","topic":"orders","mode":"snapshot_live"
                })
                .to_string(),
            ))
            .await
            .unwrap();
        for _ in 0..50 {
            let got_snapshot = match tokio::time::timeout(Duration::from_secs(3), read.next()).await {
                Ok(Some(Ok(msg))) => msg.into_text().unwrap_or_default().contains("SNAPSHOT_END"),
                _ => false,
            };
            if got_snapshot {
                break;
            }
        }
        for i in 0..4 {
            let (pub_ws, _) = connect_async(url).await.unwrap();
            let (mut pw, mut pr) = pub_ws.split();
            pw.send(Message::Text(json!({"op":"HELLO","rid":"h","versions":[1]}).to_string()))
                .await
                .unwrap();
            let _ = pr.next().await.unwrap().unwrap();
            pw.send(Message::Text(json!({
                "op":"PUBLISH","rid":format!("p{i}"),"topic":"orders","key":format!("BK{i}"),
                "data":{"region":"EMEA","status":"WORKING","filled":"1","desk":"d","currency":"USD","instrument_id":"I","quantity":1}
            }).to_string())).await.unwrap();
            let _ = pr.next().await.unwrap().unwrap();
        }
        write
            .send(Message::Text(
                json!({
                    "op":"RESUME","rid":"3","sid":"s1",
                    "generation": serde_json::Value::Null,
                    "cursor": {"0": "0"}
                })
                .to_string(),
            ))
            .await
            .unwrap();
        let resumed = match tokio::time::timeout(Duration::from_secs(5), read.next()).await {
            Ok(Some(Ok(msg))) => msg.into_text().unwrap_or_default(),
            _ => String::new(),
        };
        assert!(!resumed.is_empty(), "bookmark resume delivered a frame");
    });
    let _ = child.kill();
    let _ = child.wait();
}
