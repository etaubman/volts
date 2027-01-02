//! Real broker processes for lifecycle tests: started from a data directory, stopped by
//! signal, every exit recorded, and read back over the wire by value.
//!
//! With `VOLTS_LIFECYCLE_LOG` set, each exit is also appended there as a JSON line; the
//! verification gates put those lines in their evidence.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio_tungstenite::{connect_async, tungstenite::Message};

#[path = "ports.rs"]
pub mod ports;

pub type Ws =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// Published documents by key.
pub type Rows = BTreeMap<String, Value>;

/// Members the broker fills in when a publisher leaves them out.
const FILLED_IN: [&str; 4] = ["orderId", "filled", "status", "region"];

pub struct Broker {
    role: String,
    child: Child,
    pub ws_port: u16,
    pub admin_port: u16,
}

/// How a broker process ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Exit {
    pub code: Option<i32>,
    pub signal: Option<i32>,
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Broker {
    /// Start a process and wait until its admin port answers. `role` names it in the record;
    /// the ports are fixed inputs of [`ports::port`].
    pub fn start(
        role: &str,
        ws_port: u16,
        admin_port: u16,
        data_dir: Option<&Path>,
        extra: &[&str],
    ) -> Self {
        Self::start_with_env(role, ws_port, admin_port, data_dir, extra, &[])
    }

    pub fn start_with_env(
        role: &str,
        ws_port: u16,
        admin_port: u16,
        data_dir: Option<&Path>,
        extra: &[&str],
        env: &[(&str, &str)],
    ) -> Self {
        let (ws_port, admin_port) = (ports::port(ws_port), ports::port(admin_port));
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_volts-broker"));
        cmd.envs(env.iter().copied())
            .arg("--ws-bind")
            .arg(format!("127.0.0.1:{ws_port}"))
            .arg("--admin-bind")
            .arg(format!("127.0.0.1:{admin_port}"))
            .args(extra)
            .stdout(Stdio::null())
            // Preserve fatal shutdown diagnostics in the test log.
            .stderr(Stdio::inherit());
        if let Some(dir) = data_dir {
            cmd.arg("--data-dir").arg(dir);
        }
        let mut broker = Self {
            role: role.into(),
            child: cmd.spawn().expect("spawn broker"),
            ws_port,
            admin_port,
        };
        wait_for(Duration::from_secs(20), &format!("{role} up"), || {
            if let Some(status) = broker.child.try_wait().expect("broker status") {
                panic!("{} exited while starting: {status}", broker.role);
            }
            http(admin_port, "GET", "/admin/v1/replication", None).is_some()
                && TcpStream::connect(("127.0.0.1", ws_port)).is_ok()
        });
        broker
    }

    /// Ask the process to shut down (SIGTERM) and require a clean exit.
    pub fn stop(mut self) {
        let pid = self.child.id();
        #[cfg(unix)]
        // SAFETY: `pid` is our own unreaped child, so it cannot have been reused.
        let sent = unsafe { libc::kill(pid as i32, libc::SIGTERM) } == 0;
        #[cfg(not(unix))]
        let sent = self.child.kill().is_ok();
        assert!(sent, "signal {} ({pid})", self.role);
        let deadline = Instant::now() + Duration::from_secs(30);
        while self.child.try_wait().expect("broker status").is_none() {
            assert!(
                Instant::now() < deadline,
                "{} still running 30 s after SIGTERM",
                self.role
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        let exit = self.record("SIGTERM");
        if cfg!(unix) {
            let clean = Exit {
                code: Some(0),
                signal: None,
            };
            assert_eq!(exit, clean, "{} did not shut down cleanly", self.role);
        }
    }

    /// End the process without warning (SIGKILL), as a crash would.
    pub fn crash(mut self) {
        self.child.kill().expect("kill broker");
        let exit = self.record("SIGKILL");
        if cfg!(unix) {
            let killed = Exit {
                code: None,
                signal: Some(9),
            };
            assert_eq!(exit, killed, "{} ended before the kill", self.role);
        }
    }

    fn record(&mut self, request: &str) -> Exit {
        let status = self.child.wait().expect("reap broker");
        #[cfg(unix)]
        let signal = std::os::unix::process::ExitStatusExt::signal(&status);
        #[cfg(not(unix))]
        let signal = None;
        let exit = Exit {
            code: status.code(),
            signal,
        };
        let line = json!({
            "test": std::thread::current().name(),
            "role": self.role,
            "pid": self.child.id(),
            "request": request,
            "exitCode": exit.code,
            "exitSignal": exit.signal,
        })
        .to_string();
        eprintln!("broker exit: {line}");
        if let Some(path) = std::env::var_os("VOLTS_LIFECYCLE_LOG") {
            std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .and_then(|mut f| f.write_all(format!("{line}\n").as_bytes()))
                .expect("append to VOLTS_LIFECYCLE_LOG");
        }
        exit
    }

    pub fn ws_url(&self) -> String {
        format!("ws://127.0.0.1:{}/v1/ws", self.ws_port)
    }

    pub fn admin_ws(&self) -> String {
        format!("ws://127.0.0.1:{}", self.admin_port)
    }

    pub fn get(&self, path: &str) -> Value {
        http(self.admin_port, "GET", path, None).expect("admin GET")
    }

    pub fn post(&self, path: &str, body: &Value) -> Value {
        http(self.admin_port, "POST", path, Some(body)).expect("admin POST")
    }

    pub fn replication(&self) -> Value {
        self.get("/admin/v1/replication")
    }

    pub fn epoch(&self) -> u64 {
        self.replication()["epoch"].as_u64().expect("epoch")
    }

    pub fn committed(&self, topic: &str) -> u64 {
        self.get(&format!("/admin/v1/stats?topic={topic}"))["topics"][0]["committedOffset"]
            .as_u64()
            .unwrap_or(0)
    }

    /// Wait until this replica has applied everything `primary` committed on `topic`.
    pub fn wait_caught_up(&self, primary: &Broker, topic: &str) {
        let what = format!("{} to catch up with {}", self.role, primary.role);
        wait_for(Duration::from_secs(30), &what, || {
            let head = primary.committed(topic);
            let status = self.replication();
            let applied = status["topics"][topic]["appliedOffset"]
                .as_u64()
                .or_else(|| {
                    (topic == "orders")
                        .then(|| status["topics"]["events"]["appliedOffset"].as_u64())
                        .flatten()
                });
            status["connected"] == true && applied == Some(head) && self.committed(topic) == head
        });
    }

    /// Require the topic to hold exactly `expected`, value by value.
    pub async fn assert_rows(&self, topic: &str, expected: &Rows) {
        let mut ws = session(&self.ws_url()).await;
        let sub = json!({"op": "SUBSCRIBE", "rid": "s", "sid": "rows", "topic": topic});
        send(&mut ws, &sub).await;
        let mut rows = Rows::new();
        loop {
            let frame = next(&mut ws).await.expect("snapshot");
            match frame["op"].as_str() {
                Some("ROWS") => {
                    for row in frame["rows"].as_array().expect("rows") {
                        let key = row["key"].as_str().expect("key").to_string();
                        let doc = published(&row["data"], expected.get(&key));
                        assert!(rows.insert(key, doc).is_none(), "repeated row {row}");
                    }
                }
                Some("SNAPSHOT_END") => break,
                Some("ERROR") => panic!("{}: {frame}", self.role),
                _ => {}
            }
        }
        assert_same(&self.role, &rows, expected);
    }

    /// Require a replay from the first offset to deliver exactly `log`.
    pub async fn assert_replay(&self, topic: &str, log: &[(String, Value)]) {
        let mut ws = session(&self.ws_url()).await;
        let sub = json!({"op": "SUBSCRIBE", "rid": "s", "sid": "log", "topic": topic, "bookmark": "EPOCH"});
        send(&mut ws, &sub).await;
        expect_log(&mut ws, "REPLAY_END", log).await;
    }
}

/// Read until `count` UPSERT frames arrive or the deadline passes.
pub async fn drain_upserts(ws: &mut Ws, count: usize) {
    let mut got = 0;
    let deadline = Instant::now() + Duration::from_secs(10);
    while got < count && Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(500), next(ws)).await {
            Ok(Some(frame)) if frame["op"] == "UPSERT" => got += 1,
            Ok(Some(_)) => {}
            Ok(None) | Err(_) => {}
        }
    }
    assert_eq!(got, count, "live UPSERTs before resume");
}

/// Require exactly `log`, in order, before the frame that ends it: the entry at offset `n`
/// is the `n`th publish.
pub async fn expect_log(ws: &mut Ws, end: &str, log: &[(String, Value)]) {
    let mut entries = 0;
    loop {
        let frame = next(ws).await.expect("log entry");
        if frame["op"] == end {
            break;
        }
        assert_ne!(frame["op"], "ERROR", "{frame}");
        if frame["op"] == "UPSERT" {
            let (key, doc) = log
                .get(entries)
                .unwrap_or_else(|| panic!("past the end of the log: {frame}"));
            entries += 1;
            assert_eq!(frame["offset"], entries.to_string(), "{frame}");
            assert_eq!(frame["key"], *key, "{frame}");
            assert_eq!(published(&frame["data"], Some(doc)), *doc, "{frame}");
        }
    }
    assert_eq!(entries, log.len(), "entries before {end}");
}

/// `doc` without the members the broker added to what was published.
fn published(doc: &Value, expected: Option<&Value>) -> Value {
    let mut doc = doc.clone();
    if let (Some(members), Some(expected)) = (doc.as_object_mut(), expected) {
        members
            .retain(|name, _| expected.get(name).is_some() || !FILLED_IN.contains(&name.as_str()));
    }
    doc
}

fn assert_same(who: &str, rows: &Rows, expected: &Rows) {
    let wrong: Vec<String> = expected
        .iter()
        .filter(|(key, doc)| rows.get(*key) != Some(doc))
        .map(|(key, doc)| format!("{key}: expected {doc}, read {:?}", rows.get(key)))
        .chain(
            rows.keys()
                .filter(|key| !expected.contains_key(*key))
                .map(|key| format!("{key}: never published")),
        )
        .collect();
    assert!(
        wrong.is_empty(),
        "{who}: {} of {} rows differ: {:?}",
        wrong.len(),
        expected.len(),
        &wrong[..wrong.len().min(5)]
    );
}

pub async fn send(ws: &mut Ws, msg: &Value) {
    ws.send(Message::Text(msg.to_string())).await.expect("send");
}

/// The text of the next frame that is not a heartbeat; `None` once the connection closed.
pub async fn next_text(ws: &mut Ws) -> Option<String> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let msg = tokio::time::timeout_at(deadline, ws.next())
            .await
            .expect("frame within 10 s");
        match msg {
            Some(Ok(Message::Text(t))) if t.contains("\"op\":\"HEARTBEAT\"") => {}
            Some(Ok(Message::Text(t))) => return Some(t),
            Some(Ok(Message::Close(_))) | Some(Err(_)) | None => return None,
            Some(Ok(_)) => {}
        }
    }
}

pub async fn next(ws: &mut Ws) -> Option<Value> {
    let text = next_text(ws).await?;
    Some(serde_json::from_str(&text).expect("json"))
}

/// Connect and say HELLO; returns the broker's answer.
pub async fn hello(url: &str) -> (Ws, Value) {
    let (mut ws, _) = connect_async(url).await.expect("connect");
    let hello = json!({"op": "HELLO", "rid": "h", "versions": [1], "client": "lifecycle"});
    send(&mut ws, &hello).await;
    let answer = next(&mut ws).await.expect("answer to HELLO");
    (ws, answer)
}

pub async fn session(url: &str) -> Ws {
    let (ws, answer) = hello(url).await;
    assert_eq!(answer["op"], "WELCOME", "{answer}");
    ws
}

/// Publish one document; returns the broker's answer.
pub async fn publish(ws: &mut Ws, topic: &str, key: &str, doc: &Value) -> Value {
    let msg = json!({"op": "PUBLISH", "rid": "p", "topic": topic, "key": key, "data": doc});
    send(ws, &msg).await;
    next(ws).await.expect("answer to PUBLISH")
}

pub fn wait_for(timeout: Duration, what: &str, mut ok: impl FnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    while !ok() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn http(port: u16, method: &str, path: &str, body: Option<&Value>) -> Option<Value> {
    let body = body.map(Value::to_string).unwrap_or_default();
    let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).ok()?;
    let mut reply = String::new();
    stream.read_to_string(&mut reply).ok()?;
    serde_json::from_str(reply.split_once("\r\n\r\n")?.1.trim()).ok()
}
