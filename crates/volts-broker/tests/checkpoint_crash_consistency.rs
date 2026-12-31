//! Checkpoint-replacement crash consistency across real broker processes.
//!
//! A durable broker takes keyed churn (upserts and deletes) while checkpoints replace each
//! other and compaction deletes WAL segments behind them. It is SIGKILLed with checkpoints
//! failing at each storage failpoint (temp file written, before the rename, after the
//! rename), and later with its newest checkpoint corrupted. After every restart, every
//! recovered key and document must equal both the publisher's own record of what was
//! acknowledged and what a live subscriber held at the moment of the crash.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio_tungstenite::{connect_async, tungstenite::Message};

#[path = "support/ports.rs"]
mod ports;

type Ws =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

fn ws_port() -> u16 {
    ports::port(37521)
}

fn admin_port() -> u16 {
    ports::port(37621)
}

const KEYS: u64 = 300;
const OPS_PER_ROUND: u64 = 600;
/// Match the broker session's [`volts_broker::server::MAX_PUBLISH_RUN`]: the publisher must
/// read ACKs before pipelining more publishes, otherwise a commit awaiting checkpoint I/O can
/// hold the session off the socket longer than [`FRAME_WAIT`].
const PIPELINE_BATCH: usize = 64;
/// Longest a test waits for one frame; heartbeats do not extend it. Recovery snapshots
/// on a loaded CI host can be slow to start streaming after a process restart.
const FRAME_WAIT: Duration = Duration::from_secs(30);
/// Longest the subscriber may take to reach the publisher's last acknowledged offset.
const CATCH_UP: Duration = Duration::from_secs(30);

struct Broker(Child);

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn spawn(data_dir: &Path, failpoint: Option<&str>) -> Broker {
    let mut cmd = Command::new(PathBuf::from(env!("CARGO_BIN_EXE_volts-broker")));
    cmd.arg("--ws-bind")
        .arg(format!("127.0.0.1:{}", ws_port()))
        .arg("--admin-bind")
        .arg(format!("127.0.0.1:{}", admin_port()))
        .arg("--data-dir")
        .arg(data_dir)
        .env("VOLTS_CHECKPOINT_INTERVAL_SECS", "1")
        .env("VOLTS_CHECKPOINT_RETAIN", "2")
        .env("VOLTS_WAL_SEGMENT_BYTES", "4096")
        .env("VOLTS_WAL_RETAIN_ENTRIES", "50")
        .env_remove("VOLTS_FAILPOINT")
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    if let Some(fp) = failpoint {
        cmd.env("VOLTS_FAILPOINT", fp);
    }
    let broker = Broker(cmd.spawn().expect("spawn broker"));
    let deadline = Instant::now() + Duration::from_secs(10);
    while stats().is_none() {
        assert!(Instant::now() < deadline, "broker did not start");
        std::thread::sleep(Duration::from_millis(50));
    }
    let ws_deadline = Instant::now() + Duration::from_secs(10);
    while TcpStream::connect(format!("127.0.0.1:{}", ws_port())).is_err() {
        assert!(Instant::now() < ws_deadline, "ws listener did not open");
        std::thread::sleep(Duration::from_millis(50));
    }
    broker
}

fn stats() -> Option<Value> {
    let mut stream = TcpStream::connect(format!("127.0.0.1:{}", admin_port())).ok()?;
    stream
        .write_all(
            b"GET /admin/v1/stats?topic=orders HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .ok()?;
    let mut buf = String::new();
    stream.read_to_string(&mut buf).ok()?;
    serde_json::from_str(buf.split("\r\n\r\n").nth(1)?.trim()).ok()
}

fn committed() -> u64 {
    stats().unwrap()["topics"][0]["committedOffset"]
        .as_u64()
        .unwrap()
}

fn checkpoints(data_dir: &Path) -> Vec<(u64, PathBuf)> {
    let mut found: Vec<(u64, PathBuf)> = std::fs::read_dir(data_dir.join("partition"))
        .map(|dir| {
            dir.flatten()
                .filter_map(|e| {
                    let name = e.file_name().to_string_lossy().into_owned();
                    let cut = name
                        .strip_prefix("checkpoint-")?
                        .strip_suffix(".snap")?
                        .parse()
                        .ok()?;
                    Some((cut, e.path()))
                })
                .collect()
        })
        .unwrap_or_default();
    found.sort();
    found
}

async fn session() -> Ws {
    let (mut ws, _) = connect_async(format!("ws://127.0.0.1:{}/v1/ws", ws_port()))
        .await
        .expect("connect");
    let hello = json!({"op":"HELLO","rid":"h","versions":[1]});
    ws.send(Message::Text(hello.to_string())).await.unwrap();
    let welcome = next(&mut ws).await.expect("WELCOME");
    assert_eq!(welcome["op"], "WELCOME", "{welcome}");
    ws
}

/// Next non-heartbeat frame within [`FRAME_WAIT`]; `None` on timeout or close.
async fn next(ws: &mut Ws) -> Option<Value> {
    let deadline = tokio::time::Instant::now() + FRAME_WAIT;
    loop {
        match tokio::time::timeout_at(deadline, ws.next()).await {
            Ok(Some(Ok(Message::Text(t)))) => {
                let v: Value = serde_json::from_str(&t).unwrap();
                if v["op"] != "HEARTBEAT" {
                    return Some(v);
                }
            }
            Ok(Some(Ok(_))) => {}
            _ => return None,
        }
    }
}

/// A subscriber's picture of the topic: snapshot rows, then live changes.
#[derive(Default)]
struct View {
    docs: BTreeMap<String, Value>,
    offset: u64,
}

impl View {
    /// Apply one frame; `true` at `SNAPSHOT_END`.
    fn apply(&mut self, f: &Value) -> bool {
        let offset = |f: &Value| f["offset"].as_str().and_then(|o| o.parse().ok());
        match f["op"].as_str() {
            Some("ROWS") => {
                for row in f["rows"].as_array().unwrap() {
                    let key = row["key"].as_str().unwrap().to_string();
                    self.docs.insert(key, row["data"].clone());
                }
            }
            Some("SNAPSHOT_END") => {
                self.offset = f["cut"]["0"].as_str().unwrap().parse().unwrap();
                return true;
            }
            Some("UPSERT") => {
                self.docs
                    .insert(f["key"].as_str().unwrap().into(), f["data"].clone());
                self.offset = offset(f).unwrap_or(self.offset);
            }
            Some("REMOVE") => {
                self.docs.remove(f["key"].as_str().unwrap());
                self.offset = offset(f).unwrap_or(self.offset);
            }
            _ => {}
        }
        false
    }
}

async fn subscribe() -> (Ws, View) {
    let mut ws = session().await;
    // The backlog covers a whole run of rounds, so a reader that falls behind for a moment
    // loses nothing.
    let sub = json!({"op":"SUBSCRIBE","rid":"s","sid":"view","topic":"orders",
                     "slowClient":{"policy":"drop_newest","backlog":16_384}});
    ws.send(Message::Text(sub.to_string())).await.unwrap();
    let mut view = View::default();
    loop {
        let f = next(&mut ws)
            .await
            .expect("snapshot frame (timeout waiting for subscribe snapshot; see FRAME_WAIT)");
        if view.apply(&f) {
            return (ws, view);
        }
    }
}

/// What the publisher itself knows was acknowledged: key → `(round, i)` of its last write.
#[derive(Default)]
struct Model {
    rows: BTreeMap<String, (u64, u64)>,
    offset: u64,
}

/// One round of churn, pipelined in batches. Every write carries the same field set, so
/// each upsert replaces the document.
async fn churn(ws: &mut Ws, model: &mut Model, round: u64) {
    for batch in (0..OPS_PER_ROUND)
        .collect::<Vec<_>>()
        .chunks(PIPELINE_BATCH)
    {
        let mut sent = Vec::new();
        for &i in batch {
            let key = format!("K{:04}", (i * 7_919 + round * 131) % KEYS);
            let delete = (i + round) % 9 == 0;
            let frame = if delete {
                json!({"op":"PUBLISH","rid":format!("{round}-{i}"),"topic":"orders","key":key,
                       "delete":true})
            } else {
                json!({"op":"PUBLISH","rid":format!("{round}-{i}"),"topic":"orders","key":key,
                       "data":{"desk":"rates","round":round,"i":i,"pad":"x".repeat((i % 40) as usize)}})
            };
            ws.send(Message::Text(frame.to_string())).await.unwrap();
            sent.push((key, delete, i));
        }
        for (key, delete, i) in sent {
            let ack = next(ws).await.expect("ACK");
            assert_eq!(ack["op"], "ACK", "{ack}");
            assert_eq!(ack["rid"], format!("{round}-{i}"));
            if ack["level"] == "APPLIED" {
                model.offset = ack["offset"].as_str().unwrap().parse().unwrap();
                if delete {
                    model.rows.remove(&key);
                } else {
                    model.rows.insert(key, (round, i));
                }
            } else {
                assert!(delete && !model.rows.contains_key(&key), "{ack}");
            }
        }
    }
}

/// Run `rounds` of churn with a checkpoint interval between rounds, keep a live subscriber
/// in step (drained concurrently), and return the subscriber's view at the end.
async fn run_rounds(model: &mut Model, rounds: std::ops::Range<u64>) -> View {
    let (mut sub, view) = subscribe().await;
    let view = Arc::new(Mutex::new(view));
    let reader = {
        let view = view.clone();
        tokio::spawn(async move {
            // Only heartbeats arrive between rounds, so wait for frames without a deadline
            // here; the catch-up below bounds the whole run.
            while let Some(msg) = sub.next().await {
                match msg {
                    Ok(Message::Text(t)) => {
                        let f: Value = serde_json::from_str(&t).unwrap();
                        view.lock().unwrap().apply(&f);
                    }
                    Ok(_) => {}
                    Err(_) => break,
                }
            }
        })
    };
    let mut publisher = session().await;
    for round in rounds {
        churn(&mut publisher, model, round).await;
        tokio::time::sleep(Duration::from_millis(1_100)).await;
    }
    let deadline = Instant::now() + CATCH_UP;
    loop {
        let at = view.lock().unwrap().offset;
        if at >= model.offset {
            break;
        }
        if Instant::now() > deadline || reader.is_finished() {
            reader.abort();
            let counters = stats()
                .map(|s| s["counters"].to_string())
                .unwrap_or_default();
            panic!(
                "subscriber stuck at offset {at} of {} after {CATCH_UP:?}; broker counters: {counters}",
                model.offset
            );
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    reader.abort();
    let _ = reader.await;
    Arc::try_unwrap(view)
        .ok()
        .expect("reader stopped")
        .into_inner()
        .unwrap()
}

fn assert_recovered(case: &str, model: &Model, before_crash: &View, recovered: &View) {
    assert_eq!(
        recovered.offset, model.offset,
        "{case}: recovered head equals the last acknowledged offset"
    );
    assert_eq!(
        recovered.docs.keys().collect::<Vec<_>>(),
        model.rows.keys().collect::<Vec<_>>(),
        "{case}: recovered key set"
    );
    for (key, (round, i)) in &model.rows {
        let doc = &recovered.docs[key];
        assert_eq!(
            (doc["round"].as_u64(), doc["i"].as_u64()),
            (Some(*round), Some(*i)),
            "{case}: {key} recovered its last acknowledged write: {doc}"
        );
    }
    assert!(
        recovered.docs == before_crash.docs,
        "{case}: every recovered document equals the subscriber's view before the crash"
    );
}

#[test]
fn checkpoint_replacement_survives_crashes_at_every_checkpoint_failpoint() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    for failpoint in [
        None,
        Some("after_checkpoint"),
        Some("before_checkpoint_rename"),
        Some("after_checkpoint_rename"),
    ] {
        let case = failpoint.unwrap_or("no failpoint");
        let dir = TempDir::new().unwrap();
        let mut model = Model::default();

        // Checkpoints fail at `failpoint` while churn continues; then SIGKILL.
        let broker = spawn(dir.path(), failpoint);
        let before_crash = rt.block_on(run_rounds(&mut model, 0..3));
        assert_eq!(committed(), model.offset);
        drop(broker);
        let left: Vec<u64> = checkpoints(dir.path()).iter().map(|c| c.0).collect();
        match failpoint {
            Some("after_checkpoint" | "before_checkpoint_rename") => {
                assert!(
                    left.is_empty(),
                    "{case}: no checkpoint was installed: {left:?}"
                )
            }
            _ => assert!(!left.is_empty(), "{case}: checkpoints were installed"),
        }

        let broker = spawn(dir.path(), None);
        let recovered = rt.block_on(async { subscribe().await.1 });
        assert_recovered(case, &model, &before_crash, &recovered);

        // Clean checkpoints replace each other and compact the WAL; then SIGKILL and damage
        // the newest checkpoint, so recovery must fall back to the older one plus the WAL.
        let before_crash = rt.block_on(run_rounds(&mut model, 3..6));
        drop(broker);
        let installed = checkpoints(dir.path());
        assert!(
            installed.len() >= 2,
            "{case}: checkpoints replaced each other: {installed:?}"
        );
        let (newest_cut, newest) = installed.last().unwrap().clone();
        let bytes = std::fs::read(&newest).unwrap();
        std::fs::write(&newest, &bytes[..bytes.len() / 2]).unwrap();

        let broker = spawn(dir.path(), None);
        let status = stats().unwrap()["topics"][0].clone();
        let recovered = rt.block_on(async { subscribe().await.1 });
        assert_recovered(
            &format!("{case}, newest checkpoint {newest_cut} torn"),
            &model,
            &before_crash,
            &recovered,
        );
        assert!(
            status.to_string().contains("restored_older_checkpoint"),
            "{case}: recovered from the older checkpoint: {status}"
        );
        drop(broker);
    }
}
