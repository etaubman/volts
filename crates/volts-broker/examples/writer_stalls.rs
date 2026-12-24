//! How long a steady writer waits for its acknowledgments while the same topic serves expensive
//! readers. It starts the given broker, so two builds can be compared:
//!
//! ```bash
//! cargo run --release -p volts-broker --example writer_stalls -- target/release/volts-broker
//! ```
//!
//! Waits run from the moment a write was due, so writes held up behind a stall count in full.

use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures_util::{SinkExt, Stream, StreamExt};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::{Error, Message};
use tokio_tungstenite::{connect_async, MaybeTlsStream, WebSocketStream};

const KEYS: usize = 100_000;
const WRITE_EVERY: Duration = Duration::from_millis(1);
/// How long the writer runs on its own before and after each reader.
const QUIET: Duration = Duration::from_millis(500);
/// Unanswered writes allowed while the topic is filled.
const LOAD_WINDOW: usize = 256;

type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;

struct Broker(Child);

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn doc(i: usize) -> Value {
    json!({"symbol": format!("S{}", i % 1000), "account": if i < 8192 { "A" } else { "B" },
        "desk": format!("D{}", i % 50), "currency": "USD", "quantity": i % 100,
        "status": "WORKING", "region": "EMEA"})
}

fn write_frame(rid: usize, key: usize) -> Message {
    Message::Text(
        json!({"op": "PUBLISH", "rid": rid.to_string(), "topic": "orders",
            "key": format!("K{key:06}"), "data": doc(key)})
        .to_string(),
    )
}

/// The next frame that is not a heartbeat.
async fn recv<S>(ws: &mut S) -> Value
where
    S: Stream<Item = Result<Message, Error>> + Unpin,
{
    loop {
        if let Message::Text(t) = ws.next().await.expect("open").expect("frame") {
            let frame: Value = serde_json::from_str(&t).unwrap();
            if frame["op"] != "HEARTBEAT" {
                return frame;
            }
        }
    }
}

async fn hello(addr: &str) -> Ws {
    let mut ws = loop {
        match connect_async(format!("ws://{addr}/v1/ws")).await {
            Ok((ws, _)) => break ws,
            Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
        }
    };
    let hello = json!({"op": "HELLO", "rid": "h", "versions": [1]});
    ws.send(Message::Text(hello.to_string())).await.unwrap();
    let welcome = recv(&mut ws).await;
    assert_eq!(welcome["op"], "WELCOME", "{welcome}");
    ws
}

/// Subscribe, read until the snapshot has ended and return its row count.
async fn subscribe(addr: &str, sid: &str, filter: Option<&str>) -> usize {
    let mut ws = hello(addr).await;
    let mut request = json!({"op": "SUBSCRIBE", "rid": "s", "sid": sid, "topic": "orders"});
    if let Some(filter) = filter {
        request["where"] = json!(filter);
    }
    ws.send(Message::Text(request.to_string())).await.unwrap();
    let mut rows = 0;
    loop {
        let frame = recv(&mut ws).await;
        assert_ne!(frame["op"], "ERROR", "{sid}: {frame}");
        rows += frame["rows"].as_array().map_or(0, Vec::len);
        if frame["op"] == "SNAPSHOT_END" {
            return rows;
        }
    }
}

async fn http(addr: &str, method: &str, path: &str, body: &str) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let request = format!(
        "{method} {path} HTTP/1.1\r\nhost: broker\r\ncontent-type: application/json\r\n\
         content-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut answer = Vec::new();
    stream.read_to_end(&mut answer).await.unwrap();
    let status = String::from_utf8_lossy(&answer[..answer.len().min(200)]).into_owned();
    assert!(status.starts_with("HTTP/1.1 200"), "{path}: {status}");
}

async fn load(addr: &str) {
    let mut ws = hello(addr).await;
    let mut acked = 0;
    for i in 0..KEYS {
        ws.send(write_frame(i, i)).await.unwrap();
        while i + 1 - acked >= LOAD_WINDOW || (i + 1 == KEYS && acked < KEYS) {
            let ack = recv(&mut ws).await;
            assert_eq!(ack["op"], "ACK", "{ack}");
            acked += 1;
        }
    }
}

type Waits = Arc<Mutex<Vec<(Instant, Duration)>>>;

/// Write on a fixed schedule whatever the answers do, and record each write's wait. A write
/// replaces a document with an equal one, so what readers match stays the same.
async fn steady_writer(addr: String, waits: Waits) {
    let (mut tx, mut rx) = hello(&addr).await.split();
    let started = Instant::now();
    let due = move |i: usize| started + WRITE_EVERY * i as u32;
    tokio::spawn(async move {
        for i in 0.. {
            tokio::time::sleep_until(due(i).into()).await;
            if tx.send(write_frame(i, i * 7919 % KEYS)).await.is_err() {
                return;
            }
        }
    });
    loop {
        let ack = recv(&mut rx).await;
        assert_eq!(ack["op"], "ACK", "{ack}");
        let at = due(ack["rid"].as_str().unwrap().parse().unwrap());
        waits.lock().unwrap().push((at, at.elapsed()));
    }
}

#[tokio::main]
async fn main() {
    let broker = std::env::args().nth(1).expect("path of a volts-broker");
    let port = || {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().to_string()
    };
    let (ws, admin) = (port(), port());
    let _broker = Broker(
        Command::new(broker)
            .args(["--ws-bind", &ws, "--admin-bind", &admin])
            .args(["--memory-profile", "desktop-8g"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("start the broker"),
    );
    load(&ws).await;
    let waits = Waits::default();
    let writer = tokio::spawn(steady_writer(ws.clone(), waits.clone()));

    println!("reader,reader_ms,writes,writer_p99_ms,writer_max_ms");
    for reader in [
        "none",
        "first filter on symbol (100 rows)",
        "same filter a second time",
        "same filter a third time",
        "first filter on account (8192 rows)",
        "whole topic",
        "first grouped view",
        "SQL LIMIT 10",
        "SQL EXPLAIN",
        "metrics scrape",
    ] {
        tokio::time::sleep(QUIET).await;
        let from = Instant::now();
        let sql = |sql: &str, explain: bool| {
            json!({"sql": sql, "explain": explain, "topic": "orders"}).to_string()
        };
        match reader {
            "none" => tokio::time::sleep(QUIET).await,
            "first filter on symbol (100 rows)"
            | "same filter a second time"
            | "same filter a third time" => {
                assert_eq!(subscribe(&ws, "s", Some("/symbol = 'S1'")).await, 100)
            }
            "first filter on account (8192 rows)" => {
                assert_eq!(subscribe(&ws, "s", Some("/account = 'A'")).await, 8192)
            }
            "whole topic" => assert_eq!(subscribe(&ws, "s", None).await, KEYS),
            "first grouped view" => assert_eq!(subscribe(&ws, "view:grouped", None).await, 50),
            "SQL LIMIT 10" => {
                let q = sql("SELECT * FROM orders WHERE region = 'EMEA' LIMIT 10", false);
                http(&admin, "POST", "/admin/v1/sql", &q).await
            }
            "SQL EXPLAIN" => {
                let q = sql("SELECT * FROM orders WHERE region = 'EMEA'", true);
                http(&admin, "POST", "/admin/v1/sql", &q).await
            }
            _ => http(&admin, "GET", "/metrics", "").await,
        }
        let until = Instant::now();
        tokio::time::sleep(QUIET).await;
        let mut during: Vec<Duration> = waits
            .lock()
            .unwrap()
            .iter()
            .filter(|(due, wait)| *due + *wait >= from && *due <= until)
            .map(|(_, wait)| *wait)
            .collect();
        during.sort_unstable();
        let ms = |d: Duration| d.as_secs_f64() * 1e3;
        let p99 = during.get((during.len().max(1) - 1) * 99 / 100);
        println!(
            "{reader},{:.2},{},{:.2},{:.2}",
            ms(until - from),
            during.len(),
            p99.copied().map_or(f64::NAN, ms),
            during.last().copied().map_or(f64::NAN, ms),
        );
    }
    writer.abort();
    let _ = writer.await;
}
