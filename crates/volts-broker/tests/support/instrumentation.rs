//! Q22-03/04. Use the actual socket paths and an isolated journal for every arm.
use super::{BrokerConfig, BrokerRuntime};
use crate::wal_sync::{SyncRunner, WalSyncFlusher};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::{
    net::SocketAddr,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::{timeout, Instant},
};
use tokio_tungstenite::{connect_async, tungstenite::Message, MaybeTlsStream, WebSocketStream};
use tracing_subscriber::prelude::*;

type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;

struct Host {
    url: String,
    admin: SocketAddr,
    tasks: Vec<tokio::task::JoinHandle<()>>,
    _dir: tempfile::TempDir,
}

impl Drop for Host {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

async fn host(run: SyncRunner) -> Host {
    let dir = tempfile::tempdir().unwrap();
    let rt = Arc::new(
        BrokerRuntime::new(BrokerConfig {
            data_dir: Some(dir.path().to_owned()),
            ..Default::default()
        })
        .unwrap(),
    );
    let ready = Arc::new(AtomicBool::new(true));
    let state = rt.app_state(ready.clone(), None);
    let admin_state = rt.app_state(ready, None);
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/v1/ws", ws.local_addr().unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let admin = listener.local_addr().unwrap();
    rt.wal_flusher_started.store(true, Ordering::SeqCst);
    let flusher =
        WalSyncFlusher::with_runner(Duration::from_millis(1), 2, state.counters.clone(), run);
    let other = rt.clone();
    let tasks = vec![
        tokio::spawn(flusher.run(state.topics.wal_sync.clone())),
        tokio::spawn(async move { rt.run_ws_on(ws, state).await.unwrap() }),
        tokio::spawn(async move { other.run_admin_on(listener, admin_state).await.unwrap() }),
    ];
    Host {
        url,
        admin,
        tasks,
        _dir: dir,
    }
}
async fn send(ws: &mut Ws, msg: Value) {
    ws.send(Message::Text(msg.to_string())).await.unwrap();
}
async fn read(ws: &mut Ws) -> Value {
    loop {
        let frame = ws.next().await.unwrap().unwrap().into_text().unwrap();
        let v: Value = serde_json::from_str(&frame).unwrap();
        if v["op"] != "HEARTBEAT" {
            assert_ne!(v["op"], "ERROR", "{v}");
            return v;
        }
    }
}
async fn connect(host: &Host) -> Ws {
    let (mut ws, _) = connect_async(&host.url).await.unwrap();
    send(
        &mut ws,
        json!({"op":"HELLO","versions":[1],"rid":"h","capabilities":["strict_receipt"]}),
    )
    .await;
    assert_eq!(read(&mut ws).await["op"], "WELCOME");
    ws
}
async fn subscribe(ws: &mut Ws, i: usize) {
    send(
        ws,
        json!({"op":"SUBSCRIBE","topic":"peer","rid":format!("r{i}"),"sid":format!("s{i}")}),
    )
    .await;
    loop {
        let v = read(ws).await;
        if v["op"] == "SNAPSHOT_END" {
            assert_eq!(v["sid"], format!("s{i}"));
            return;
        }
    }
}
async fn publish(ws: &mut Ws, topic: &str, i: usize) {
    send(ws,json!({"op":"PUBLISH","rid":i.to_string(),"topic":topic,"key":format!("k{i}"),"data":{"qty":i},"receipt":"DURABLE"})).await;
}
async fn receipt(ws: &mut Ws, i: usize) {
    let v = read(ws).await;
    assert_eq!(v["op"], "ACK", "{v}");
    assert_eq!(v["rid"], i.to_string());
    assert_eq!(v["offset"], i.to_string());
    assert_eq!(v["level"], "APPLIED");
    assert_eq!(v["achieved"], "DURABLE");
}
async fn delivery(ws: &mut Ws, i: usize) {
    let v = read(ws).await;
    assert_eq!(v["op"], "UPSERT", "{v}");
    assert_eq!(v["offset"], i.to_string());
    assert_eq!(v["key"], format!("k{i}"));
    assert_eq!(v["data"]["qty"], i);
}

async fn scrape(admin: SocketAddr, path: &str) {
    let mut tcp = TcpStream::connect(admin).await.unwrap();
    tcp.write_all(
        format!("GET {path} HTTP/1.1\r\nHost: {admin}\r\nConnection: close\r\n\r\n").as_bytes(),
    )
    .await
    .unwrap();
    let mut response = String::new();
    tcp.read_to_string(&mut response).await.unwrap();
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert!(!response.split_once("\r\n\r\n").unwrap().1.is_empty());
}

async fn arm(hz: u32) {
    let claimed = Arc::new(tokio::sync::Notify::new());
    let started = claimed.clone();
    let first = AtomicBool::new(true);
    let (release, gate) = std::sync::mpsc::channel();
    let gate = Mutex::new(gate);
    let h = host(Arc::new(move |_, job| {
        if first.swap(false, Ordering::SeqCst) {
            started.notify_one();
            gate.lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(35))
                .unwrap();
        }
        job.run()
    }))
    .await;
    let mut stuck = connect(&h).await;
    let mut writer = connect(&h).await;
    let mut reader = connect(&h).await;
    subscribe(&mut reader, 0).await;
    publish(&mut stuck, "orders", 1).await;
    claimed.notified().await;
    let start = Instant::now();
    let workload = async {
        let mut acks = Vec::new();
        let mut reads = Vec::new();
        for i in 1..=100 {
            tokio::time::sleep_until(start + Duration::from_millis((i - 1) * 10)).await;
            let sent = Instant::now();
            publish(&mut writer, "peer", i as usize).await;
            let (ack, delivery) = tokio::join!(
                async {
                    receipt(&mut writer, i as usize).await;
                    sent.elapsed().as_micros()
                },
                async {
                    delivery(&mut reader, i as usize).await;
                    sent.elapsed().as_micros()
                }
            );
            acks.push(ack);
            reads.push(delivery);
        }
        acks.sort_unstable();
        reads.sort_unstable();
        (acks[98], reads[98])
    };
    let scrapes = async {
        let mut max_drift = Duration::ZERO;
        for i in 0..hz {
            let due = start + Duration::from_secs(1) * i / hz;
            tokio::time::sleep_until(due).await;
            max_drift = max_drift.max(due.elapsed());
            tokio::join!(
                scrape(h.admin, "/metrics"),
                scrape(h.admin, "/admin/v1/stats?topic=orders")
            );
        }
        max_drift
    };
    let ((ack, reader), drift) = tokio::join!(workload, scrapes);
    eprintln!(
        "{}",
        json!({"targetHz":hz,"scrapePairs":hz,"maxScrapeDriftUs":drift.as_micros(),"publisherP99us":ack,"readerP99us":reader,"elapsedUs":start.elapsed().as_micros()})
    );
    release.send(()).unwrap();
    receipt(&mut stuck, 1).await;
}

#[tokio::test]
#[ignore = "Q22 nightly"]
async fn q22_03_scrape_during_sync() {
    for hz in [0, 1, 10, 100] {
        timeout(Duration::from_secs(30), arm(hz)).await.unwrap();
    }
}

struct Bounded {
    sink: std::sync::mpsc::SyncSender<()>,
    dropped: Arc<std::sync::atomic::AtomicUsize>,
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Bounded {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        let metadata = event.metadata();
        if metadata.target() == "volts_broker::server" && metadata.fields().field("sid").is_some() {
            match self.sink.try_send(()) {
                Ok(()) => (),
                Err(std::sync::mpsc::TrySendError::Full(())) => {
                    self.dropped.fetch_add(1, Ordering::SeqCst);
                }
                Err(e) => panic!("{e}"),
            }
        }
    }
}

async fn traffic() {
    let h = host(Arc::new(|_, job| job.run())).await;
    let mut writer = connect(&h).await;
    let mut reader = connect(&h).await;
    subscribe(&mut reader, 0).await;
    for i in 1..=16 {
        let mut temporary = connect(&h).await;
        tokio::join!(
            subscribe(&mut temporary, i),
            publish(&mut writer, "peer", i)
        );
        receipt(&mut writer, i).await;
        delivery(&mut reader, i).await;
    }
}

#[tokio::test]
#[ignore = "Q22 nightly"]
async fn q22_04_trace_overflow() {
    timeout(Duration::from_secs(30), traffic()).await.unwrap();
    let (sink, rx) = std::sync::mpsc::sync_channel(1);
    let dropped = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let subscriber = tracing_subscriber::registry().with(Bounded {
        sink,
        dropped: dropped.clone(),
    });
    let _guard = tracing::subscriber::set_default(subscriber);
    timeout(Duration::from_secs(30), traffic()).await.unwrap();
    let retained = rx.try_iter().count();
    let lost = dropped.load(Ordering::SeqCst);
    eprintln!("retained {retained}, dropped {lost}, durable receipts 16, deliveries 16");
    assert_eq!((retained, lost), (1, 16));
}
