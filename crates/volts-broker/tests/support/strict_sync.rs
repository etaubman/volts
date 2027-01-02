use super::{BrokerConfig, BrokerRuntime};
use crate::{
    durable_lane::DurableLane,
    wal_sync::{SyncRunner, WalSyncFlusher},
};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::{
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::time::timeout;
use tokio_tungstenite::{connect_async, tungstenite::Message, MaybeTlsStream, WebSocketStream};

type Client = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;
const LIMIT: Duration = Duration::from_secs(10);

async fn serve(dir: &tempfile::TempDir, run: SyncRunner) -> (String, Arc<DurableLane>) {
    let mut config = BrokerConfig {
        data_dir: Some(dir.path().into()),
        ..Default::default()
    };
    config.memory.wal_group_commit_bytes = 4096;
    let broker = BrokerRuntime::new(config).unwrap();
    let state = broker.app_state(Arc::new(AtomicBool::new(true)), None);
    let lane = state.engine.read().await.durable_lane().unwrap().clone();
    broker.wal_flusher_started.store(true, Ordering::SeqCst);
    let flusher =
        WalSyncFlusher::with_runner(Duration::from_millis(1), 2, state.counters.clone(), run);
    tokio::spawn(flusher.run(state.topics.wal_sync.clone()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/v1/ws", listener.local_addr().unwrap());
    tokio::spawn(async move { broker.run_ws_on(listener, state).await.unwrap() });
    (url, lane)
}

async fn send(ws: &mut Client, msg: Value) {
    ws.send(Message::Text(msg.to_string())).await.unwrap()
}
async fn reply(ws: &mut Client, rid: &str) -> Value {
    timeout(LIMIT, async {
        loop {
            let frame = ws.next().await.unwrap().unwrap().into_text().unwrap();
            let msg: Value = serde_json::from_str(&frame).unwrap();
            if msg["op"] != "HEARTBEAT" {
                assert_eq!(msg["rid"], rid, "{msg}");
                eprintln!("{msg}");
                return msg;
            }
        }
    })
    .await
    .unwrap()
}
async fn session(url: &str) -> Client {
    let (mut ws, _) = connect_async(url).await.unwrap();
    send(&mut ws,json!({"op":"HELLO","versions":[1],"rid":"h","capabilities":["dx_extensions_v1","strict_receipt"]})).await;
    let hello = reply(&mut ws, "h").await;
    assert_eq!(hello["extensions"]["strict_receipt"]["floor"], "DURABLE");
    assert_eq!(hello["generation"], "g1");
    ws
}
async fn publish(ws: &mut Client, topic: &str, seq: u64, size: usize) {
    send(
        ws,
        json!({"op":"PUBLISH","topic":topic,"key":format!("key-{seq}"),"rid":seq.to_string(),
 "producerId":format!("observer-{topic}"),"producerSeq":seq.to_string(),"receipt":"DURABLE",
 "data":{"topic":topic,"seq":seq,"pad":"x".repeat(size)}}),
    )
    .await
}
async fn ack(ws: &mut Client, seq: u64) {
    let msg = reply(ws, &seq.to_string()).await;
    assert_eq!(msg["op"], "ACK", "{msg}");
    assert_eq!(msg["level"], "APPLIED");
    assert_eq!(msg["achieved"], "DURABLE");
    assert_eq!(msg["offset"], seq.to_string());
}

#[tokio::test]
#[ignore = "nightly Q02"]
async fn q02_09_backstop_during_sync() {
    let dir = tempfile::tempdir().unwrap();
    let claimed = Arc::new(tokio::sync::Notify::new());
    let started = claimed.clone();
    let (release, gate) = std::sync::mpsc::channel::<()>();
    let gate = Mutex::new(gate);
    let (url, lane) = serve(
        &dir,
        Arc::new(move |_, job| {
            if job.through == 1 {
                started.notify_one();
                gate.lock()
                    .unwrap()
                    .recv_timeout(LIMIT)
                    .expect("release first sync");
            }
            job.run()
        }),
    )
    .await;
    let mut ws = session(&url).await;
    publish(&mut ws, "orders", 1, 16).await;
    timeout(LIMIT, claimed.notified()).await.unwrap();
    let mut last = [0; 4];
    let mut observe = || {
        let s = lane.wal_sync_stats();
        let now = [
            s.appended_through,
            s.written_through,
            s.submitted_through,
            s.synced_through,
        ];
        assert!(
            last.iter().zip(&now).all(|(a, b)| a <= b),
            "{last:?} -> {now:?}"
        );
        assert!(now.windows(2).all(|p| p[0] >= p[1]), "{now:?}");
        last = now;
        s
    };
    assert_eq!(observe().submitted_through, 1);
    // The write that crosses the backstop must wait for sync room before
    // it can register demand. Register an independent second demand first.
    publish(&mut ws, "orders", 2, 16).await;
    timeout(LIMIT, async {
        while crate::strict_receipt::observed_demand() != 2 {
            observe();
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    publish(&mut ws, "orders", 3, 20 * 1024).await;
    timeout(LIMIT, async {
        while observe().written_through != 3 || !lane.partition.lock().unwrap().wal_sync_behind() {
            observe();
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let stuck = observe();
    assert!(stuck.in_flight);
    assert_eq!(
        (
            stuck.appended_through,
            stuck.written_through,
            stuck.submitted_through,
            stuck.synced_through
        ),
        (3, 3, 1, 0)
    );
    release.send(()).unwrap();
    ack(&mut ws, 1).await;
    observe();
    ack(&mut ws, 2).await;
    assert!(observe().synced_through >= 2);
    ack(&mut ws, 3).await;
    assert_eq!(observe().synced_through, 3);
    publish(&mut ws, "orders", 4, 16).await;
    ack(&mut ws, 4).await;
    assert_eq!(observe().synced_through, 4);
}

#[tokio::test]
#[ignore = "nightly Q02"]
async fn q02_10_fence_keeps_last_safe_receipt() {
    let dir = tempfile::tempdir().unwrap();
    let bad = dir.path().join("partition");
    let attempts = Arc::new(AtomicUsize::new(0));
    let seen = attempts.clone();
    let (url, lane) = serve(
        &dir,
        Arc::new(move |lane, job| {
            if lane.partition_dir == bad && job.through == 2 {
                seen.fetch_add(1, Ordering::SeqCst);
                return Err(std::io::Error::other("injected EIO"));
            }
            job.run()
        }),
    )
    .await;
    let mut ws = session(&url).await;
    let mut peer = session(&url).await;
    publish(&mut ws, "orders", 1, 16).await;
    ack(&mut ws, 1).await;
    publish(&mut peer, "peer", 1, 16).await;
    ack(&mut peer, 1).await;
    publish(&mut ws, "orders", 2, 16).await;
    timeout(LIMIT, async {
        while lane.wal_sync_stats().fenced.is_none() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("fenced after EIO");
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    publish(&mut peer, "peer", 2, 16).await;
    ack(&mut peer, 2).await;
    // Expire only the pending receipt after the fence has been observed.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(31)).await;
    tokio::time::resume();
    let unknown = reply(&mut ws, "2").await;
    assert_eq!(unknown["op"], "ERROR");
    assert_eq!(unknown["code"], "OUTCOME_UNKNOWN");
    assert_ne!(unknown["achieved"], "DURABLE");
    publish(&mut ws, "orders", 3, 16).await;
    let refused = reply(&mut ws, "3").await;
    assert_eq!(refused["op"], "ERROR");
    assert_eq!(refused["code"], "CORRUPT_LOG");
    assert_eq!(lane.wal_sync_stats().synced_through, 1);
}
