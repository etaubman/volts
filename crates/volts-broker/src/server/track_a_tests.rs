//! In-process socket checks with test-only width selection on the current thread.
use super::*;
use std::cell::Cell;
use tokio::net::TcpListener;
use tokio_tungstenite::{connect_async, tungstenite::Message};

thread_local! {
    pub(super) static WIDTH: Cell<usize> = const { Cell::new(crate::publish_stage::MAX_DISPATCH_LANES) };
    pub(super) static SINGLETONS: Cell<bool> = const { Cell::new(false) };
}

type Runs = Vec<(Arc<str>, Vec<u64>)>;
pub(super) fn grouping(
    runs: Runs,
    mut counts: crate::publish_stage::GatherCounters,
) -> (Runs, crate::publish_stage::GatherCounters) {
    if !SINGLETONS.get() {
        return (runs, counts);
    }
    let mut singles: Runs = runs
        .into_iter()
        .flat_map(|(topic, ordinals)| {
            ordinals
                .into_iter()
                .map(move |ord| (topic.clone(), vec![ord]))
        })
        .collect();
    singles.sort_unstable_by_key(|(_, ords)| ords[0]);
    counts.owner_runs = counts.ready_items;
    counts.same_topic_repeats = 0;
    (singles, counts)
}

type Client =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn client(state: AppState, strict: bool) -> Client {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, ws_router(state)).await.unwrap() });
    let (mut ws, _) = connect_async(format!("ws://{addr}/v1/ws")).await.unwrap();
    let mut caps = vec!["dx_extensions_v1", "dx_multi_topic_publish_v1"];
    if strict {
        caps.push("strict_receipt");
    }
    send(
        &mut ws,
        json!({"op":"HELLO","rid":"h","versions":[1],"capabilities":caps}),
    )
    .await;
    let welcome = recv(&mut ws).await;
    assert_eq!(
        welcome["extensions"]["dx_multi_topic_publish_v1"]["version"],
        1
    );
    ws
}

async fn send(ws: &mut Client, v: Value) {
    ws.send(Message::Text(v.to_string())).await.unwrap();
}

async fn recv(ws: &mut Client) -> Value {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let frame = ws.next().await.unwrap().unwrap().into_text().unwrap();
            let msg: Value = serde_json::from_str(&frame).unwrap();
            if msg["op"] != "HEARTBEAT" {
                return msg;
            }
        }
    })
    .await
    .unwrap()
}

fn config() -> BrokerConfig {
    BrokerConfig {
        desk_performance: crate::desk_performance::DeskPerformanceConfig {
            multi_topic_publish: true,
            ..Default::default()
        },
        ..Default::default()
    }
}

#[tokio::test]
async fn width_and_grouping_preserve_ordinals_and_make_progress_around_stalls() {
    for shape in ["single", "alternating", "skew", "stalled"] {
        for (width, grouped) in [(0, false)].into_iter().chain(
            [1, 2, 4, 8, 16]
                .into_iter()
                .flat_map(|w| [(w, false), (w, true)]),
        ) {
            WIDTH.set(width.max(1));
            SINGLETONS.set(!grouped);
            let rt = BrokerRuntime::new(config()).unwrap();
            let state = rt.app_state(Arc::new(AtomicBool::new(true)), None);
            let mut ws = client(state.clone(), false).await;
            let hold = if shape == "stalled" {
                Some(
                    state
                        .topics
                        .engine_for(Some("t0"))
                        .await
                        .unwrap()
                        .write_owned()
                        .await,
                )
            } else {
                None
            };
            let mut offsets = [0; 17];
            let mut wanted = Vec::new();
            for n in 0..128 {
                let topic = match shape {
                    "single" => 0,
                    "skew" if n % 10 != 0 => 0,
                    _ => n % 17,
                };
                offsets[topic] += 1;
                wanted.push(offsets[topic].to_string());
                let mut frame = json!({"op":"PUBLISH","rid":n.to_string(),"topic":format!("t{topic}"),"key":"k","data":{"qty":n}});
                if width != 0 {
                    frame["independentTopics"] = json!(true);
                }
                send(&mut ws, frame).await;
            }
            if hold.is_some() {
                let last = state.topics.engine_for(Some("t16")).await.unwrap();
                if width > 1 {
                    tokio::time::timeout(Duration::from_secs(3), async {
                        while last.read().await.committed_offset() < offsets[16] {
                            tokio::task::yield_now().await;
                        }
                    })
                    .await
                    .expect("a busy first topic must not starve the last");
                }
                assert!(
                    tokio::time::timeout(Duration::from_millis(10), recv(&mut ws))
                        .await
                        .is_err()
                );
                if width <= 1 {
                    assert_eq!(last.read().await.committed_offset(), 0);
                }
            }
            drop(hold);
            for (n, expected) in wanted.into_iter().enumerate() {
                let msg = recv(&mut ws).await;
                assert_eq!(msg["rid"], n.to_string());
                assert_eq!(msg["offset"], expected);
                assert_eq!(msg["level"], "APPLIED");
            }
            let stats = state.publish_gather.snapshot();
            assert_eq!(stats["readyItems"], if width == 0 { 0 } else { 128 });
            println!("{shape} width={width} grouped={grouped} {stats}");
            rt.mark_shutting_down();
        }
    }
}

#[tokio::test]
async fn strict_sync_failure_leaves_an_unknown_gap_before_a_failed_write() {
    let dir = tempfile::tempdir().unwrap();
    let rt = BrokerRuntime::new(BrokerConfig {
        data_dir: Some(dir.path().to_path_buf()),
        ..config()
    })
    .unwrap();
    let state = rt.app_state(Arc::new(AtomicBool::new(true)), None);
    // Serve only the socket. The test drives the existing flusher explicitly.
    let mut ws = client(state.clone(), true).await;
    let eng = state.topics.engine_for(Some("delayed")).await.unwrap();
    let lane = eng.read().await.durable_lane().unwrap().clone();
    let request = |rid: &str| {
        json!({"op":"PUBLISH","rid":rid,"topic":"delayed","key":rid,
        "data":{"qty":1},"independentTopics":true,"receipt":"DURABLE"})
    };
    send(&mut ws, request("first")).await;
    tokio::time::timeout(Duration::from_secs(3), async {
        while lane.wal_sync_stats().written_through == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(40), recv(&mut ws))
            .await
            .is_err()
    );
    let flusher = crate::wal_sync::WalSyncFlusher::with_runner(
        Duration::ZERO,
        1,
        state.counters.clone(),
        Arc::new(|_, _| Err(std::io::Error::other("simulated sync failure"))),
    );
    for job in flusher.tick(std::slice::from_ref(&lane)) {
        job.await.unwrap();
    }
    let stats = lane.wal_sync_stats();
    assert!(stats.fenced.is_some());
    assert_eq!(stats.synced_through, 0);
    assert_eq!(stats.sync_failures, 1);
    send(&mut ws, request("second")).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(40), recv(&mut ws))
            .await
            .is_err()
    );
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(31)).await;
    tokio::time::resume();
    let first = recv(&mut ws).await;
    assert_eq!(first["rid"], "first");
    assert_eq!(first["code"], "OUTCOME_UNKNOWN", "{first}");
    assert_eq!(first["required"], "DURABLE");
    assert_ne!(first["achieved"], "DURABLE");
    let second = recv(&mut ws).await;
    assert_eq!(second["rid"], "second");
    assert_eq!(second["op"], "ERROR");
    assert_eq!(eng.read().await.committed_offset(), 1);
    assert_eq!(state.publish_gather.snapshot()["readyItems"], 0);
}

#[tokio::test]
async fn j1_j10_and_d1_d10_track_each_owner_frontier_and_actual_mode() {
    for strict in [false, true] {
        for count in [1, 10] {
            let dir = tempfile::tempdir().unwrap();
            let rt = BrokerRuntime::new(BrokerConfig {
                data_dir: Some(dir.path().to_path_buf()),
                ..config()
            })
            .unwrap();
            let state = rt.app_state(Arc::new(AtomicBool::new(true)), None);
            let mut ws = client(state.clone(), strict).await;
            let mut lanes = Vec::new();
            for i in 0..count {
                let topic = format!("book{i}");
                let engine = state.topics.engine_for(Some(&topic)).await.unwrap();
                lanes.push(engine.read().await.durable_lane().unwrap().clone());
            }
            // Advisory owners remain unsynced. Drive all strict lanes so a
            // grouped run can reach its highest floor before the first ACK.
            if strict {
                let flusher = crate::wal_sync::WalSyncFlusher::new(
                    Duration::from_millis(5),
                    2,
                    state.counters.clone(),
                );
                tokio::spawn(flusher.run(state.topics.wal_sync.clone()));
            }
            for n in 0..count * 3 {
                let topic = format!("book{}", n % count);
                let mut frame = json!({"op":"PUBLISH","rid":n.to_string(),"topic":topic,
                    "key":"x","data":{"qty":n},"independentTopics":true});
                if strict {
                    frame["receipt"] = json!("DURABLE");
                }
                send(&mut ws, frame).await;
            }
            for n in 0..count * 3 {
                let lane = &lanes[n % count];
                let offset = (n / count + 1) as u64;
                let msg = recv(&mut ws).await;
                assert_eq!(msg["rid"], n.to_string());
                assert_eq!(msg["offset"], offset.to_string());
                assert_eq!(msg["level"], "APPLIED");
                let stats = lane.wal_sync_stats();
                assert!(stats.written_through >= offset);
                if strict {
                    assert!(stats.synced_through >= offset);
                    assert_eq!(msg["achieved"], "DURABLE");
                } else {
                    assert_eq!(stats.synced_through, 0);
                    assert_eq!(msg["achieved"], "WRITTEN");
                }
            }
            let gather = state.publish_gather.snapshot();
            assert_eq!(gather["readyItems"], if strict { 0 } else { count * 3 });
            println!("strict={strict} topics={count} gather={gather}");
        }
    }
}

#[tokio::test]
async fn synchronous_replication_cannot_take_a_local_success() {
    let dir = tempfile::tempdir().unwrap();
    let rt = BrokerRuntime::new(BrokerConfig {
        data_dir: Some(dir.path().to_path_buf()),
        replication_sync_ack: Some(Duration::from_millis(100)),
        ..config()
    })
    .unwrap();
    let state = rt.app_state(Arc::new(AtomicBool::new(true)), None);
    let mut ws = client(state.clone(), false).await;
    send(
        &mut ws,
        json!({"op":"PUBLISH","rid":"sync","topic":"replicated","key":"k",
        "data":{"qty":1},"independentTopics":true}),
    )
    .await;
    let result = recv(&mut ws).await;
    assert_eq!(result["rid"], "sync");
    assert_eq!(result["code"], "REPLICATION_TIMEOUT", "{result}");
    assert_eq!(result["offset"], "1");
    assert_eq!(state.publish_gather.snapshot()["readyItems"], 0);
}

#[tokio::test]
async fn producer_and_batch_barriers_cannot_leak_independence() {
    let dir = tempfile::tempdir().unwrap();
    let rt = BrokerRuntime::new(BrokerConfig {
        data_dir: Some(dir.path().to_path_buf()),
        ..config()
    })
    .unwrap();
    let state = rt.app_state(Arc::new(AtomicBool::new(true)), None);
    let mut ws = client(state.clone(), false).await;
    let frame =
        |rid: &str| json!({"op":"PUBLISH","rid":rid,"topic":"barrier","key":"k","data":{"qty":1}});
    let mut independent = frame("a");
    independent["independentTopics"] = json!(true);
    let mut producer = frame("p");
    producer["independentTopics"] = json!(true);
    producer["producerId"] = json!("producer");
    producer["producerSeq"] = json!("1");
    let mut retry = producer.clone();
    retry["rid"] = json!("retry");
    let mut inner = frame("inner");
    inner["independentTopics"] = json!(true);
    for request in [
        independent,
        producer,
        frame("plain"),
        json!({"op":"BATCH","rid":"outer","entries":[inner]}),
        retry,
    ] {
        send(&mut ws, request).await;
    }
    for (rid, offset) in [
        ("a", "1"),
        ("p", "2"),
        ("plain", "3"),
        ("inner", "4"),
        ("outer", ""),
        ("retry", "2"),
    ] {
        let reply = recv(&mut ws).await;
        assert_eq!(reply["rid"], rid);
        if rid == "outer" {
            assert_eq!(reply["level"], "RECEIVED");
        } else {
            assert_eq!(reply["offset"], offset, "{reply}");
            assert_eq!(reply["duplicate"] == true, rid == "retry");
        }
    }
    assert_eq!(state.publish_gather.snapshot()["readyItems"], 1);
}
