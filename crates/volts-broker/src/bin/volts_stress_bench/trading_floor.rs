//! Trading-floor benchmark: concurrent viewport users, publisher credit, and honest metrics.

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures_util::SinkExt;
use serde_json::{json, Value};
use tokio::sync::Notify;
use tokio_tungstenite::tungstenite::Message;

use crate::latency::{latency_pct, LatencyAcc};
use crate::manifest::BodyFn;
use crate::publisher::{now_ns, run_publishers, PubCfg, PubResult};
use crate::publisher_credit::PublisherCredit;
use crate::{spawn_reader, subscribe, ws_connect, Broker, Cli};

#[derive(Default)]
struct TfMetrics {
    measure: AtomicBool,
    replaceable_published: AtomicU64,
    crit_published: Mutex<HashSet<u64>>,
    crit_received: Mutex<HashSet<u64>>,
    crit_lat: Mutex<LatencyAcc>,
    viewport_updates: AtomicU64,
    viewport_frames: AtomicU64,
    refresh_lat: Mutex<LatencyAcc>,
    move_lat: Mutex<LatencyAcc>,
    overlap_reuse: AtomicU64,
    last_refresh_ns: Mutex<u64>,
    pubs_done: Notify,
    publish_elapsed_secs: Mutex<Option<f64>>,
    wire_frames_seen: AtomicU64,
}

impl TfMetrics {
    fn note_critical_wire(&self, text: &str) {
        self.wire_frames_seen.fetch_add(1, Ordering::Relaxed);
        if !self.measure.load(Ordering::Relaxed) {
            return;
        }
        let Some(seq) = find_json_u64(text, "critSeq") else {
            return;
        };
        let mut rx_set = self.crit_received.lock().expect("crit_rx");
        if !rx_set.insert(seq) {
            return;
        }
        drop(rx_set);
        if let Some(pub_ns) = find_json_u64(text, "_pubNs") {
            if pub_ns > 0 {
                let d = now_ns().saturating_sub(pub_ns);
                self.crit_lat.lock().expect("crit_lat").record(d);
            }
        }
    }

    fn note_viewport_wire_without_critical(&self, text: &str) {
        if !self.measure.load(Ordering::Relaxed) {
            return;
        }
        if text.contains("\"op\":\"UPSERT\"") || text.contains("\"op\":\"REMOVE\"") {
            self.viewport_updates.fetch_add(1, Ordering::Relaxed);
            self.viewport_frames.fetch_add(1, Ordering::Relaxed);
            let now = now_ns();
            let mut last = self.last_refresh_ns.lock().expect("refresh");
            if *last > 0 {
                let gap_ms = now.saturating_sub(*last) as f64 / 1e6;
                if gap_ms > 0.0 && gap_ms < 60_000.0 {
                    self.refresh_lat
                        .lock()
                        .expect("refresh_lat")
                        .record((gap_ms * 1e6) as u64);
                }
            }
            *last = now;
        }
    }

    fn wire_reduction_pct(&self, users: u64) -> f64 {
        let published = self.replaceable_published.load(Ordering::Relaxed);
        if published == 0 || users == 0 {
            return 0.0;
        }
        let expected = published.saturating_mul(users);
        let delivered = self.viewport_updates.load(Ordering::Relaxed);
        (100.0 * (1.0 - delivered as f64 / expected as f64)).clamp(0.0, 100.0)
    }
}

fn find_json_u64(text: &str, field: &str) -> Option<u64> {
    let pat = format!("\"{field}\":");
    let rest = text.find(&pat).map(|i| &text[i + pat.len()..])?;
    let rest = rest.trim_start();
    let end = rest
        .as_bytes()
        .iter()
        .position(|b| !b.is_ascii_digit())
        .unwrap_or(rest.len());
    rest[..end].parse().ok()
}

async fn critical_subscriber(url: String, topic: &'static str, metrics: Arc<TfMetrics>) {
    let (mut write, mut read) = ws_connect(&url, &format!("tf-crit-{topic}")).await;
    let sid = format!("crit-{}", topic.replace('.', "_"));
    let extra = json!({
        "conflationScope":"replaceable_state",
        "conflationMs":250
    });
    let _snap = subscribe(&mut write, &mut read, &sid, topic, None, extra, &mut |_| {}).await;
    drop(write);
    let ms = metrics.clone();
    let reader = spawn_reader(read, move |t| ms.note_critical_wire(t));
    let _ = tokio::time::timeout(Duration::from_secs(60), async {
        metrics.pubs_done.notified().await;
        tokio::time::sleep(Duration::from_millis(800)).await;
    })
    .await;
    reader.abort();
}

/// Shard multiple viewport users onto one WebSocket (reader + writer tasks).
async fn run_viewport_mesh(
    url: String,
    user_start: usize,
    users: usize,
    topics: [&'static str; 3],
    metrics: Arc<TfMetrics>,
    snapshot_gate: Arc<AtomicUsize>,
    setup_shards_done: Arc<AtomicUsize>,
) {
    let (write, read) = ws_connect(&url, &format!("tf-viewports-{user_start}")).await;
    let (tx, mut rx) = tokio::sync::mpsc::channel::<Message>(256);
    let writer = tokio::spawn(async move {
        let mut write = write;
        while let Some(msg) = rx.recv().await {
            if write.send(msg).await.is_err() {
                break;
            }
        }
        drop(write);
    });
    let move_pending: Arc<Mutex<HashMap<String, Instant>>> = Arc::new(Mutex::new(HashMap::new()));
    let offsets: Vec<usize> = (0..users).map(|u| (u % 5) * 2).collect();
    let ms = metrics.clone();
    let gate = snapshot_gate.clone();
    let reader = spawn_reader(read, {
        let pending_mv = move_pending.clone();
        move |t: &str| {
            if let Ok(v) = serde_json::from_str::<Value>(t) {
                match v["op"].as_str() {
                    Some("VIEWPORT_END") => {
                        gate.fetch_add(1, Ordering::Release);
                    }
                    Some("VIEWPORT_DELTA") => {
                        if let Some(sub_id) = v["subId"].as_str() {
                            if let Some(t0) = pending_mv.lock().expect("mv").remove(sub_id) {
                                let elapsed_ms = t0.elapsed().as_secs_f64() * 1e3;
                                ms.move_lat
                                    .lock()
                                    .expect("move")
                                    .record((elapsed_ms * 1e6) as u64);
                                let enter =
                                    v["enter"].as_array().map(|a| a.len()).unwrap_or(0) as u64;
                                let limit = v["limit"].as_u64().unwrap_or(20);
                                let reused = limit.saturating_sub(enter.min(limit));
                                ms.overlap_reuse.fetch_add(reused, Ordering::Relaxed);
                            }
                        }
                    }
                    _ => {}
                }
            }
            ms.note_viewport_wire_without_critical(t);
        }
    });

    for (u, &off) in offsets.iter().enumerate().take(users) {
        let uid = user_start + u;
        let topic = topics[uid % topics.len()];
        let sub = json!({
            "op":"SUBSCRIBE_VIEWPORT","rid":format!("sv-{uid}"),"subId":format!("vp-{uid}"),
            "topic": topic, "orderBy":{"field":"/seq","desc":true},
            "offset":off,"limit":20,
            "conflationScope":"replaceable_state","conflationMs":250
        });
        let _ = tx.send(Message::Text(sub.to_string())).await;
    }

    let snaps_need = snapshot_gate.load(Ordering::Acquire) + users;
    let deadline = Instant::now() + Duration::from_secs(45);
    while snapshot_gate.load(Ordering::Acquire) < snaps_need && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    for (u, &off) in offsets.iter().enumerate().take(users) {
        let uid = user_start + u;
        let sub_id = format!("vp-{uid}");
        move_pending
            .lock()
            .expect("mv")
            .insert(sub_id.clone(), Instant::now());
        let mv = json!({
            "op":"MOVE_VIEWPORT","rid":format!("mv-{uid}"),"subId":sub_id,
            "offset":off + 2,"limit":20
        });
        let _ = tx.send(Message::Text(mv.to_string())).await;
    }
    drop(tx);
    let _ = writer.await;
    setup_shards_done.fetch_add(1, Ordering::Release);

    let _ = tokio::time::timeout(Duration::from_secs(90), async {
        metrics.pubs_done.notified().await;
        tokio::time::sleep(Duration::from_millis(800)).await;
    })
    .await;
    reader.abort();
}

fn is_critical_seq(i: u64) -> bool {
    i % 97 == 0 || i % 211 == 0
}

fn critical_indices(slot: usize, ingest_per_topic: u64) -> Vec<u64> {
    let max_n = ingest_per_topic.div_ceil(3).saturating_add(1);
    (0..max_n)
        .filter(|n| {
            let i = n.saturating_mul(3).saturating_add(slot as u64);
            is_critical_seq(i)
        })
        .collect()
}

fn tf_replaceable_body(topic_slot: usize, metrics: Arc<TfMetrics>) -> BodyFn {
    Arc::new(move |n, _pub_ns, key, data| {
        let i = n.saturating_mul(3).saturating_add(topic_slot as u64);
        if metrics.measure.load(Ordering::Relaxed) {
            metrics
                .replaceable_published
                .fetch_add(1, Ordering::Relaxed);
        }
        key.clear();
        key.push_str(&format!("K-{}", i % 400));
        let doc = json!({
            "seq": i,
            "status": "WORKING",
            "px": 100.0 + (i % 50) as f64 * 0.01,
        });
        data.clear();
        data.push_str(&doc.to_string());
    })
}

fn tf_critical_body(
    topic_slot: usize,
    metrics: Arc<TfMetrics>,
    crit_seq: Arc<AtomicU64>,
    indices: Arc<Vec<u64>>,
) -> BodyFn {
    Arc::new(move |crit_n, _pub_ns, key, data| {
        let n = *indices
            .get(crit_n as usize)
            .unwrap_or(indices.last().unwrap());
        let i = n.saturating_mul(3).saturating_add(topic_slot as u64);
        let status = if i % 97 == 0 { "FILLED" } else { "CANCELED" };
        key.clear();
        key.push_str(&format!("K-{}", i % 400));
        let seq = crit_seq.fetch_add(1, Ordering::Relaxed) + 1;
        let stamp = now_ns();
        let doc = json!({
            "seq": i,
            "status": status,
            "px": 100.0 + (i % 50) as f64 * 0.01,
            "critSeq": seq,
            "_pubNs": stamp,
        });
        if metrics.measure.load(Ordering::Relaxed) {
            metrics.crit_published.lock().expect("crit_pub").insert(seq);
        }
        data.clear();
        data.push_str(&doc.to_string());
    })
}

async fn run_tf_publisher(
    url: &str,
    metrics: Arc<TfMetrics>,
    credit: PublisherCredit,
    rate: f64,
    secs: f64,
    topics: [&'static str; 3],
) -> u64 {
    let crit_seq = Arc::new(AtomicU64::new(0));
    let per_rate = rate / 3.0;
    let total = (rate * secs) as u64;
    let per_total = total / 3;
    let window = credit.window_for_offered_rate(per_rate);
    let duration = Duration::from_secs_f64(secs);
    let metrics2 = metrics.clone();
    let crit_indices: Vec<Arc<Vec<u64>>> = (0..3)
        .map(|slot| Arc::new(critical_indices(slot, per_total)))
        .collect();
    let replaceable_handle = {
        let url = url.to_string();
        let metrics2 = metrics2.clone();
        tokio::spawn(async move {
            run_publishers(&url, 3, move |slot| {
                PubCfg {
                    topic: topics[slot].to_string(),
                    rate: Some(per_rate),
                    duration,
                    total: Some(per_total),
                    window,
                    body: tf_replaceable_body(slot, metrics2.clone()),
                    track_ack: true,
                    send_batch_frames: 0,
                    send_batch_bytes: 0,
                    send_batch_age: Duration::ZERO,
                    publisher_index: 0,
                    publisher_count: 1,
                    stamp_submit_ts: false,
                }
                .publisher_slots(slot, 3)
            })
            .await
        })
    };
    let crit_handles: Vec<_> = (0..3)
        .map(|slot| {
            let url = url.to_string();
            let metrics3 = metrics.clone();
            let crit_seq = crit_seq.clone();
            let indices = crit_indices[slot].clone();
            let count = indices.len() as u64;
            let topic = topics[slot].to_string();
            tokio::spawn(async move {
                if count == 0 {
                    return PubResult::default();
                }
                let crit_rate = (count as f64 / secs).max(1.0);
                run_publishers(&url, 1, {
                    let metrics3 = metrics3.clone();
                    let crit_seq = crit_seq.clone();
                    let indices = indices.clone();
                    let topic = topic.clone();
                    move |_| {
                        PubCfg {
                            topic: topic.clone(),
                            rate: Some(crit_rate),
                            duration,
                            total: Some(count),
                            window: 512,
                            body: tf_critical_body(
                                slot,
                                metrics3.clone(),
                                crit_seq.clone(),
                                indices.clone(),
                            ),
                            track_ack: true,
                            send_batch_frames: 0,
                            send_batch_bytes: 0,
                            send_batch_age: Duration::ZERO,
                            publisher_index: 0,
                            publisher_count: 1,
                            stamp_submit_ts: false,
                        }
                        .publisher_slots(0, 1)
                    }
                })
                .await
            })
        })
        .collect();
    let replaceable = replaceable_handle.await.expect("replaceable pub");
    let mut crit_acked = 0u64;
    for h in crit_handles {
        crit_acked += h.await.expect("crit pub").acked;
    }
    let elapsed = replaceable.send_secs.max(0.001);
    *metrics.publish_elapsed_secs.lock().expect("pub_el") = Some(elapsed);
    metrics.pubs_done.notify_waiters();
    replaceable.acked.saturating_add(crit_acked)
}

/// Run the trading-floor scenario; returns JSON figures for the suite wrapper.
pub(crate) async fn run_trading_floor(cli: &Cli, exe: &Path) -> Value {
    let users = cli.users.unwrap_or(cli.viewport_users).clamp(25, 40);
    let broker = Broker::spawn(exe, &cli.memory_profile, None, vec![]);
    let secs = if cli.quick { 3.0 } else { 12.0 };
    let rate = if cli.quick { 8_000.0 } else { 25_000.0 };
    let topics = ["orders.algo", "orders.dma", "md.quotes"];
    let metrics = Arc::new(TfMetrics::default());
    let credit = cli.publisher_credit();
    let snapshot_gate = Arc::new(AtomicUsize::new(0));
    const USERS_PER_MESH: usize = 10;
    let mesh_shards = users.div_ceil(USERS_PER_MESH);
    let setup_shards_done = Arc::new(AtomicUsize::new(0));

    let mut user_handles = Vec::new();
    for topic in topics {
        let url = broker.ws_url.clone();
        let m = metrics.clone();
        user_handles.push(tokio::spawn(async move {
            critical_subscriber(url, topic, m).await;
        }));
    }
    if users > 0 {
        for shard in 0..mesh_shards {
            let start = shard * USERS_PER_MESH;
            let count = (users - start).min(USERS_PER_MESH);
            let url = broker.ws_url.clone();
            let m = metrics.clone();
            let gate = snapshot_gate.clone();
            let setup_done = setup_shards_done.clone();
            user_handles.push(tokio::spawn(async move {
                run_viewport_mesh(url, start, count, topics, m, gate, setup_done).await;
            }));
        }
        let setup_deadline = Instant::now() + Duration::from_secs(90);
        while (snapshot_gate.load(Ordering::Acquire) < users
            || setup_shards_done.load(Ordering::Acquire) < mesh_shards)
            && Instant::now() < setup_deadline
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    tokio::time::sleep(Duration::from_millis(if cli.quick { 100 } else { 300 })).await;
    metrics.measure.store(true, Ordering::Relaxed);

    let url = broker.ws_url.clone();
    let m = metrics.clone();
    let published = run_tf_publisher(&url, m, credit, rate, secs, topics).await;

    for h in user_handles {
        let _ = h.await;
    }
    metrics.measure.store(false, Ordering::Relaxed);

    let pub_secs = metrics
        .publish_elapsed_secs
        .lock()
        .expect("pub_el")
        .unwrap_or(secs);
    let crit_pub = metrics.crit_published.lock().expect("crit_pub").clone();
    let crit_rx = metrics.crit_received.lock().expect("crit_rx").clone();
    let critical_missed = crit_pub.difference(&crit_rx).count() as u64;
    let crit_pct = latency_pct(&metrics.crit_lat.lock().expect("crit_lat"));
    let move_pct = latency_pct(&metrics.move_lat.lock().expect("move"));
    let refresh_pct = latency_pct(&metrics.refresh_lat.lock().expect("refresh"));
    let viewport_frames = metrics.viewport_frames.load(Ordering::Relaxed);

    json!({
        "users": users,
        "published": published,
        "ingestPerSec": published as f64 / pub_secs,
        "viewportFrames": viewport_frames,
        "egressPerSec": viewport_frames as f64 / pub_secs,
        "wireReductionPct": metrics.wire_reduction_pct(users as u64),
        "replaceablePublished": metrics.replaceable_published.load(Ordering::Relaxed),
        "viewportWireUpdates": metrics.viewport_updates.load(Ordering::Relaxed),
        "moveViewport": move_pct,
        "viewportRefresh": refresh_pct,
        "criticalLatency": crit_pct,
        "criticalPublished": crit_pub.len(),
        "criticalReceived": crit_rx.len(),
        "criticalMissed": critical_missed,
        "overlapReuseRows": metrics.overlap_reuse.load(Ordering::Relaxed),
        "wireFramesSeen": metrics.wire_frames_seen.load(Ordering::Relaxed),
        "peakRssMb": broker.peak_rss_mb(),
    })
}
