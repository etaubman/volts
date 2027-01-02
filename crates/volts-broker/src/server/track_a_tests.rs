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
