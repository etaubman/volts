//! Q02-03/04. The WebSocket task runs on this test thread. The gate holds
//! only receipt release. Real commits and WAL synchronization keep running.
use super::*;
use crate::{BrokerConfig, BrokerRuntime};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::{cell::RefCell, sync::atomic::AtomicBool};
use tokio::sync::{mpsc, Notify};
use tokio_tungstenite::{tungstenite::Message, MaybeTlsStream, WebSocketStream};

#[derive(Debug, PartialEq)]
pub(super) enum Event {
    Park,
    Full,
    Release,
}

struct Observation {
    event: Event,
    outcomes: usize,
    bytes: usize,
    tail: Option<(Arc<DurableLane>, WalReceiptProgress)>,
}

struct Probe {
    gate: Option<Arc<Notify>>,
    events: mpsc::UnboundedSender<Observation>,
}

thread_local! {
    static PROBE: RefCell<Option<Probe>> = const { RefCell::new(None) };
}

pub(super) fn paused() -> Option<Arc<Notify>> {
    PROBE.with_borrow(|p| p.as_ref()?.gate.clone())
}

pub(super) fn observe(queue: &StrictReceiptQueue, event: Event) {
    PROBE.with_borrow(|p| {
        if let Some(p) = p {
            p.events
                .send(Observation {
                    event,
                    outcomes: queue.outcomes,
                    bytes: queue.bytes,
                    tail: queue
                        .runs
                        .back()
                        .map(|r| (r.lane.clone(), r.install_progress.clone())),
                })
                .unwrap();
        }
    });
}

struct Client {
    socket: WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>,
    events: mpsc::UnboundedReceiver<Observation>,
    server: tokio::task::JoinHandle<anyhow::Result<()>>,
    _dir: tempfile::TempDir,
}

impl Drop for Client {
    fn drop(&mut self) {
        PROBE.set(None);
        self.server.abort();
    }
}

impl Client {
    async fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let broker = BrokerRuntime::new(BrokerConfig {
            data_dir: Some(dir.path().to_owned()),
            ..BrokerConfig::default()
        })
        .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/v1/ws", listener.local_addr().unwrap());
        let state = broker.app_state(Arc::new(AtomicBool::new(true)), None);
        let server = tokio::spawn(async move { broker.run_ws_on(listener, state).await });
        let (socket, _) = tokio_tungstenite::connect_async(url).await.unwrap();
        let (tx, events) = mpsc::unbounded_channel();
        PROBE.set(Some(Probe {
            gate: Some(Arc::new(Notify::new())),
            events: tx,
        }));
        let mut client = Self {
            socket,
            events,
            server,
            _dir: dir,
        };
        client
            .send(
                json!({"op":"HELLO","rid":"hello","versions":[1],
            "capabilities":["dx_extensions_v1","strict_receipt"]})
                .to_string(),
            )
            .await;
        let welcome = client.reply().await;
        assert_eq!(welcome["op"], "WELCOME", "{welcome}");
        assert_eq!(
            welcome["extensions"]["strict_receipt"]["floor"], "DURABLE",
            "{welcome}"
        );
        client
    }

    async fn send(&mut self, frame: String) {
        self.socket.send(Message::Text(frame)).await.unwrap();
    }

    async fn reply(&mut self) -> Value {
        loop {
            let msg = self.socket.next().await.unwrap().unwrap();
            let value: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            if value["op"] != "HEARTBEAT" {
                return value;
            }
        }
    }

    async fn ack(&mut self, rid: usize, offset: usize) {
        let v = self.reply().await;
        assert_eq!(v["op"], "ACK", "{v}");
        assert_eq!(v["rid"], rid.to_string(), "{v}");
        assert_eq!(v["offset"], offset.to_string(), "{v}");
        assert_eq!(v["level"], "APPLIED", "{v}");
        assert_eq!(v["achieved"], "DURABLE", "{v}");
    }

    async fn expect(&mut self, event: Event, count: usize, bytes: usize) -> Observation {
        let seen = self.events.recv().await.unwrap();
        assert_eq!(
            (&seen.event, seen.outcomes, seen.bytes),
            (&event, count, bytes)
        );
        seen
    }

    fn release(&self) {
        PROBE.with_borrow_mut(|p| p.as_mut().unwrap().gate.take().unwrap().notify_one());
    }
}

fn frame(i: usize, key: &str) -> String {
    json!({"op":"PUBLISH","rid":i.to_string(),"topic":"orders","key":key,
           "receipt":"DURABLE","data":{"i":i}})
    .to_string()
}

#[tokio::test]
async fn q02_03_ready_tail_cannot_pass_a_paused_head_or_schema_error() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let mut c = Client::start().await;
        let mut bytes = 0;
        for (i, key) in [(1, "first"), (2, ""), (3, "last")] {
            let request = frame(i, key);
            bytes += request.len();
            c.send(request).await;
            let parked = c.expect(Event::Park, i, bytes).await;
            if i == 3 {
                let (lane, progress) = parked.tail.unwrap();
                loop {
                    let changed = lane.receipt_progress().notified();
                    tokio::pin!(changed);
                    changed.as_mut().enable();
                    if lane.receipt_level_for_offset(&progress, 2) == ReceiptLevel::Durable {
                        break;
                    }
                    changed.await;
                }
            }
        }
        c.release();
        c.ack(1, 1).await;
        let error = c.reply().await;
        assert_eq!(error["rid"], "2", "{error}");
        assert_eq!(error["op"], "ERROR", "{error}");
        assert_eq!(error["code"], "BAD_SCHEMA", "{error}");
        c.ack(3, 2).await;
    })
    .await
    .unwrap();
}

async fn exhaust(count: usize, size: usize) {
    let mut c = Client::start().await;
    for i in 1..=count {
        let mut request = frame(i, "row");
        // JSON trailing whitespace is part of the charged wire length.
        request.push_str(&" ".repeat(size - request.len()));
        c.send(request).await;
        c.expect(Event::Park, i, i * size).await;
    }
    c.send(frame(count + 1, "extra")).await;
    c.expect(Event::Full, count, count * size).await;
    c.release();
    for i in 1..=count {
        c.expect(Event::Release, count - i, (count - i) * size)
            .await;
        c.ack(i, i).await;
    }
    c.ack(count + 1, count + 1).await;
    // A new run must fit after the last release, without a second refund.
    let sentinel = frame(count + 2, "sentinel");
    let bytes = sentinel.len();
    c.send(sentinel).await;
    c.expect(Event::Park, 1, bytes).await;
    c.expect(Event::Release, 0, 0).await;
    c.ack(count + 2, count + 2).await;
}

#[tokio::test]
async fn q02_04_first_exhausted_bound_blocks_and_refunds_once() {
    // One outcome per run makes the outcome limit bind before depth.
    // The current-thread broker shares only this test's depth setting.
    crate::wal_lane::TEST_STRICT_DEPTH.set(Some(513));
    tokio::time::timeout(Duration::from_secs(30), async {
        exhaust(512, 128).await;
        exhaust(2, 128 * 1024).await;
    })
    .await
    .unwrap();
    crate::wal_lane::TEST_STRICT_DEPTH.set(None);
}
