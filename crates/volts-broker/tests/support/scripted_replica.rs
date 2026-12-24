//! A primary broker, clients of it, and a replica connection driven by the test.
#![allow(dead_code)]

use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::{connect_async, tungstenite::Message, MaybeTlsStream, WebSocketStream};
use volts_broker::{BrokerConfig, BrokerRuntime};

pub type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;

pub struct Primary {
    pub rt: Arc<BrokerRuntime>,
    pub client_url: String,
    pub stream_url: String,
    _dir: tempfile::TempDir,
}

async fn free_addr() -> std::net::SocketAddr {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    l.local_addr().unwrap()
}

pub async fn primary(sync_timeout: Option<Duration>) -> Primary {
    primary_with(|c| c.replication_sync_ack = sync_timeout).await
}

/// A primary with a data dir and free ports, configured further by `configure`.
pub async fn primary_with(configure: impl FnOnce(&mut BrokerConfig)) -> Primary {
    let dir = tempfile::tempdir().unwrap();
    let (ws_bind, admin_bind) = (free_addr().await, free_addr().await);
    let mut config = BrokerConfig {
        ws_bind,
        admin_bind,
        data_dir: Some(dir.path().into()),
        ..Default::default()
    };
    configure(&mut config);
    let rt = Arc::new(BrokerRuntime::new(config).unwrap());
    let ready = Arc::new(AtomicBool::new(true));
    for admin in [false, true] {
        let (rt, state) = (rt.clone(), rt.app_state(ready.clone(), None));
        tokio::spawn(async move {
            if admin {
                rt.run_admin(state).await
            } else {
                rt.run_ws(state).await
            }
        });
    }
    Primary {
        rt,
        client_url: format!("ws://{ws_bind}/v1/ws"),
        stream_url: format!("ws://{admin_bind}/replication/v1/stream"),
        _dir: dir,
    }
}

pub async fn open(url: &str) -> Ws {
    loop {
        match connect_async(url).await {
            Ok((ws, _)) => return ws,
            Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
        }
    }
}

pub async fn send(ws: &mut Ws, msg: Value) {
    ws.send(Message::Text(msg.to_string())).await.unwrap();
}

/// Next message with this `op`.
pub async fn next(ws: &mut Ws, op: &str) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let msg = tokio::time::timeout_at(deadline, ws.next())
            .await
            .unwrap_or_else(|_| panic!("no {op} within 10 s"))
            .expect("open")
            .expect("frame");
        let Message::Text(t) = msg else { continue };
        let v: Value = serde_json::from_str(&t).unwrap();
        if v["op"] == op {
            return v;
        }
    }
}

pub async fn client(p: &Primary) -> Ws {
    let mut ws = open(&p.client_url).await;
    send(&mut ws, json!({"op": "HELLO", "rid": "h", "versions": [1]})).await;
    next(&mut ws, "WELCOME").await;
    ws
}

pub async fn publish(ws: &mut Ws, key: &str) {
    send(
        ws,
        json!({"op": "PUBLISH", "rid": key, "topic": "orders", "key": key, "data": {"qty": "1"}}),
    )
    .await;
}

/// A replica connection that asked to follow `orders` from the start.
pub async fn replica(p: &Primary, durable: Option<bool>) -> Ws {
    let mut ws = open(&p.stream_url).await;
    next(&mut ws, "REPL_HELLO").await;
    let mut from = json!({"op": "REPL_FROM", "topic": "orders", "after": 0, "snapshot": false});
    if let Some(durable) = durable {
        from["durable"] = json!(durable);
    }
    send(&mut ws, from).await;
    ws
}
