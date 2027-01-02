use connect_runtime::{
    Credits, MemoryCheckpoint, MemorySource, Record, Runtime, RuntimeError, Sink, Submit,
};
use connect_volts_io::{StrictSession, WriteIdentity};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::{collections::VecDeque, time::Duration};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::{
    accept_hdr_async,
    tungstenite::{
        handshake::server::{Request, Response},
        Message,
    },
};

async fn peer(listener: TcpListener) -> Value {
    let (stream, _) = listener.accept().await.unwrap();
    let mut ws = accept_hdr_async(stream, |req: &Request, mut response: Response| {
        response.headers_mut().insert(
            "Sec-WebSocket-Protocol",
            req.headers()["Sec-WebSocket-Protocol"].clone(),
        );
        Ok(response)
    })
    .await
    .unwrap();
    let hello: Value =
        serde_json::from_str(ws.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
    assert_eq!(hello["op"], "HELLO");
    ws.send(Message::Text(
        json!({"op":"WELCOME","extensions":{"strict_receipt":{"floor":"DURABLE"}}}).to_string(),
    ))
    .await
    .unwrap();
    let frame: Value =
        serde_json::from_str(ws.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
    ws.send(Message::Text(
        json!({"op":"ACK","rid":frame["rid"],"level":"APPLIED","achieved":"DURABLE","offset":"42"})
            .to_string(),
    ))
    .await
    .unwrap();
    frame
}

// Pass the WebSocket upgrade and WELCOME through, then cut the reply
// path after the mock peer has seen PUBLISH.
#[tokio::test]
async fn lost_receipt_retries_exact_identity_through_loopback_proxy() {
    let backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = backend.local_addr().unwrap();
    let front = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_addr = front.local_addr().unwrap();
    let first = tokio::spawn(peer(backend));
    let proxy = tokio::spawn(async move {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let (mut client, _) = front.accept().await.unwrap();
        let mut server = TcpStream::connect(address).await.unwrap();
        let (mut upstream, mut reply) = client.split();
        let (mut inbound, mut outbound) = server.split();
        let forward = tokio::io::copy(&mut upstream, &mut outbound);
        let filter = async {
            let mut pending = Vec::new();
            loop {
                let mut byte = [0];
                inbound.read_exact(&mut byte).await.unwrap();
                pending.push(byte[0]);
                if pending.ends_with(b"\r\n\r\n") {
                    reply.write_all(&pending).await.unwrap();
                    break;
                }
            }
            let mut h = [0; 2];
            inbound.read_exact(&mut h).await.unwrap();
            assert_eq!(h[0], 0x81);
            assert!(h[1] < 126);
            let mut payload = vec![0; h[1] as usize];
            inbound.read_exact(&mut payload).await.unwrap();
            reply.write_all(&h).await.unwrap();
            reply.write_all(&payload).await.unwrap();
            inbound.read_exact(&mut h).await.unwrap();
        };
        tokio::select! {_=filter=>{},_=forward=>panic!("client closed before reply")}
    });
    let id = WriteIdentity {
        producer_id: "source".into(),
        producer_seq: 7,
        topic: "orders".into(),
        key: "k".into(),
        body: json!({"qty":1}),
    };
    let mut writer = StrictSession::connect(&format!("ws://{proxy_addr}/v1/ws"))
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(3), writer.publish_durable(&id))
            .await
            .unwrap()
            .is_err()
    );
    proxy.await.unwrap();
    let original = first.await.unwrap();
    let backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/v1/ws", backend.local_addr().unwrap());
    let second = tokio::spawn(peer(backend));
    let mut writer = StrictSession::connect(&url).await.unwrap();
    assert_eq!(writer.publish_durable(&id).await.unwrap(), 42);
    assert_eq!(second.await.unwrap(), original);
}

#[derive(Default)]
struct ClockSink {
    tick: u64,
    effects: Vec<u64>,
    callbacks: VecDeque<(u64, u64)>,
}
impl Sink for ClockSink {
    fn submit(&mut self, record: &Record) -> Result<Submit, RuntimeError> {
        if record.poison {
            return Ok(Submit::Poison);
        }
        self.effects.push(record.ordinal);
        if record.ordinal == 1 {
            self.callbacks.push_back((10, 1));
        } else {
            self.callbacks.push_front((1, record.ordinal));
            self.callbacks.push_front((1, record.ordinal));
        }
        Ok(Submit::Accepted)
    }
    fn confirm(&mut self) -> Result<Option<u64>, RuntimeError> {
        if self
            .callbacks
            .front()
            .is_some_and(|(when, _)| *when <= self.tick)
        {
            return Ok(self.callbacks.pop_front().map(|(_, id)| id));
        }
        Ok(None)
    }
}
#[test]
fn clock_reorders_duplicates_and_stops_poison_without_an_effect() {
    let mut rt = Runtime::new(MemorySource::default(), MemoryCheckpoint::default(), 4);
    rt.add_lane("a", ClockSink::default(), 1, 4, 64);
    for ordinal in 1..=4 {
        rt.source.push(Record {
            ordinal,
            key: format!("key-{ordinal}"),
            lane: "a".into(),
            bytes: vec![1],
            poison: ordinal == 4,
        });
    }
    rt.admit_from_source(
        "a",
        Credits {
            records: 4,
            bytes: 64,
        },
    )
    .unwrap();
    for _ in 0..3 {
        rt.dispatch_lane("a").unwrap();
    }
    rt.sink_mut("a").unwrap().tick = 1;
    for _ in 0..4 {
        rt.confirm_lane("a").unwrap();
        assert_eq!(rt.prefix("a"), 0);
    }
    rt.sink_mut("a").unwrap().tick = 10;
    rt.confirm_lane("a").unwrap();
    assert_eq!(rt.prefix("a"), 3);
    assert_eq!(rt.dispatch_lane("a"), Err(RuntimeError::Poison));
    assert_eq!(rt.sink("a").unwrap().effects, vec![1, 2, 3]);
}
