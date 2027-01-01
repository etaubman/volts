use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::TcpStream;
use tokio_tungstenite::{
    connect_async,
    tungstenite::{client::IntoClientRequest, Message},
    MaybeTlsStream, WebSocketStream,
};

use crate::writer::{durable_success, handshake_strict, retry_frame, WriteIdentity, WriterError};

pub struct StrictSession {
    ws: WebSocketStream<MaybeTlsStream<TcpStream>>,
}

impl StrictSession {
    pub async fn connect(url: &str) -> Result<Self, WriterError> {
        let mut request = url
            .into_client_request()
            .map_err(|_| WriterError::MissingFloor)?;
        request.headers_mut().insert(
            "Sec-WebSocket-Protocol",
            "flux.json.v1".parse().expect("subprotocol"),
        );
        let (mut ws, _) = connect_async(request)
            .await
            .map_err(|_| WriterError::MissingFloor)?;
        let hello = json!({
            "op": "HELLO",
            "rid": "hello",
            "versions": [1],
            "capabilities": ["strict_receipt", "dx_extensions_v1"]
        });
        ws.send(Message::Text(hello.to_string()))
            .await
            .map_err(|_| WriterError::MissingFloor)?;
        let welcome = read_until_op(&mut ws, "WELCOME").await?;
        handshake_strict(&welcome)?;
        Ok(Self { ws })
    }

    pub async fn publish_durable(&mut self, identity: &WriteIdentity) -> Result<u64, WriterError> {
        let frame = retry_frame(identity, "pub-1");
        self.ws
            .send(Message::Text(frame.to_string()))
            .await
            .map_err(|_| WriterError::NotDurable)?;
        let ack = read_until_rid(&mut self.ws, "pub-1").await?;
        durable_success(&ack)
    }
}

async fn read_until_op(
    ws: &mut WebSocketStream<MaybeTlsStream<TcpStream>>,
    op: &str,
) -> Result<Value, WriterError> {
    loop {
        let message = ws
            .next()
            .await
            .ok_or(WriterError::MissingFloor)?
            .map_err(|_| WriterError::MissingFloor)?;
        if let Message::Text(text) = message {
            let value: Value =
                serde_json::from_str(&text).map_err(|_| WriterError::MissingFloor)?;
            if value.get("op").and_then(Value::as_str) == Some("HEARTBEAT") {
                continue;
            }
            if value.get("op").and_then(Value::as_str) == Some(op) {
                return Ok(value);
            }
            return Err(WriterError::MissingFloor);
        }
    }
}

async fn read_until_rid(
    ws: &mut WebSocketStream<MaybeTlsStream<TcpStream>>,
    rid: &str,
) -> Result<Value, WriterError> {
    loop {
        let message = ws
            .next()
            .await
            .ok_or(WriterError::NotDurable)?
            .map_err(|_| WriterError::NotDurable)?;
        if let Message::Text(text) = message {
            let value: Value = serde_json::from_str(&text).map_err(|_| WriterError::NotDurable)?;
            if value.get("op").and_then(Value::as_str) == Some("HEARTBEAT") {
                continue;
            }
            if value.get("rid").and_then(Value::as_str) == Some(rid) {
                return Ok(value);
            }
        }
    }
}
