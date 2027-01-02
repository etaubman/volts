use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::TcpStream;
use tokio_tungstenite::{
    connect_async,
    tungstenite::{client::IntoClientRequest, Message},
    MaybeTlsStream, WebSocketStream,
};

use crate::reader::{subscribe_snapshot, ReaderError};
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
        self.send_durable(retry_frame(identity, "pub-1")).await
    }

    pub async fn delete_durable(&mut self, identity: &WriteIdentity) -> Result<u64, WriterError> {
        let mut frame = retry_frame(identity, "pub-1");
        let obj = frame.as_object_mut().expect("publish object");
        obj.remove("data");
        obj.insert("delete".into(), Value::Bool(true));
        self.send_durable(frame).await
    }

    async fn send_durable(&mut self, frame: Value) -> Result<u64, WriterError> {
        self.ws
            .send(Message::Text(frame.to_string()))
            .await
            .map_err(|_| WriterError::NotDurable)?;
        let ack = read_until_rid(&mut self.ws, "pub-1").await?;
        durable_success(&ack)
    }
}

pub struct ReaderSession {
    ws: WebSocketStream<MaybeTlsStream<TcpStream>>,
    welcome: Value,
}

impl ReaderSession {
    pub async fn connect(url: &str) -> Result<Self, ReaderError> {
        let mut request = url
            .into_client_request()
            .map_err(|_| ReaderError::BadFrame)?;
        request.headers_mut().insert(
            "Sec-WebSocket-Protocol",
            "flux.json.v1".parse().expect("subprotocol"),
        );
        let (mut ws, _) = connect_async(request)
            .await
            .map_err(|_| ReaderError::BadFrame)?;
        let hello = json!({
            "op": "HELLO",
            "rid": "hello",
            "versions": [1],
            "client": "connect-f04"
        });
        ws.send(Message::Text(hello.to_string()))
            .await
            .map_err(|_| ReaderError::BadFrame)?;
        let welcome = read_json_until_op(&mut ws, "WELCOME").await?;
        Ok(Self { ws, welcome })
    }

    pub fn generation(&self) -> Option<&str> {
        self.welcome.get("generation").and_then(Value::as_str)
    }

    pub async fn subscribe_snapshot(
        &mut self,
        rid: &str,
        sid: &str,
        topic: &str,
    ) -> Result<(), ReaderError> {
        let frame = subscribe_snapshot(rid, sid, topic);
        self.ws
            .send(Message::Text(frame.to_string()))
            .await
            .map_err(|_| ReaderError::BadFrame)
    }

    pub async fn next_frame(&mut self) -> Result<Value, ReaderError> {
        loop {
            let message = self
                .ws
                .next()
                .await
                .ok_or(ReaderError::BadFrame)?
                .map_err(|_| ReaderError::BadFrame)?;
            if let Message::Text(text) = message {
                let value: Value =
                    serde_json::from_str(&text).map_err(|_| ReaderError::BadFrame)?;
                if value.get("op").and_then(Value::as_str) == Some("HEARTBEAT") {
                    continue;
                }
                return Ok(value);
            }
        }
    }
}

async fn read_json_until_op(
    ws: &mut WebSocketStream<MaybeTlsStream<TcpStream>>,
    op: &str,
) -> Result<Value, ReaderError> {
    loop {
        let message = ws
            .next()
            .await
            .ok_or(ReaderError::BadFrame)?
            .map_err(|_| ReaderError::BadFrame)?;
        if let Message::Text(text) = message {
            let value: Value = serde_json::from_str(&text).map_err(|_| ReaderError::BadFrame)?;
            if value.get("op").and_then(Value::as_str) == Some("HEARTBEAT") {
                continue;
            }
            if value.get("op").and_then(Value::as_str) == Some(op) {
                return Ok(value);
            }
            return Err(ReaderError::BadFrame);
        }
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
