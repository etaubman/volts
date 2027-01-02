//! Opt-in broker codecs. Each publisher or subscriber owns one connection.
//! Reuse a [Session] to reconnect with the same identity, a fresh binding,
//! and an application-confirmed replay position. Nothing is retried implicitly.
//!
//! One publication can be pending per connection. Dropping its future after
//! transmission leaves the publisher fenced. Reconcile the original producer
//! tuple and exact bytes on a new connection, including after a timeout.

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::fmt;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::{
    client::IntoClientRequest, protocol::WebSocketConfig, Message,
};
use tokio_tungstenite::{connect_async_with_config, MaybeTlsStream, WebSocketStream};
use volts_protocol::native::{
    decode_delivery, parse_control, Publish, PROTOBUF_SUBPROTOCOL, SBE_SUBPROTOCOL,
};
pub use volts_protocol::native::{Change, Floor};
use volts_protocol::{sbe_fixed, DEFAULT_LIMITS};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Profile {
    Sbe,
    Protobuf,
}

impl Profile {
    pub fn protocol(self) -> &'static str {
        match self {
            Self::Sbe => SBE_SUBPROTOCOL,
            Self::Protobuf => PROTOBUF_SUBPROTOCOL,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    Protocol,
    Transport,
    Rejected(String),
    /// The connection was lost or a trustworthy matching receipt was missing.
    Unknown,
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "native session: {self:?}")
    }
}
impl std::error::Error for Error {}

/// Approved application tuple for the separate `volts.sbe.v1` wire profile.
#[derive(Clone, Debug)]
pub struct FixedLayout {
    pub manifest_hash: String,
    pub schema_id: u16,
    pub template_id: u16,
    pub version: u16,
    pub block_length: u16,
}

impl FixedLayout {
    fn check_header(&self, body: &[u8]) -> Result<(), Error> {
        if body.is_empty() {
            return Ok(());
        }
        require(body.len() == 8 + usize::from(self.block_length))?;
        for (part, expected) in body[..8].chunks_exact(2).zip([
            self.block_length,
            self.template_id,
            self.schema_id,
            self.version,
        ]) {
            require(part == expected.to_le_bytes())?;
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FixedMetadata {
    pub previous_version: u64,
    pub ingest_ns: u64,
}

/// Immutable connection and schema settings. A credential is only sent
/// after the server selects the exact requested subprotocol.
#[derive(Clone)]
pub struct Session {
    url: String,
    profile: Profile,
    fixed: Option<FixedLayout>,
    topic: String,
    generation: u64,
    fingerprint: String,
    token: Option<String>,
    deadline: Duration,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Start {
    Snapshot,
    Live,
    /// Last offset applied by the application.
    After(u64),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Receipt {
    pub offset: u64,
    pub version: u64,
    pub achieved: Floor,
    pub duplicate: bool,
}

pub struct Publisher {
    wire: Wire,
    next: u64,
    floor: Floor,
    deadline: Duration,
    pending: bool,
}

pub struct Subscriber {
    wire: Wire,
    handle: u32,
    epoch: u64,
    next: u64,
    start: Start,
    cut: Option<u64>,
    last: u64,
    fenced: bool,
    metadata: Option<FixedMetadata>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Event {
    Begin {
        cut: u64,
    },
    End {
        cut: u64,
    },
    Row {
        offset: u64,
        version: u64,
        dseq: u64,
        change: Change,
        key: String,
        payload: Vec<u8>,
    },
}

struct Wire {
    fixed: Option<FixedLayout>,
    ws: WebSocketStream<MaybeTlsStream<TcpStream>>,
    topic: u32,
    max: usize,
    payload: usize,
    sent: u64,
    received: u64,
}

fn frame_cost(len: usize, masked: bool) -> u64 {
    let header = match len {
        0..=125 => 2,
        126..=65535 => 4,
        _ => 10,
    };
    len as u64 + header + if masked { 4 } else { 0 }
}

fn require(ok: bool) -> Result<(), Error> {
    ok.then_some(()).ok_or(Error::Protocol)
}

fn handle(value: &Value) -> Result<u32, Error> {
    value
        .as_u64()
        .and_then(|v| v.try_into().ok())
        .filter(|v| *v != 0)
        .ok_or(Error::Protocol)
}

fn decimal(value: &Value) -> Result<u64, Error> {
    let s = value.as_str().ok_or(Error::Protocol)?;
    require(!s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))?;
    s.parse().map_err(|_| Error::Protocol)
}

enum Incoming {
    Control(Value),
    Binary(Vec<u8>),
}

fn control(msg: Incoming) -> Result<Value, Error> {
    let Incoming::Control(v) = msg else {
        return Err(Error::Protocol);
    };
    if v["op"] == "ERROR" {
        return Err(Error::Rejected(
            v["code"].as_str().ok_or(Error::Protocol)?.to_owned(),
        ));
    }
    Ok(v)
}

impl Wire {
    fn restrict(&mut self, limits: &Value) -> Result<(), Error> {
        self.max = self.max.min(handle(&limits["maxFrameBytes"])? as usize);
        self.payload = self
            .payload
            .min(handle(&limits["maxPayloadBytes"])? as usize);
        Ok(())
    }

    async fn send(&mut self, message: Message) -> Result<(), Error> {
        let cost = frame_cost(message.len(), true);
        self.ws.send(message).await.map_err(|_| Error::Transport)?;
        self.sent = self.sent.saturating_add(cost);
        Ok(())
    }

    async fn receive(&mut self) -> Result<Incoming, Error> {
        loop {
            match self.ws.next().await {
                Some(Ok(Message::Ping(_))) => {
                    self.ws.flush().await.map_err(|_| Error::Transport)?
                }
                Some(Ok(Message::Pong(_))) => {}
                Some(Ok(Message::Text(s))) if s.len() <= self.max => {
                    self.received = self.received.saturating_add(frame_cost(s.len(), false));
                    let v = parse_control(&s, self.max).map_err(|_| Error::Protocol)?;
                    if v["op"] == "HEARTBEAT" {
                        continue;
                    }
                    return Ok(Incoming::Control(v));
                }
                Some(Ok(Message::Binary(bytes))) if bytes.len() <= self.max => {
                    self.received = self.received.saturating_add(frame_cost(bytes.len(), false));
                    return Ok(Incoming::Binary(bytes));
                }
                _ => return Err(Error::Transport),
            }
        }
    }
    async fn request(&mut self, request: Value, op: &str) -> Result<Value, Error> {
        let text = request.to_string();
        require(text.len() <= self.max)?;
        self.send(Message::Text(text)).await?;
        let v = control(self.receive().await?)?;
        require(v["op"] == op && v["rid"] == request["rid"])?;
        Ok(v)
    }
}

impl Session {
    pub fn new(
        url: &str,
        profile: Profile,
        topic: &str,
        generation: u64,
        fingerprint: &str,
    ) -> Self {
        Self {
            url: url.into(),
            profile,
            fixed: None,
            topic: topic.into(),
            generation,
            fingerprint: fingerprint.into(),
            token: None,
            deadline: Duration::from_secs(10),
        }
    }
    /// Use the kit's explicit fixed SBE dialect. No fallback to another profile.
    pub fn fixed_sbe(
        url: &str,
        topic: &str,
        generation: u64,
        layout_hash: &str,
        layout: FixedLayout,
    ) -> Self {
        let mut session = Self::new(url, Profile::Sbe, topic, generation, layout_hash);
        session.fixed = Some(layout);
        session
    }

    pub fn token(mut self, token: String) -> Self {
        self.token = Some(token);
        self
    }
    pub fn timeout(mut self, deadline: Duration) -> Self {
        self.deadline = deadline;
        self
    }

    async fn bind(&self, access: &str, floor: Floor) -> Result<Wire, Error> {
        let protocol = if self.fixed.is_some() {
            require(floor != Floor::Written)?;
            sbe_fixed::SUBPROTOCOL
        } else {
            self.profile.protocol()
        };
        let mut req = self
            .url
            .as_str()
            .into_client_request()
            .map_err(|_| Error::Protocol)?;
        req.headers_mut()
            .insert("sec-websocket-protocol", protocol.parse().unwrap());
        let max = DEFAULT_LIMITS.max_frame_bytes;
        let cfg = WebSocketConfig {
            max_frame_size: Some(max),
            max_message_size: Some(max),
            ..Default::default()
        };
        let (ws, response) = connect_async_with_config(req, Some(cfg), true)
            .await
            .map_err(|_| Error::Transport)?;
        let mut selected = response.headers().get_all("sec-websocket-protocol").iter();
        require(selected.next().is_some_and(|v| v == protocol) && selected.next().is_none())?;
        let mut wire = Wire {
            fixed: self.fixed.clone(),
            ws,
            topic: 0,
            max,
            payload: DEFAULT_LIMITS.max_payload_bytes,
            sent: 0,
            received: 0,
        };
        let mut caps = if self.fixed.is_some() {
            vec!["dx_extensions_v1", sbe_fixed::CAPABILITY]
        } else {
            vec!["codec_registry"]
        };
        if floor != Floor::Applied {
            caps.push("strict_receipt")
        }
        let mut hello = json!({"op":"HELLO","versions":[1],"rid":"hello","client":"volts-rust","capabilities":caps});
        if let Some(token) = &self.token {
            hello["token"] = json!(token)
        }
        let welcome = wire.request(hello, "WELCOME").await?;
        require(welcome["version"] == 1)?;
        wire.restrict(&welcome["limits"])?;
        let bound = if let Some(layout) = &self.fixed {
            let ext = &welcome["extensions"][sbe_fixed::CAPABILITY];
            require(
                ext["version"] == 1
                    && ext["headerLength"] == 8
                    && ext["byteOrder"] == "littleEndian",
            )?;
            let ops = ext["operations"].as_array().ok_or(Error::Protocol)?;
            let (mode, operation) = if access == "publish" {
                ("write", "PUBLISH")
            } else {
                ("read", "SUBSCRIBE")
            };
            require(ops.iter().any(|v| v == "BIND") && ops.iter().any(|v| v == operation))?;
            wire.restrict(&ext["limits"])?;
            if floor == Floor::Durable {
                let strict = &welcome["extensions"]["strict_receipt"];
                require(strict["version"] == 1 && strict["floor"] == "DURABLE")?;
            }
            let b = wire
                .request(
                    json!({"op":"BIND","rid":"bind","topic":self.topic,"access":mode,
                "manifestHash":layout.manifest_hash,"layoutHash":self.fingerprint}),
                    "BOUND",
                )
                .await?;
            require(
                b["manifestHash"] == layout.manifest_hash
                    && b["layoutHash"] == self.fingerprint
                    && b["partition"] == 0
                    && b["schemaId"] == layout.schema_id
                    && b["templateId"] == layout.template_id
                    && b["version"] == layout.version
                    && b["blockLength"] == layout.block_length,
            )?;
            wire.restrict(&b["limits"])?;
            b
        } else {
            require(
                welcome["native"]["protocol"] == protocol && welcome["native"]["version"] == 1,
            )?;
            let b = wire
                .request(
                    json!({"op":"BIND","rid":"bind","topic":self.topic,"access":access,
                    "generation":self.generation,"fingerprint":self.fingerprint}),
                    "BOUND",
                )
                .await?;
            require(b["fingerprint"] == self.fingerprint)?;
            b
        };
        require(bound["topic"] == self.topic && bound["generation"] == self.generation)?;
        require(floor == Floor::Applied || bound["journaled"] == true)?;
        wire.topic = handle(&bound["topicHandle"])?;
        Ok(wire)
    }

    pub async fn publisher(&self, floor: Floor) -> Result<Publisher, Error> {
        let wire = timeout(self.deadline, self.bind("publish", floor))
            .await
            .map_err(|_| Error::Transport)??;
        Ok(Publisher {
            wire,
            floor,
            next: 1,
            deadline: self.deadline,
            pending: false,
        })
    }
    pub async fn subscriber(
        &self,
        start: Start,
        predicate: Option<&Value>,
    ) -> Result<Subscriber, Error> {
        timeout(self.deadline, async {
            let mut wire = self.bind("subscribe", Floor::Applied).await?;
            let mut req = json!({"op":"SUBSCRIBE","rid":"sub","sid":"s","topicHandle":wire.topic});
            match start {
                Start::Live => req["mode"] = json!("live"),
                Start::Snapshot => req["mode"] = json!("snapshot_live"),
                Start::After(pos) => req["bookmark"] = json!(pos.to_string()),
            }
            if let Some(p) = predicate {
                req["where"] = p.clone()
            }
            let op = if self.fixed.is_some() {
                "SUB_BOUND"
            } else {
                "ACCEPTED"
            };
            let v = wire.request(req, op).await?;
            require(v["sid"] == "s")?;
            let handle = handle(&v["subHandle"])?;
            let epoch = v["epoch"]
                .as_u64()
                .filter(|v| *v != 0)
                .ok_or(Error::Protocol)?;
            require(self.fixed.is_none() || u32::try_from(epoch).is_ok())?;
            let last = if let Start::After(pos) = start {
                pos
            } else {
                0
            };
            Ok(Subscriber {
                wire,
                handle,
                epoch,
                next: 1,
                start,
                cut: None,
                last,
                fenced: false,
                metadata: None,
            })
        })
        .await
        .map_err(|_| Error::Transport)?
    }
}

impl Publisher {
    /// Estimated (sent, received) bytes including JSON controls and single-frame
    /// WebSocket headers. HTTP handshake and Ping/Pong traffic are excluded.
    pub fn wire_bytes(&self) -> (u64, u64) {
        (self.wire.sent, self.wire.received)
    }

    /// Replace a row, or delete it with an empty payload. Caller retains
    /// ownership of the original bytes and producer identity for reconciliation.
    pub async fn publish(
        &mut self,
        key: &str,
        payload: &[u8],
        producer: (&str, u64),
        expected_version: Option<u64>,
    ) -> Result<Receipt, Error> {
        if self.pending {
            return Err(Error::Unknown);
        }
        require(payload.len() <= self.wire.payload)?;
        let correlation = self.next;
        self.next = correlation.checked_add(1).ok_or(Error::Protocol)?;
        let publish = Publish {
            topic_handle: self.wire.topic,
            correlation,
            producer: Some(producer),
            expected_version,
            floor: self.floor,
            key,
            payload,
        };
        let bytes = if let Some(layout) = &self.wire.fixed {
            layout.check_header(payload)?;
            sbe_fixed::encode_publish(&publish, self.wire.max)
        } else {
            publish.encode(self.wire.max)
        }
        .map_err(|_| Error::Protocol)?;
        self.pending = true;
        let result = timeout(self.deadline, async {
            self.wire
                .send(Message::Binary(bytes))
                .await
                .map_err(|_| Error::Unknown)?;
            let msg = self.wire.receive().await.map_err(|_| Error::Unknown)?;
            let Incoming::Control(v) = msg else {
                return Err(Error::Unknown);
            };
            if decimal(&v["rid"]) != Ok(correlation) {
                return Err(Error::Unknown);
            }
            if v["op"] == "ERROR" {
                let code = v["code"].as_str().ok_or(Error::Unknown)?;
                if code.is_empty() || code.contains("UNKNOWN") || v["retryable"] != false {
                    return Err(Error::Unknown);
                }
                return Err(Error::Rejected(code.to_owned()));
            }
            if v["op"] == "ACK" {
                if let Some(level @ ("REJECTED" | "UNCHANGED")) = v["level"].as_str() {
                    return Err(Error::Rejected(level.into()));
                }
            }
            if v["op"] != "ACK" || v["level"] != "APPLIED" {
                return Err(Error::Unknown);
            }
            let achieved = match v["achieved"].as_str() {
                Some("APPLIED") => Floor::Applied,
                Some("WRITTEN") => Floor::Written,
                Some("DURABLE") => Floor::Durable,
                _ => return Err(Error::Unknown),
            };
            let offset = decimal(&v["offset"]).map_err(|_| Error::Unknown)?;
            let version = decimal(&v["version"]).map_err(|_| Error::Unknown)?;
            if achieved < self.floor || offset == 0 || version != offset {
                return Err(Error::Unknown);
            }
            let duplicate = match v.get("duplicate") {
                None => false,
                Some(value) => value.as_bool().ok_or(Error::Unknown)?,
            };
            Ok(Receipt {
                offset,
                version,
                achieved,
                duplicate,
            })
        })
        .await
        .unwrap_or(Err(Error::Unknown));
        self.pending = matches!(result, Err(Error::Unknown));
        result
    }
}

impl Subscriber {
    /// Estimated (sent, received) bytes including JSON controls and single-frame
    /// WebSocket headers. HTTP handshake and Ping/Pong traffic are excluded.
    pub fn wire_bytes(&self) -> (u64, u64) {
        (self.wire.sent, self.wire.received)
    }

    /// Additional metadata for the latest successfully received fixed-profile row.
    /// Returns None after a stream boundary or on other profiles.
    pub fn fixed_metadata(&self) -> Option<FixedMetadata> {
        self.metadata
    }

    /// Each event owns its payload. On an interrupted read or protocol error,
    /// reconnect with the last applied position, never a received-only offset.
    pub async fn receive(&mut self) -> Result<Event, Error> {
        require(!self.fenced)?;
        self.fenced = true;
        self.metadata = None;
        let event = self.read().await?;
        self.fenced = false;
        Ok(event)
    }

    async fn read(&mut self) -> Result<Event, Error> {
        let msg = self.wire.receive().await?;
        if let Incoming::Binary(bytes) = msg {
            let (d, meta) = if let Some(layout) = &self.wire.fixed {
                let frame = sbe_fixed::decode_delivery(&bytes, self.wire.max)
                    .map_err(|_| Error::Protocol)?;
                layout.check_header(frame.row.payload)?;
                (
                    frame.row,
                    Some(FixedMetadata {
                        previous_version: frame.previous_version,
                        ingest_ns: frame.ingest_ns,
                    }),
                )
            } else {
                (
                    decode_delivery(&bytes, self.wire.max).map_err(|_| Error::Protocol)?,
                    None,
                )
            };
            require(
                d.topic_handle == self.wire.topic
                    && d.sub_handle == self.handle
                    && d.epoch == self.epoch
                    && d.version == d.offset
                    && d.dseq == self.next
                    && d.payload.len() <= self.wire.payload,
            )?;
            if self.start == Start::Snapshot {
                require(
                    d.change == Change::Snapshot && self.cut.is_some_and(|cut| d.offset <= cut),
                )?;
            } else {
                require(d.change != Change::Snapshot && d.offset > self.last)?;
                if matches!(self.start, Start::After(_)) {
                    require(self.cut.is_some_and(|cut| d.offset <= cut))?;
                }
                self.last = d.offset;
            }
            self.next = self.next.checked_add(1).ok_or(Error::Protocol)?;
            self.metadata = meta;
            return Ok(Event::Row {
                offset: d.offset,
                version: d.version,
                dseq: d.dseq,
                change: d.change,
                key: d.key.to_owned(),
                payload: d.payload.to_vec(),
            });
        }
        let v = control(msg)?;
        require(v["sid"] == "s" && v["epoch"] == self.epoch)?;
        let cut = decimal(&v["cut"])?;
        let (begin, end) = match self.start {
            Start::Snapshot => ("SNAPSHOT_BEGIN", "SNAPSHOT_END"),
            Start::After(_) => ("REPLAY_BEGIN", "REPLAY_END"),
            Start::Live => return Err(Error::Protocol),
        };
        if self.cut.is_none() {
            require(v["op"] == begin && cut >= self.last)?;
            self.cut = Some(cut);
            Ok(Event::Begin { cut })
        } else {
            require(
                v["op"] == end && self.cut == Some(cut) && decimal(&v["count"])? == self.next - 1,
            )?;
            self.start = Start::Live;
            self.last = cut;
            self.cut = None;
            Ok(Event::End { cut })
        }
    }
}
