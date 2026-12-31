//! One JSON WebSocket session that follows the Volts leader.
//!
//! [`FailoverClient`] tries a broker's `leaderWs` hint before configured
//! endpoints on the next round of discovery. Each `HELLO` carries the highest
//! leader epoch observed so far. Only a primary can complete discovery.
//!
//! # Resuming subscriptions
//!
//! After a disconnect or `NOT_LEADER`, the client restores subscriptions
//! before retrying writes. Each bookmark covers the changes already queued
//! for that subscription. The queue survives reconnection, so replay skips
//! offsets at or below the bookmark. If a new leader resumes from an earlier
//! position, [`Event::Diverged`] marks the change of history. Rebuild any
//! application state that depended on the discarded suffix.
//!
//! # Retrying writes
//!
//! [`FailoverClient::publish`] waits for one receipt. To pipeline writes,
//! pair [`FailoverClient::submit`] with [`FailoverClient::next_outcome`].
//! The client retries unanswered writes in sequence order with their original
//! `producerId` and `producerSeq`. A broker that still remembers the sequence
//! can return its original offset. A promoted replica missing that write can
//! apply it for the first time on its own history.
//!
//! Creating another client assigns a new producer ID. Before issuing a fresh
//! write after a lost receipt, reconcile the original outcome.

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{FutureExt, SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::Notify;
use tokio::time::Instant;
use tokio_tungstenite::{connect_async, tungstenite::Message, MaybeTlsStream, WebSocketStream};

type Ws = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

/// Publisher acknowledgment: logical offset and achieved durability.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishAck {
    /// Commit position on this topic, also carried by the resulting change.
    pub offset: u64,
    /// Durability reported by the broker. Older replies default to `APPLIED`.
    pub achieved: String,
}

/// Where and how patiently to look for the leader.
#[derive(Debug, Clone)]
pub struct FailoverConfig {
    /// Client WebSocket URLs (`ws://host:port/v1/ws`) of every broker that may lead.
    pub endpoints: Vec<String>,
    /// Give up looking for a leader after this long.
    pub failover_timeout: Duration,
    /// Pause between rounds over the endpoints.
    pub retry_every: Duration,
    /// Per-connection and per-request timeout.
    pub request_timeout: Duration,
    /// Bearer token sent in `HELLO` (brokers with auth configured require one).
    pub token: Option<String>,
    /// Most writes awaiting an answer; also the most answered writes held for
    /// [`FailoverClient::next_outcome`]. Keep it below the broker's window of recent
    /// producer sequences (16,384 per topic), or a retry may no longer be recognized.
    pub max_outstanding: usize,
    /// Most encoded bytes awaiting an answer (a single larger write is sent on its own).
    pub max_outstanding_bytes: usize,
    /// Most undelivered [`Event`]s held before writes are refused with
    /// [`ClientError::Backlogged`].
    pub max_events: usize,
    /// WebSocket text frames to queue before flushing the sink (1 flushes every send).
    pub max_send_batch: usize,
    /// Encoded bytes to queue before flushing the sink.
    pub max_send_batch_bytes: usize,
    /// Oldest queued frame age that forces a flush.
    pub max_send_batch_age: Duration,
    /// Concurrent in-flight `SUBSCRIBE` frames during leader recovery (`1` is serial).
    pub subscribe_pipeline: usize,
}

impl FailoverConfig {
    /// Start with a 15-second discovery budget and 5-second request timeout.
    /// The write window defaults to 256 requests and 4 MiB of encoded data.
    pub fn new(endpoints: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self {
            endpoints: endpoints.into_iter().map(Into::into).collect(),
            failover_timeout: Duration::from_secs(15),
            retry_every: Duration::from_millis(100),
            request_timeout: Duration::from_secs(5),
            token: None,
            max_outstanding: 256,
            max_outstanding_bytes: 4 << 20,
            max_events: 65_536,
            max_send_batch: 8,
            max_send_batch_bytes: 64 << 10,
            max_send_batch_age: Duration::from_millis(2),
            subscribe_pipeline: 8,
        }
    }

    /// Supply a credential for every handshake, including broker redirects.
    /// Only use trusted brokers and secure the transport carrying the token.
    pub fn with_token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into());
        self
    }
}

/// Errors surfaced by session operations. A missing receipt alone cannot
/// establish whether a broker committed the write.
#[derive(Debug)]
pub enum ClientError {
    /// No broker accepted this client as leader within `failover_timeout`.
    NoLeader(String),
    /// The request was refused (an `ERROR` frame or a locally detected duplicate ID).
    Rejected(Value),
    /// A request deadline elapsed before an answer arrived.
    Timeout(&'static str),
    /// Authentication failed or was revoked (`AUTH_FAILED`, `AUTH_REVOKED`,
    /// `NOT_ENTITLED`); failing over cannot help, so the client stops retrying.
    AuthRevoked(Value),
    /// The caller must collect what is already here (events or write outcomes) before this
    /// client takes in more. The write was not sent.
    Backlogged(&'static str),
}

impl fmt::Display for ClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoLeader(why) => write!(f, "no leader reachable: {why}"),
            Self::Rejected(err) => write!(f, "rejected: {err}"),
            Self::Timeout(what) => write!(f, "timed out waiting for {what}"),
            Self::AuthRevoked(err) => write!(f, "not authorized: {err}"),
            Self::Backlogged(what) => write!(f, "too many uncollected {what}"),
        }
    }
}

impl std::error::Error for ClientError {}

/// A delivered change, or a change of leader.
#[derive(Debug, Clone, PartialEq)]
pub enum Event {
    /// A matching document. Replace the current value for this key.
    Upsert {
        sid: String,
        key: String,
        offset: u64,
        data: Value,
    },
    /// Remove the key from this subscription's view. A `FILTER_EXIT` leaves
    /// the document on the topic for subscribers whose filters still match.
    Remove {
        sid: String,
        key: String,
        offset: u64,
        reason: String,
    },
    /// Discovery finished and the client retried its pending writes. A
    /// subscription refused during restoration is no longer active.
    FailedOver { leader: String, epoch: u64 },
    /// The new leader's history ends at `resumed_after`, before offsets this subscription
    /// already delivered (up to `delivered`); delivery continues from the new history.
    Diverged {
        sid: String,
        delivered: u64,
        resumed_after: u64,
    },
    /// The broker ended this subscription because its entitlement was revoked.
    Revoked { sid: String, reason: String },
}

/// How one submitted write ended.
#[derive(Debug)]
pub struct WriteOutcome {
    /// Sequence returned by [`FailoverClient::submit`].
    pub seq: u64,
    /// The committed offset, or why the leader refused it.
    pub result: Result<PublishAck, ClientError>,
    /// The leader had already applied this write; `result` holds the original offset.
    pub duplicate: bool,
    /// Times it was sent.
    pub attempts: u32,
    /// From submission to this answer.
    pub age: Duration,
}

/// A write that has been sent and not answered.
struct Pending {
    frame: String,
    submitted: Instant,
    /// When the current leader was sent it.
    sent: Instant,
    attempts: u32,
}

/// Where a new subscription starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Start {
    /// Only changes after the current head.
    Now,
    /// Replay every change after this offset (`0`: from the oldest retained), then live.
    After(u64),
}

struct Subscription {
    topic: String,
    filter: Option<String>,
    /// Inclusive bookmark. A `Start::Now` subscription learns it at replay start.
    after: Option<u64>,
}

// A redirected initial SUBSCRIBE still has a caller waiting for its reply.
// Keep the refusal separate from the result of restoring the rest of the session.
struct InitialSubscription<'a> {
    sid: &'a str,
    refusal: Option<Value>,
}

struct Conn<S = MaybeTlsStream<tokio::net::TcpStream>> {
    write: SplitSink<WebSocketStream<S>, Message>,
    read: SplitStream<WebSocketStream<S>>,
    /// Text frames read while a send was blocked.
    inbox: VecDeque<String>,
    queued_sends: usize,
    queued_bytes: usize,
    queued_since: Option<Instant>,
    #[cfg(test)]
    flush_count: u64,
}

impl<S: AsyncRead + AsyncWrite + Unpin> Conn<S> {
    fn new(ws: WebSocketStream<S>) -> Self {
        let (write, read) = ws.split();
        Self {
            write,
            read,
            inbox: VecDeque::new(),
            queued_sends: 0,
            queued_bytes: 0,
            queued_since: None,
            #[cfg(test)]
            flush_count: 0,
        }
    }

    fn should_flush(&self, max_frames: usize, max_bytes: usize, max_age: Duration) -> bool {
        self.queued_sends == 0
            || self.queued_sends >= max_frames
            || self.queued_bytes >= max_bytes
            || self.queued_since.is_some_and(|t| t.elapsed() >= max_age)
    }

    fn note_queued(&mut self, bytes: usize) {
        self.queued_sends += 1;
        self.queued_bytes += bytes;
        if self.queued_since.is_none() {
            self.queued_since = Some(Instant::now());
        }
    }

    fn clear_queued(&mut self) {
        self.queued_sends = 0;
        self.queued_bytes = 0;
        self.queued_since = None;
    }

    /// Flush the sink while polling reads (cancel-safe with respect to queued frames).
    async fn flush_sink(&mut self) -> Result<(), Lost> {
        if self.queued_sends == 0 {
            return Ok(());
        }
        let flush = self.write.flush();
        tokio::pin!(flush);
        loop {
            tokio::select! {
                biased;
                flushed = &mut flush => {
                    flushed.map_err(|_| Lost(None))?;
                    self.clear_queued();
                    #[cfg(test)]
                    {
                        self.flush_count += 1;
                    }
                    return Ok(());
                }
                msg = self.read.next() => match msg {
                    Some(Ok(Message::Text(t))) => self.inbox.push_back(t),
                    Some(Ok(Message::Close(_)) | Err(_)) | None => return Err(Lost(None)),
                    Some(Ok(_)) => {}
                },
            }
        }
    }

    /// Queue `text` on the sink, flushing per batch limits or when `force_flush` is set.
    /// Reading proceeds in parallel so a blocked broker write cannot starve ingress.
    async fn send(
        &mut self,
        text: String,
        max_frames: usize,
        max_bytes: usize,
        max_age: Duration,
        force_flush: bool,
    ) -> Result<(), Lost> {
        let frame_len = text.len();
        if force_flush && self.queued_sends > 0 {
            self.flush_sink().await?;
        }
        let send = self.write.send(Message::Text(text));
        tokio::pin!(send);
        loop {
            tokio::select! {
                biased;
                sent = &mut send => {
                    sent.map_err(|_| Lost(None))?;
                    self.note_queued(frame_len);
                    if force_flush || self.should_flush(max_frames, max_bytes, max_age) {
                        self.flush_sink().await?;
                    }
                    return Ok(());
                }
                msg = self.read.next() => match msg {
                    Some(Ok(Message::Text(t))) => self.inbox.push_back(t),
                    Some(Ok(Message::Close(_)) | Err(_)) | None => return Err(Lost(None)),
                    Some(Ok(_)) => {}
                },
            }
        }
    }

    /// Next text frame; `None` once the connection is gone. Cancel-safe.
    async fn next(&mut self) -> Option<String> {
        if let Some(t) = self.inbox.pop_front() {
            return Some(t);
        }
        loop {
            match self.read.next().await {
                Some(Ok(Message::Text(t))) => return Some(t),
                Some(Ok(Message::Close(_)) | Err(_)) | None => return None,
                Some(Ok(_)) => {}
            }
        }
    }
}

/// The connection was lost or the broker stopped leading; `Some` names the next leader.
#[derive(Debug)]
struct Lost(Option<String>);

/// A single producer and its subscriptions, driven by the caller.
///
/// Awaiting an operation advances the session. A call waiting for a receipt
/// can also queue subscriber events, and a call reading events can settle
/// pending writes. Drain both queues when publishing and subscribing together.
/// Dropping this value discards local bookmarks and pending outcomes.
pub struct FailoverClient {
    config: FailoverConfig,
    ws: Option<Conn>,
    leader: String,
    epoch: u64,
    subs: BTreeMap<String, Subscription>,
    events: VecDeque<Event>,
    extensions: Option<Value>,
    next_rid: u64,
    producer_id: String,
    /// Sequence of the last logical publish (`producerSeq`).
    producer_seq: u64,
    /// Unanswered writes by `producerSeq`.
    outstanding: BTreeMap<u64, Pending>,
    outstanding_bytes: usize,
    /// Answered writes nobody collected yet.
    outcomes: VecDeque<WriteOutcome>,
    /// Woken when unanswered writes shrink and the write window may have room.
    credit_notify: Arc<Notify>,
    /// A broker refused this client's credential in `HELLO`.
    auth_refused: Option<Value>,
    #[cfg(test)]
    answer_searches: u64,
}

fn is_auth_error(frame: &Value) -> bool {
    matches!(
        frame["code"].as_str(),
        Some("AUTH_FAILED" | "AUTH_REVOKED" | "NOT_ENTITLED")
    )
}

/// A producer id unique to this client instance.
fn new_producer_id() -> String {
    static INSTANCE: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    format!(
        "fo-{:x}-{nanos:x}-{}",
        std::process::id(),
        INSTANCE.fetch_add(1, Ordering::Relaxed)
    )
}

impl FailoverClient {
    /// Search for a primary and establish a new producer identity.
    ///
    /// An authentication refusal ends discovery immediately. Otherwise the
    /// search shares one [`FailoverConfig::failover_timeout`] across attempts.
    pub async fn connect(config: FailoverConfig) -> Result<Self, ClientError> {
        Self::open(config, None).await
    }

    /// Offer negotiated JSON reads and queries on every connection, including failover.
    pub async fn connect_dx(config: FailoverConfig) -> Result<Self, ClientError> {
        Self::open(config, Some(Value::Null)).await
    }

    async fn open(config: FailoverConfig, extensions: Option<Value>) -> Result<Self, ClientError> {
        let mut client = Self {
            config,
            ws: None,
            leader: String::new(),
            epoch: 0,
            subs: BTreeMap::new(),
            events: VecDeque::new(),
            extensions,
            next_rid: 1,
            producer_id: new_producer_id(),
            producer_seq: 0,
            outstanding: BTreeMap::new(),
            outstanding_bytes: 0,
            outcomes: VecDeque::new(),
            credit_notify: Arc::new(Notify::new()),
            auth_refused: None,
            #[cfg(test)]
            answer_searches: 0,
        };
        client.find_leader(None, None).await?;
        client.events.clear();
        Ok(client)
    }

    /// Accepted extension versions from the current leader.
    pub fn supports(&self, name: &str) -> bool {
        self.extensions
            .as_ref()
            .is_some_and(|ext| ext[name]["version"] == 1)
    }

    /// Bind data-plane operations to one topic.
    pub fn topic(&mut self, name: impl Into<String>) -> crate::dx::Topic<'_> {
        crate::dx::Topic::new(self, name.into())
    }

    /// Send a negotiated read. Delivery frames continue to use the session event queue.
    pub async fn read_request(&mut self, mut frame: Value) -> Result<Value, ClientError> {
        let (cap, response) = match frame["op"].as_str() {
            Some("GET") => ("dx_read_v1", "GET_RESULT"),
            Some("GET_MANY") => ("dx_read_v1", "GET_MANY_RESULT"),
            Some("COUNT") => ("dx_read_v1", "COUNT_RESULT"),
            Some("DESCRIBE_TOPIC") => ("dx_read_v1", "TOPIC_DESCRIPTION"),
            Some("EXPLAIN_QUERY") => ("dx_query_v1", "QUERY_EXPLAIN"),
            Some("QUERY_AS_OF") => ("dx_history_v1", "QUERY_PAGE"),
            Some("QUERY" | "QUERY_NEXT") => ("dx_query_v1", "QUERY_PAGE"),
            Some("QUERY_CANCEL") => ("dx_query_v1", "ACK"),
            _ => {
                return Err(ClientError::Rejected(
                    json!({"code":"UNSUPPORTED_CAPABILITY"}),
                ))
            }
        };
        if self.ws.is_none() {
            self.find_leader(None, None).await?;
        }
        if !self.supports(cap) {
            return Err(ClientError::Rejected(
                json!({"code":"UNSUPPORTED_CAPABILITY","capability":cap}),
            ));
        }
        let rid = self.rid();
        frame["rid"] = json!(rid);
        let reply = self
            .request(&frame, &rid)
            .await
            .map_err(|_| ClientError::Timeout("read"))?;
        if reply["op"] != response {
            return Err(ClientError::Rejected(reply));
        }
        Ok(reply)
    }

    /// Client URL of the current leader.
    pub fn leader(&self) -> &str {
        &self.leader
    }

    /// Highest leader epoch seen.
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// Producer id sent with every publish (`producerId`).
    pub fn producer_id(&self) -> &str {
        &self.producer_id
    }

    /// Current resume position for `sid`, including events waiting in the queue.
    ///
    /// This can advance before [`Self::next_event`] returns a change. Persist
    /// the event's own offset after processing it to checkpoint application
    /// progress. An unknown subscription or a pending `NOW` start returns `None`.
    pub fn delivered(&self, sid: &str) -> Option<u64> {
        self.subs.get(sid).and_then(|s| s.after)
    }

    /// Start a filtered or unfiltered change stream and restore it on failover.
    ///
    /// Each active subscription needs a distinct `sid`. Success means the
    /// broker accepted the request. Read replayed and live changes through
    /// [`Self::next_event`]. [`Start::After`] excludes the supplied offset.
    pub async fn subscribe(
        &mut self,
        sid: &str,
        topic: &str,
        filter: Option<&str>,
        start: Start,
    ) -> Result<(), ClientError> {
        // Replacing an active entry before the broker rejects a duplicate would
        // also discard the original subscription's bookmark and queued updates.
        if self.subs.contains_key(sid) {
            return Err(ClientError::Rejected(json!({
                "op": "ERROR", "sid": sid, "code": "BAD_SCHEMA",
                "message": "duplicate sid", "retryable": false
            })));
        }
        self.subs.insert(
            sid.to_string(),
            Subscription {
                topic: topic.to_string(),
                filter: filter.map(str::to_string),
                after: match start {
                    Start::Now => None,
                    Start::After(n) => Some(n),
                },
            },
        );
        let refusal = match self.send_subscribe(sid).await {
            Ok(()) => return Ok(()),
            Err(Ok(err)) => err,
            Err(Err(Lost(hint))) => {
                let mut initial = InitialSubscription { sid, refusal: None };
                let result = self.find_leader(hint, Some(&mut initial)).await;
                if let Some(err) = initial.refusal {
                    err
                } else {
                    if result.is_err() {
                        self.subs.remove(sid);
                    }
                    return result;
                }
            }
        };
        self.subs.remove(sid);
        Err(if is_auth_error(&refusal) {
            ClientError::AuthRevoked(refusal)
        } else {
            ClientError::Rejected(refusal)
        })
    }

    /// Upsert `data` at `key`; returns the committed offset and achieved receipt level.
    pub async fn publish(
        &mut self,
        topic: &str,
        key: &str,
        data: Value,
    ) -> Result<PublishAck, ClientError> {
        let seq = self.submit(topic, key, data).await?;
        self.answer(seq).await
    }

    /// Delete `key`; returns the committed offset and achieved receipt level.
    pub async fn delete(&mut self, topic: &str, key: &str) -> Result<PublishAck, ClientError> {
        let seq = self.submit_delete(topic, key).await?;
        self.answer(seq).await
    }

    /// Return the next queued event or wait for a new one.
    ///
    /// An idle wait returns `Ok(None)`. If the connection fails during the
    /// wait, leader discovery uses its own timeout and can outlast `wait`.
    pub async fn next_event(&mut self, wait: Duration) -> Result<Option<Event>, ClientError> {
        let deadline = Instant::now() + wait;
        loop {
            if let Some(ev) = self.events.pop_front() {
                return Ok(Some(ev));
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if !self.drive(left).await? && left.is_zero() {
                return Ok(None);
            }
        }
    }

    /// Queue an upsert and return its producer sequence.
    ///
    /// Keep the sequence until [`Self::next_outcome`] yields its result. A
    /// full write window waits for credit. If uncollected events or outcomes
    /// block submission, [`ClientError::Backlogged`] leaves this write unsent.
    /// A refused write does not prevent later writes from being applied.
    pub async fn submit(
        &mut self,
        topic: &str,
        key: &str,
        data: Value,
    ) -> Result<u64, ClientError> {
        self.send_write(json!({"op": "PUBLISH", "topic": topic, "key": key, "data": data}))
            .await
    }

    /// [`submit`](Self::submit) for a delete of `key`.
    pub async fn submit_delete(&mut self, topic: &str, key: &str) -> Result<u64, ClientError> {
        self.send_write(json!({"op": "PUBLISH", "topic": topic, "key": key, "delete": true}))
            .await
    }

    /// Queue many upserts or deletes, sharing one flush group. Each item reserves its own
    /// producer sequence before any wire I/O. Sequences already returned remain outstanding
    /// if a later item errors. Flushes once at the end of the group (and before waiting for
    /// write-window credit between items).
    pub async fn submit_many(
        &mut self,
        items: impl IntoIterator<Item = (impl AsRef<str>, impl AsRef<str>, Value)>,
    ) -> Result<Vec<u64>, ClientError> {
        let mut seqs = Vec::new();
        for (topic, key, data) in items {
            let seq = self
                .reserve_write(json!({
                    "op": "PUBLISH",
                    "topic": topic.as_ref(),
                    "key": key.as_ref(),
                    "data": data,
                }))
                .await?;
            seqs.push(seq);
        }
        self.flush_pending_writes(true).await?;
        Ok(seqs)
    }

    /// Like [`submit_many`](Self::submit_many) but each triple uses `delete: true` instead of `data`.
    pub async fn submit_many_delete(
        &mut self,
        items: impl IntoIterator<Item = (impl AsRef<str>, impl AsRef<str>)>,
    ) -> Result<Vec<u64>, ClientError> {
        let mut seqs = Vec::new();
        for (topic, key) in items {
            let seq = self
                .reserve_write(json!({
                    "op": "PUBLISH",
                    "topic": topic.as_ref(),
                    "key": key.as_ref(),
                    "delete": true,
                }))
                .await?;
            seqs.push(seq);
        }
        self.flush_pending_writes(true).await?;
        Ok(seqs)
    }

    /// Collect a completed write, including a broker refusal in [`WriteOutcome::result`].
    ///
    /// `Ok(None)` means there is no outstanding work or the wait elapsed.
    /// A zero wait polls immediately available frames. Reconnection has its
    /// own timeout. On a session error, unanswered writes remain available
    /// for retry until [`Self::abandon_outstanding`] or client drop.
    pub async fn next_outcome(
        &mut self,
        wait: Duration,
    ) -> Result<Option<WriteOutcome>, ClientError> {
        let deadline = Instant::now() + wait;
        loop {
            if let Some(done) = self.outcomes.pop_front() {
                return Ok(Some(done));
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if self.outstanding.is_empty() {
                return Ok(None);
            }
            self.events_have_room()?;
            if !self.drive(left).await? && left.is_zero() {
                return Ok(None);
            }
        }
    }

    /// Count unanswered writes. This excludes completed outcomes still waiting
    /// for [`Self::next_outcome`], so track submitted sequences until collected.
    pub fn outstanding(&self) -> usize {
        self.outstanding.len()
    }

    /// Stop retrying every unanswered write and return their sequences. Whether they were
    /// applied is unknown.
    pub fn abandon_outstanding(&mut self) -> Vec<u64> {
        self.outstanding_bytes = 0;
        let seqs = std::mem::take(&mut self.outstanding)
            .into_keys()
            .collect::<Vec<_>>();
        if !seqs.is_empty() {
            self.credit_notify.notify_waiters();
        }
        seqs
    }

    fn release_write_credit(&mut self) {
        self.credit_notify.notify_waiters();
    }

    fn events_have_room(&self) -> Result<(), ClientError> {
        if self.events.len() >= self.config.max_events {
            return Err(ClientError::Backlogged("events"));
        }
        Ok(())
    }

    fn window_has_room(&self, bytes: usize) -> bool {
        // An oversized write can make progress alone. Applying the byte
        // limit to an empty window would leave it waiting for nonexistent credit.
        self.outstanding.is_empty()
            || (self.outstanding.len() < self.config.max_outstanding
                && self.outstanding_bytes + bytes <= self.config.max_outstanding_bytes)
    }

    fn send_batch_limits(&self) -> (usize, usize, Duration) {
        (
            self.config.max_send_batch.max(1),
            self.config.max_send_batch_bytes.max(1),
            self.config.max_send_batch_age,
        )
    }

    async fn ws_send(&mut self, text: String, force_flush: bool) -> Result<(), Lost> {
        let (frames, bytes, age) = self.send_batch_limits();
        match self.ws.as_mut() {
            Some(conn) => conn.send(text, frames, bytes, age, force_flush).await,
            None => Err(Lost(None)),
        }
    }

    async fn flush_ws(&mut self) -> Result<(), Lost> {
        match self.ws.as_mut() {
            Some(conn) => conn.flush_sink().await,
            None => Ok(()),
        }
    }

    /// Reserve credit for one logical write under this client's next sequence.
    async fn reserve_write(&mut self, mut frame: Value) -> Result<u64, ClientError> {
        let seq = self.producer_seq + 1;
        frame["rid"] = json!(write_rid(seq));
        frame["producerId"] = json!(self.producer_id);
        frame["producerSeq"] = json!(seq);
        let frame = frame.to_string();
        loop {
            self.events_have_room()?;
            if self.outcomes.len() >= self.config.max_outstanding {
                return Err(ClientError::Backlogged("write outcomes"));
            }
            if self.window_has_room(frame.len()) {
                break;
            }
            let _ = self.flush_ws().await;
            let credit = self.credit_notify.clone();
            tokio::select! {
                biased;
                _ = credit.notified() => {}
                r = self.drive(self.config.request_timeout) => {
                    r?;
                }
            }
        }
        self.producer_seq = seq;
        self.outstanding_bytes += frame.len();
        let now = Instant::now();
        self.outstanding.insert(
            seq,
            Pending {
                frame,
                submitted: now,
                sent: now,
                attempts: 0,
            },
        );
        Ok(seq)
    }

    /// Send a reserved write to the current leader when connected.
    async fn transmit_reserved(&mut self, seq: u64, force_flush: bool) -> Result<(), ClientError> {
        let Some(p) = self.outstanding.get(&seq) else {
            return Ok(());
        };
        if p.attempts > 0 {
            return Ok(());
        }
        let frame = p.frame.clone();
        match self.ws_send(frame, force_flush).await {
            Ok(()) => {
                if let Some(p) = self.outstanding.get_mut(&seq) {
                    p.attempts = 1;
                    p.sent = Instant::now();
                }
            }
            Err(_) => self.ws = None,
        }
        Ok(())
    }

    /// Transmit every reserved write that has not left the client yet, then flush.
    async fn flush_pending_writes(&mut self, force_flush: bool) -> Result<(), ClientError> {
        let seqs: Vec<u64> = self
            .outstanding
            .iter()
            .filter(|(_, p)| p.attempts == 0)
            .map(|(s, _)| *s)
            .collect();
        for seq in seqs {
            self.transmit_reserved(seq, false).await?;
        }
        let _ = self.flush_ws().await;
        if force_flush {
            let _ = self.flush_ws().await;
        }
        Ok(())
    }

    /// Reserve credit for one logical write, then send it under this client's next sequence.
    async fn send_write(&mut self, frame: Value) -> Result<u64, ClientError> {
        let seq = self.reserve_write(frame).await?;
        self.transmit_reserved(seq, false).await?;
        Ok(seq)
    }

    /// Wait for the answer to `seq`; other outcomes stay queued. Giving up abandons it.
    async fn answer(&mut self, seq: u64) -> Result<PublishAck, ClientError> {
        loop {
            if let Some(back) = self.outcomes.back() {
                if back.seq == seq {
                    return self.outcomes.pop_back().expect("back").result;
                }
            }
            if self.outstanding.contains_key(&seq) {
                if let Err(e) = self.drive(self.config.request_timeout).await {
                    if let Some(p) = self.outstanding.remove(&seq) {
                        self.outstanding_bytes -= p.frame.len();
                    }
                    return Err(e);
                }
                continue;
            }
            #[cfg(test)]
            {
                self.answer_searches += 1;
            }
            if let Some(at) = self.outcomes.iter().position(|o| o.seq == seq) {
                return self.outcomes.remove(at).expect("position").result;
            }
            self.drive(self.config.request_timeout).await?;
        }
    }

    /// Take in one frame, or fail over when the connection is gone or the oldest
    /// unanswered write has waited `request_timeout`. Returns after at most `wait`, unless
    /// it is failing over; `false` when nothing arrived.
    async fn drive(&mut self, wait: Duration) -> Result<bool, ClientError> {
        let expires = self
            .outstanding
            .first_key_value()
            .map(|(_, p)| p.sent + self.config.request_timeout);
        let until = Instant::now() + wait;
        let received = if wait.is_zero() {
            // A zero timeout still waits for the runtime's next millisecond tick.
            self.recv().now_or_never()
        } else {
            let wake = expires.map_or(until, |e| e.min(until));
            tokio::time::timeout_at(wake, self.recv()).await.ok()
        };
        let lost = match received {
            Some(Ok(frame)) => self.unsolicited(frame),
            Some(Err(lost)) => Some(lost),
            None if expires.is_some_and(|e| e <= Instant::now()) => Some(Lost(None)),
            None => return Ok(false),
        };
        if let Some(Lost(hint)) = lost {
            self.find_leader(hint, None).await?;
        }
        Ok(true)
    }

    /// Settle an outstanding write from its reply; `false` when `frame` is not one.
    fn settle(&mut self, frame: &Value) -> bool {
        let Some(seq) = frame["rid"].as_str().and_then(write_seq) else {
            return false;
        };
        let Some(p) = self.outstanding.remove(&seq) else {
            return false;
        };
        self.outstanding_bytes -= p.frame.len();
        self.release_write_credit();
        let offset = frame["offset"]
            .as_str()
            .and_then(|o| o.parse::<u64>().ok().filter(|n| n.to_string() == o));
        self.outcomes.push_back(WriteOutcome {
            seq,
            result: match offset {
                Some(offset) if frame["op"] == "ACK" => Ok(PublishAck {
                    offset,
                    // A broker without receipt levels only says that it applied the write.
                    achieved: frame["achieved"].as_str().unwrap_or("APPLIED").to_string(),
                }),
                _ if is_auth_error(frame) => Err(ClientError::AuthRevoked(frame.clone())),
                _ => Err(ClientError::Rejected(frame.clone())),
            },
            duplicate: frame["duplicate"] == true,
            attempts: p.attempts,
            age: p.submitted.elapsed(),
        });
        true
    }

    /// Send every unanswered write to the leader just found, oldest first.
    async fn resend(&mut self) -> Result<(), Lost> {
        let seqs: Vec<u64> = self.outstanding.keys().copied().collect();
        for seq in seqs {
            let Some(p) = self.outstanding.get_mut(&seq) else {
                continue;
            };
            p.sent = Instant::now();
            p.attempts += 1;
            let frame = p.frame.clone();
            self.ws_send(frame, false).await?;
        }
        self.flush_ws().await
    }

    // A refusal (Err(Ok(frame))) affects one subscription. A lost connection
    // (Err(Err(lost))) requires restoring the entire session.
    fn subscribe_frame(&self, sid: &str, rid: &str) -> Option<Value> {
        let sub = self.subs.get(sid)?;
        let mut frame = json!({
            "op": "SUBSCRIBE",
            "rid": rid,
            "sid": sid,
            "topic": sub.topic,
            "bookmark": sub.after.map_or_else(|| "NOW".to_string(), |a| a.to_string()),
        });
        if let Some(f) = &sub.filter {
            frame["where"] = json!(f);
        }
        Some(frame)
    }

    fn handle_subscribe_refusal(
        &mut self,
        sid: String,
        err: Value,
        initial: Option<&mut InitialSubscription<'_>>,
    ) {
        self.subs.remove(&sid);
        if let Some(request) = initial.filter(|r| r.sid == sid.as_str()) {
            request.refusal = Some(err);
        } else if is_auth_error(&err) {
            self.events.push_back(Event::Revoked {
                sid,
                reason: err["reason"].as_str().unwrap_or_default().to_string(),
            });
        }
    }

    async fn send_subscribe(&mut self, sid: &str) -> Result<(), Result<Value, Lost>> {
        let rid = self.rid();
        let Some(frame) = self.subscribe_frame(sid, &rid) else {
            return Ok(());
        };
        let reply = self.request(&frame, &rid).await.map_err(Err)?;
        if reply["op"] == "ACCEPTED" {
            Ok(())
        } else if reply["code"] == "NOT_LEADER" {
            self.note_epoch(&reply);
            Err(Err(Lost(hint(&reply))))
        } else {
            Err(Ok(reply))
        }
    }

    async fn wait_subscribe_reply(
        &mut self,
        inflight: &mut VecDeque<(String, String)>,
        initial: Option<&mut InitialSubscription<'_>>,
    ) -> Result<(), Lost> {
        let deadline = Instant::now() + self.config.request_timeout;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            let frame = match tokio::time::timeout(left, self.recv()).await {
                Ok(r) => r?,
                Err(_) => return Err(Lost(None)),
            };
            if let Some(rid) = frame["rid"].as_str() {
                if let Some(idx) = inflight.iter().position(|(r, _)| r == rid) {
                    let (_, sid) = inflight.remove(idx).unwrap();
                    if frame["op"] == "ACCEPTED" {
                        return Ok(());
                    }
                    if frame["code"] == "NOT_LEADER" {
                        self.note_epoch(&frame);
                        return Err(Lost(hint(&frame)));
                    }
                    self.handle_subscribe_refusal(sid, frame, initial);
                    return Ok(());
                }
            }
            if let Some(lost) = self.unsolicited(frame) {
                return Err(lost);
            }
        }
    }

    /// Send `frame` and wait for the reply carrying `rid`, queueing events seen meanwhile.
    async fn request(&mut self, frame: &Value, rid: &str) -> Result<Value, Lost> {
        self.ws_send(frame.to_string(), true).await?;
        let deadline = Instant::now() + self.config.request_timeout;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            let frame = match tokio::time::timeout(left, self.recv()).await {
                Ok(r) => r?,
                Err(_) => return Err(Lost(None)),
            };
            if frame["rid"].as_str() == Some(rid) {
                return Ok(frame);
            }
            if let Some(lost) = self.unsolicited(frame) {
                return Err(lost);
            }
        }
    }

    async fn recv(&mut self) -> Result<Value, Lost> {
        loop {
            let conn = self.ws.as_mut().ok_or(Lost(None))?;
            let Some(text) = conn.next().await else {
                self.ws = None;
                return Err(Lost(None));
            };
            let Ok(v) = serde_json::from_str::<Value>(&text) else {
                continue;
            };
            if v["op"] != "HEARTBEAT" {
                return Ok(v);
            }
        }
    }

    /// Apply a frame nobody is waiting for; `Some` when it says this broker stopped leading.
    fn unsolicited(&mut self, frame: Value) -> Option<Lost> {
        match frame["op"].as_str() {
            Some("UPSERT") | Some("REMOVE") => self.deliver(frame),
            Some("REPLAY_BEGIN") => self.replay_begins(&frame),
            Some("ACK") => {
                self.settle(&frame);
            }
            Some("ERROR") if frame["code"] == "NOT_LEADER" => {
                self.note_epoch(&frame);
                self.ws = None;
                return Some(Lost(hint(&frame)));
            }
            Some("ERROR") if self.settle(&frame) => {}
            Some("ERROR") if frame["code"] == "AUTH_REVOKED" => match frame["sid"].as_str() {
                Some(sid) => {
                    if self.subs.remove(sid).is_some() {
                        self.events.push_back(Event::Revoked {
                            sid: sid.to_string(),
                            reason: frame["reason"].as_str().unwrap_or_default().to_string(),
                        });
                    }
                }
                // The session's credential was revoked: reconnecting surfaces it.
                None => {
                    self.ws = None;
                    return Some(Lost(None));
                }
            },
            _ => {}
        }
        None
    }

    fn deliver(&mut self, mut frame: Value) {
        let Some(sid) = frame["sid"].as_str() else {
            return;
        };
        let Some(offset) = frame["offset"].as_str().and_then(|o| o.parse::<u64>().ok()) else {
            return;
        };
        let Some(sub) = self.subs.get_mut(sid) else {
            return;
        };
        // An event stays queued across failover. Advance the bookmark when
        // enqueueing so a replay cannot add the same event a second time.
        if sub.after.is_some_and(|a| offset <= a) {
            return;
        }
        sub.after = Some(offset);
        let sid = sid.to_string();
        let key = frame["key"].as_str().unwrap_or_default().to_string();
        let op = frame["op"].as_str();
        if op == Some("UPSERT") {
            let data = if frame.get("data").is_some() {
                frame["data"].take()
            } else {
                Value::Null
            };
            self.events.push_back(Event::Upsert {
                sid,
                key,
                offset,
                data,
            });
        } else if op == Some("REMOVE") {
            self.events.push_back(Event::Remove {
                sid,
                key,
                offset,
                reason: frame["reason"].as_str().unwrap_or_default().to_string(),
            });
        }
    }

    fn replay_begins(&mut self, frame: &Value) {
        let Some(sid) = frame["sid"].as_str() else {
            return;
        };
        let Some(from) = frame["from"]["0"]
            .as_str()
            .and_then(|o| o.parse::<u64>().ok())
        else {
            return;
        };
        let Some(sub) = self.subs.get_mut(sid) else {
            return;
        };
        match sub.after {
            // Offsets beyond this point may be reused by the new leader.
            // Lower the duplicate cutoff before its first change arrives.
            Some(delivered) if from < delivered => {
                sub.after = Some(from);
                self.events.push_back(Event::Diverged {
                    sid: sid.to_string(),
                    delivered,
                    resumed_after: from,
                });
            }
            Some(_) => {}
            None => sub.after = Some(from),
        }
    }

    fn note_epoch(&mut self, frame: &Value) {
        if let Some(e) = frame["epoch"].as_u64() {
            self.epoch = self.epoch.max(e);
        }
    }

    fn rid(&mut self) -> String {
        let rid = format!("c{}", self.next_rid);
        self.next_rid += 1;
        rid
    }

    /// Connect to the leader (trying `hint` first) and resume every subscription.
    async fn find_leader(
        &mut self,
        hint: Option<String>,
        initial: Option<&mut InitialSubscription<'_>>,
    ) -> Result<(), ClientError> {
        self.ws = None;
        if self.config.endpoints.is_empty() && hint.is_none() {
            return Err(ClientError::NoLeader("no endpoints configured".into()));
        }
        // A stalled handshake, resubscribe or retry delay must not extend the
        // overall budget. Discard a partially resumed connection on timeout.
        let mut last_error = String::from("connection timed out");
        match tokio::time::timeout(
            self.config.failover_timeout,
            self.try_leaders(hint, &mut last_error, initial),
        )
        .await
        {
            Ok(result) => result,
            Err(_) => {
                self.ws = None;
                Err(ClientError::NoLeader(last_error))
            }
        }
    }

    async fn try_leaders(
        &mut self,
        hint: Option<String>,
        last_error: &mut String,
        mut initial: Option<&mut InitialSubscription<'_>>,
    ) -> Result<(), ClientError> {
        let mut hints: VecDeque<String> = hint.into_iter().collect();
        loop {
            let mut round: Vec<String> = Vec::new();
            for url in hints.drain(..).chain(self.config.endpoints.iter().cloned()) {
                if !round.contains(&url) {
                    round.push(url);
                }
            }
            for url in round {
                let hello = self.hello(&url).await;
                if let Some(refused) = self.auth_refused.take() {
                    return Err(ClientError::AuthRevoked(refused));
                }
                match hello {
                    Ok(ws) => {
                        self.ws = Some(Conn::new(ws));
                        self.leader = url;
                        // Restore readers first. A retried write can create a
                        // live change on a replica that never saw the original.
                        let mut resumed = self.resubscribe(initial.as_deref_mut()).await;
                        if resumed.is_ok() {
                            resumed = self.resend().await;
                        }
                        match resumed {
                            Ok(()) => {
                                self.events.push_back(Event::FailedOver {
                                    leader: self.leader.clone(),
                                    epoch: self.epoch,
                                });
                                return Ok(());
                            }
                            Err(Lost(next)) => {
                                self.ws = None;
                                hints.extend(next);
                                *last_error = format!("{} dropped during resubscribe", self.leader);
                            }
                        }
                    }
                    Err((why, next)) => {
                        *last_error = format!("{url}: {why}");
                        hints.extend(next.filter(|n| n != &url));
                    }
                }
            }
            tokio::time::sleep(self.config.retry_every).await;
        }
    }

    /// Open a session on `url` if it leads; otherwise why not and where the leader is.
    async fn hello(&mut self, url: &str) -> Result<Ws, (String, Option<String>)> {
        let wait = self.config.request_timeout;
        let (mut ws, _) = match tokio::time::timeout(wait, connect_async(url)).await {
            Ok(Ok(c)) => c,
            Ok(Err(e)) => return Err((e.to_string(), None)),
            Err(_) => return Err(("connect timed out".into(), None)),
        };
        let mut hello =
            json!({"op": "HELLO", "rid": "hello", "versions": [1], "epoch": self.epoch});
        if self.extensions.is_some() {
            hello["capabilities"] = json!([
                "dx_extensions_v1",
                "dx_read_v1",
                "dx_query_v1",
                "dx_history_v1"
            ]);
        }
        if let Some(token) = &self.config.token {
            hello["token"] = json!(token);
        }
        if ws.send(Message::Text(hello.to_string())).await.is_err() {
            return Err(("closed before WELCOME".into(), None));
        }
        let deadline = Instant::now() + wait;
        let reply = loop {
            match tokio::time::timeout_at(deadline, ws.next()).await {
                Ok(Some(Ok(Message::Text(t)))) => {
                    let v: Value = serde_json::from_str(&t).unwrap_or(Value::Null);
                    if v["op"] != "HEARTBEAT" {
                        break v;
                    }
                }
                Ok(Some(Ok(_))) => {}
                _ => return Err(("no WELCOME".into(), None)),
            }
        };
        self.note_epoch(&reply);
        if is_auth_error(&reply) {
            self.auth_refused = Some(reply.clone());
        }
        match (reply["op"].as_str(), reply["role"].as_str()) {
            (Some("WELCOME"), Some("primary")) => {
                if let Some(extensions) = &mut self.extensions {
                    extensions.clone_from(&reply["extensions"]);
                }
                Ok(ws)
            }
            (Some("WELCOME"), role) => {
                let _ = ws.close(None).await;
                Err((format!("role {}", role.unwrap_or("unknown")), hint(&reply)))
            }
            _ => Err((reply.to_string(), hint(&reply))),
        }
    }

    async fn resubscribe(
        &mut self,
        mut initial: Option<&mut InitialSubscription<'_>>,
    ) -> Result<(), Lost> {
        let sids: Vec<String> = self.subs.keys().cloned().collect();
        let width = self.config.subscribe_pipeline.max(1);
        if width == 1 {
            for sid in sids {
                match self.send_subscribe(&sid).await {
                    Ok(()) => {}
                    Err(Err(lost)) => return Err(lost),
                    Err(Ok(err)) => {
                        self.handle_subscribe_refusal(sid, err, initial.as_deref_mut());
                    }
                }
            }
            return Ok(());
        }
        let mut inflight: VecDeque<(String, String)> = VecDeque::new();
        for sid in sids {
            while inflight.len() >= width {
                self.wait_subscribe_reply(&mut inflight, initial.as_deref_mut())
                    .await?;
            }
            let rid = self.rid();
            let Some(frame) = self.subscribe_frame(&sid, &rid) else {
                continue;
            };
            self.ws_send(frame.to_string(), false).await?;
            inflight.push_back((rid, sid));
        }
        while !inflight.is_empty() {
            self.wait_subscribe_reply(&mut inflight, initial.as_deref_mut())
                .await?;
        }
        let _ = self.flush_ws().await;
        Ok(())
    }
}

fn write_rid(seq: u64) -> String {
    format!("p{seq}")
}

fn write_seq(rid: &str) -> Option<u64> {
    let digits = rid.strip_prefix('p')?;
    // Request IDs are opaque. "+1" and "01" parse as 1 but were never sent.
    if !matches!(digits.as_bytes().first(), Some(b'1'..=b'9')) {
        return None;
    }
    digits.parse().ok()
}

fn hint(frame: &Value) -> Option<String> {
    frame["leaderWs"].as_str().map(str::to_string)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};
    use tokio::net::TcpListener;
    use tokio_tungstenite::tungstenite::protocol::Role;

    // Use a bounded pipe so a blocked write is deterministic across platforms.
    async fn small_pipe() -> (
        Conn<tokio::io::DuplexStream>,
        WebSocketStream<tokio::io::DuplexStream>,
    ) {
        let (a, b) = tokio::io::duplex(64);
        let ws = WebSocketStream::from_raw_socket(a, Role::Client, None).await;
        let peer = WebSocketStream::from_raw_socket(b, Role::Server, None).await;
        (Conn::new(ws), peer)
    }

    #[tokio::test]
    async fn blocked_writes_preserve_incoming_messages_in_order() {
        let (mut conn, mut peer) = small_pipe().await;
        let payload = "x".repeat(1024);
        peer.send(Message::Text("first".into())).await.unwrap();
        peer.send(Message::Pong(vec![])).await.unwrap();
        peer.send(Message::Text("second".into())).await.unwrap();
        {
            let send = conn.send(
                payload.clone(),
                1,
                usize::MAX,
                Duration::from_secs(60),
                true,
            );
            tokio::pin!(send);
            assert!(send.as_mut().now_or_never().is_none());
            let (sent, read) = tokio::time::timeout(Duration::from_secs(2), async {
                tokio::join!(send, peer.next())
            })
            .await
            .expect("blocked writer did not recover");
            assert!(sent.is_ok());
            assert_eq!(read.unwrap().unwrap(), Message::Text(payload));
        }
        assert_eq!(conn.inbox.len(), 2);
        assert_eq!(
            conn.next().now_or_never().flatten().as_deref(),
            Some("first")
        );
        assert_eq!(
            conn.next().now_or_never().flatten().as_deref(),
            Some("second")
        );
        assert!(conn.next().now_or_never().is_none());
    }

    #[tokio::test]
    async fn a_peer_close_interrupts_a_blocked_write() {
        let (mut conn, mut peer) = small_pipe().await;
        peer.close(None).await.unwrap();
        let sent = tokio::time::timeout(
            Duration::from_secs(2),
            conn.send(
                "x".repeat(1024),
                1,
                usize::MAX,
                Duration::from_secs(60),
                true,
            ),
        )
        .await
        .expect("did not notice peer close");
        assert!(sent.is_err());
    }

    fn client() -> FailoverClient {
        FailoverClient {
            config: FailoverConfig::new(["ws://a"]),
            ws: None,
            leader: String::new(),
            epoch: 0,
            subs: BTreeMap::from([(
                "s".to_string(),
                Subscription {
                    topic: "t".into(),
                    filter: None,
                    after: Some(5),
                },
            )]),
            events: VecDeque::new(),
            extensions: None,
            next_rid: 1,
            producer_id: new_producer_id(),
            producer_seq: 0,
            outstanding: BTreeMap::new(),
            outstanding_bytes: 0,
            outcomes: VecDeque::new(),
            credit_notify: Arc::new(Notify::new()),
            auth_refused: None,
            #[cfg(test)]
            answer_searches: 0,
        }
    }

    #[test]
    fn revoked_subscriptions_end_and_revoked_sessions_reconnect() {
        let mut c = client();
        let sub_revoked = json!({"op": "ERROR", "sid": "s", "code": "AUTH_REVOKED",
            "reason": "topic_not_entitled"});
        assert!(c.unsolicited(sub_revoked).is_none());
        assert_eq!(
            c.events.pop_front(),
            Some(Event::Revoked {
                sid: "s".into(),
                reason: "topic_not_entitled".into()
            })
        );
        assert_eq!(c.delivered("s"), None, "not resubscribed after a failover");
        assert!(c.unsolicited(upsert(9)).is_none());
        assert!(c.events.is_empty());

        let session_revoked = json!({"op": "ERROR", "code": "AUTH_REVOKED",
            "reason": "token_revoked"});
        assert!(is_auth_error(&session_revoked));
        assert!(c.unsolicited(session_revoked).is_some());
        assert!(!is_auth_error(&json!({"code": "NOT_LEADER"})));
    }

    fn upsert(offset: u64) -> Value {
        json!({"op": "UPSERT", "sid": "s", "offset": offset.to_string(), "key": "k", "data": {}})
    }

    #[test]
    fn replayed_offsets_at_or_below_the_bookmark_are_dropped() {
        let mut c = client();
        for o in [4, 5, 6, 6, 7] {
            assert!(c.unsolicited(upsert(o)).is_none());
        }
        let offsets: Vec<u64> = c
            .events
            .iter()
            .map(|e| match e {
                Event::Upsert { offset, .. } => *offset,
                other => panic!("{other:?}"),
            })
            .collect();
        assert_eq!(offsets, [6, 7]);
        assert_eq!(c.delivered("s"), Some(7));
    }

    #[test]
    fn shorter_leader_history_is_reported_and_followed() {
        let mut c = client();
        c.unsolicited(json!({"op": "REPLAY_BEGIN", "sid": "s", "from": {"0": "3"}}));
        assert_eq!(
            c.events.pop_front(),
            Some(Event::Diverged {
                sid: "s".into(),
                delivered: 5,
                resumed_after: 3
            })
        );
        c.unsolicited(upsert(4));
        assert_eq!(c.delivered("s"), Some(4));
    }

    #[test]
    fn producer_ids_are_unique_per_client() {
        assert_ne!(client().producer_id(), client().producer_id());
    }

    #[tokio::test]
    async fn an_unreachable_broker_leaves_a_failed_subscription_id_reusable() {
        let mut c = client();
        c.config.endpoints.clear();
        for _ in 0..2 {
            let error = c
                .subscribe("new", "orders", None, Start::After(7))
                .await
                .unwrap_err();
            assert!(matches!(error, ClientError::NoLeader(_)));
            assert_eq!(c.delivered("new"), None);
            assert_eq!(c.delivered("s"), Some(5));
        }
        // A revocation can remove a queued ID while another is being restored.
        assert!(c.send_subscribe("new").await.is_ok());
    }

    #[test]
    fn not_leader_carries_the_hint_and_epoch() {
        let mut c = client();
        let lost = c
            .unsolicited(json!({"op": "ERROR", "rid": "0", "code": "NOT_LEADER", "leaderWs": "ws://b", "epoch": 3}))
            .expect("lost");
        assert_eq!(lost.0.as_deref(), Some("ws://b"));
        assert_eq!(c.epoch(), 3);
    }

    /// What a scripted broker does with the publishes of one connection.
    #[derive(Clone, Copy)]
    enum Script {
        /// Apply and answer everything.
        Serve,
        /// Apply everything, answer the first `answers`, and hang up after `applies`.
        HangUp { applies: usize, answers: usize },
        /// Apply everything and answer once `n` are unanswered.
        AnswerInBatches(usize),
        /// Stop leading after `n` applied writes.
        StopLeading(usize),
        /// Before each answer, deliver `n` updates to the subscription `s`.
        FloodEvents(u64),
    }

    /// A broker's log, shared by its replicas: `(producerSeq, key)` in commit order.
    #[derive(Default)]
    struct Log {
        commits: Vec<(u64, String)>,
        received: usize,
        max_unanswered: usize,
        events: u64,
    }

    type SharedLog = Arc<Mutex<Log>>;

    /// Serve one connection per script, in order; the last one repeats.
    async fn broker(scripts: Vec<Script>, log: SharedLog) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/v1/ws", listener.local_addr().unwrap());
        tokio::spawn(async move {
            for n in 0.. {
                let (tcp, _) = listener.accept().await.unwrap();
                let script = scripts[n.min(scripts.len() - 1)];
                let _ = serve(tcp, script, log.clone()).await;
            }
        });
        url
    }

    async fn serve(
        tcp: tokio::net::TcpStream,
        script: Script,
        log: SharedLog,
    ) -> Result<(), tokio_tungstenite::tungstenite::Error> {
        let mut ws = tokio_tungstenite::accept_async(tcp).await?;
        let (mut applied, mut answered) = (0, 0);
        let mut held: Vec<Value> = Vec::new();
        while let Some(Ok(Message::Text(t))) = ws.next().await {
            let v: Value = serde_json::from_str(&t).unwrap();
            let reply = match v["op"].as_str().unwrap() {
                "HELLO" => json!({"op": "WELCOME", "role": "primary", "epoch": 1}),
                "SUBSCRIBE" => json!({"op": "ACCEPTED", "rid": v["rid"]}),
                _ => {
                    if matches!(script, Script::StopLeading(n) if applied >= n) {
                        let refused = json!({"op": "ERROR", "rid": v["rid"], "code": "NOT_LEADER"});
                        ws.send(Message::Text(refused.to_string())).await?;
                        continue;
                    }
                    let (ack, events) = {
                        let mut log = log.lock().unwrap();
                        let seq = v["producerSeq"].as_u64().unwrap();
                        log.received += 1;
                        let had = log.commits.iter().position(|(s, _)| *s == seq);
                        let offset = had.unwrap_or_else(|| {
                            let key = v["key"].as_str().unwrap().to_string();
                            log.commits.push((seq, key));
                            log.commits.len() - 1
                        }) + 1;
                        let mut ack = json!({"op": "ACK", "rid": v["rid"], "level": "APPLIED",
                            "offset": offset.to_string()});
                        if had.is_some() {
                            ack["duplicate"] = json!(true);
                        }
                        let first = log.events + 1;
                        if let Script::FloodEvents(n) = script {
                            log.events += n;
                        }
                        (ack, first..log.events + 1)
                    };
                    for offset in events {
                        ws.send(Message::Text(upsert(offset).to_string())).await?;
                    }
                    applied += 1;
                    match script {
                        Script::HangUp { applies, answers } => {
                            if answered < answers {
                                answered += 1;
                                ws.send(Message::Text(ack.to_string())).await?;
                            }
                            if applied == applies {
                                return Ok(());
                            }
                            continue;
                        }
                        Script::AnswerInBatches(n) => {
                            held.push(ack);
                            {
                                let mut log = log.lock().unwrap();
                                log.max_unanswered = log.max_unanswered.max(held.len());
                            }
                            if held.len() < n {
                                continue;
                            }
                            for ack in held.drain(..) {
                                ws.send(Message::Text(ack.to_string())).await?;
                            }
                            continue;
                        }
                        _ => ack,
                    }
                }
            };
            ws.send(Message::Text(reply.to_string())).await?;
        }
        Ok(())
    }

    async fn collect(c: &mut FailoverClient) -> Vec<WriteOutcome> {
        let mut out = Vec::new();
        while let Some(o) = c.next_outcome(Duration::from_secs(10)).await.unwrap() {
            out.push(o);
        }
        out
    }

    fn quick(urls: impl IntoIterator<Item = String>) -> FailoverConfig {
        FailoverConfig {
            retry_every: Duration::from_millis(5),
            ..FailoverConfig::new(urls)
        }
    }

    #[tokio::test]
    async fn a_disconnect_after_apply_before_reply_commits_every_write_once() {
        let log = SharedLog::default();
        let lossy = Script::HangUp {
            applies: 12,
            answers: 4,
        };
        let url = broker(vec![lossy, Script::Serve], log.clone()).await;
        let mut c = FailoverClient::connect(quick([url])).await.unwrap();
        for i in 0..20 {
            c.submit("t", &format!("K{i}"), json!({"i": i}))
                .await
                .unwrap();
        }
        let done = collect(&mut c).await;
        let seqs: Vec<u64> = done.iter().map(|o| o.seq).collect();
        assert_eq!(
            seqs,
            (1..=20).collect::<Vec<_>>(),
            "one outcome each, in order"
        );
        for o in &done {
            assert_eq!(
                o.result.as_ref().unwrap().offset,
                o.seq,
                "its original offset"
            );
        }
        assert_eq!(done.iter().filter(|o| o.duplicate).count(), 8);
        assert!(done[4..12].iter().all(|o| o.duplicate && o.attempts == 2));
        let want: Vec<_> = (0..20).map(|i| (i + 1, format!("K{i}"))).collect();
        assert_eq!(log.lock().unwrap().commits, want);
    }

    #[tokio::test]
    async fn a_leader_change_moves_outstanding_writes_in_order() {
        // Both brokers share the log: the second one leads with everything replicated.
        let log = SharedLog::default();
        let old = broker(vec![Script::StopLeading(5)], log.clone()).await;
        let new = broker(vec![Script::Serve], log.clone()).await;
        let mut c = FailoverClient::connect(quick([new.clone()])).await.unwrap();
        c.config.endpoints = vec![new.clone()];
        c.find_leader(Some(old.clone()), None).await.unwrap();
        assert_eq!(c.leader(), old);
        for i in 0..10 {
            c.submit("t", &format!("K{i}"), json!({})).await.unwrap();
        }
        let done = collect(&mut c).await;
        assert_eq!(c.leader(), new);
        assert_eq!(done.len(), 10);
        assert!(done.iter().all(|o| !o.duplicate && o.result.is_ok()));
        let want: Vec<_> = (0..10).map(|i| (i + 1, format!("K{i}"))).collect();
        assert_eq!(log.lock().unwrap().commits, want);
    }

    #[tokio::test]
    async fn the_window_bounds_unanswered_writes_and_reopens_on_credit() {
        let log = SharedLog::default();
        let url = broker(vec![Script::AnswerInBatches(8)], log.clone()).await;
        let mut c = FailoverClient::connect(FailoverConfig {
            max_outstanding: 8,
            ..quick([url])
        })
        .await
        .unwrap();
        let mut done = 0;
        for i in 0..64 {
            c.submit("t", "K", json!({"i": i})).await.unwrap();
            assert!(c.outstanding() <= 8, "{} outstanding", c.outstanding());
            while let Some(o) = c.outcomes.pop_front() {
                o.result.unwrap();
                done += 1;
            }
        }
        done += collect(&mut c).await.len();
        assert_eq!(done, 64);
        let log = log.lock().unwrap();
        assert_eq!((log.received, log.max_unanswered), (64, 8), "used in full");
    }

    #[tokio::test]
    async fn the_byte_budget_admits_one_oversized_write_at_a_time() {
        let url = broker(vec![Script::Serve], SharedLog::default()).await;
        let mut c = FailoverClient::connect(FailoverConfig {
            max_outstanding_bytes: 1_000,
            ..quick([url])
        })
        .await
        .unwrap();
        let big = "x".repeat(5_000);
        for i in 0..12 {
            let pad = if i % 4 == 3 { big.as_str() } else { "x" };
            c.submit("t", "K", json!({"pad": pad})).await.unwrap();
            assert!(c.outstanding_bytes <= 1_000 || c.outstanding() == 1);
        }
        assert_eq!(collect(&mut c).await.len(), 12);
        assert_eq!(c.outstanding_bytes, 0);
    }

    #[tokio::test]
    async fn a_neglected_subscription_stops_new_writes_without_losing_events() {
        let log = SharedLog::default();
        let url = broker(vec![Script::FloodEvents(10)], log.clone()).await;
        let mut c = FailoverClient::connect(FailoverConfig {
            max_events: 50,
            ..quick([url])
        })
        .await
        .unwrap();
        c.subscribe("s", "t", None, Start::After(0)).await.unwrap();
        let (mut published, mut events) = (0, Vec::new());
        let mut refused = 0;
        while published < 20 {
            match c.publish("t", "K", json!({})).await {
                Ok(_) => published += 1,
                Err(ClientError::Backlogged("events")) => {
                    refused += 1;
                    assert!(c.events.len() <= 60, "{}", c.events.len());
                    while let Some(Event::Upsert { offset, .. }) =
                        c.next_event(Duration::ZERO).await.unwrap()
                    {
                        events.push(offset);
                    }
                }
                Err(e) => panic!("{e}"),
            }
        }
        while let Some(Event::Upsert { offset, .. }) =
            c.next_event(Duration::from_millis(50)).await.unwrap()
        {
            events.push(offset);
        }
        assert!(refused > 0);
        assert_eq!(events, (1..=200).collect::<Vec<_>>());
        assert_eq!(
            log.lock().unwrap().received,
            20,
            "a refused write is not sent"
        );
    }

    #[tokio::test]
    async fn uncollected_outcomes_are_bounded_and_unreachable_writes_can_be_abandoned() {
        let log = SharedLog::default();
        let url = broker(vec![Script::Serve], log).await;
        let mut c = FailoverClient::connect(FailoverConfig {
            max_outstanding: 4,
            ..quick([url])
        })
        .await
        .unwrap();
        let refused = loop {
            if let Err(e) = c.submit("t", "K", json!({})).await {
                break e;
            }
        };
        assert!(matches!(refused, ClientError::Backlogged("write outcomes")));
        assert!(refused.to_string().contains("write outcomes"));
        assert!(c.outcomes.len() + c.outstanding() <= 8);
        collect(&mut c).await;

        c.config.endpoints = vec!["ws://127.0.0.1:1/".into()];
        c.config.failover_timeout = Duration::ZERO;
        c.ws = None;
        let seq = c.submit("t", "K", json!({})).await.unwrap();
        let err = c.next_outcome(Duration::from_secs(5)).await.unwrap_err();
        assert!(matches!(err, ClientError::NoLeader(_)));
        assert_eq!(c.abandon_outstanding(), [seq]);
        assert!(c
            .next_outcome(Duration::from_secs(5))
            .await
            .unwrap()
            .is_none());
        assert!(c.publish("t", "K", json!({})).await.is_err());
        assert_eq!(c.outstanding(), 0, "a failed publish is not sent later");
    }

    #[test]
    fn deliver_moves_nested_data_into_events() {
        let mut c = client();
        let nested = json!({"blob": "x".repeat(4096), "child": {"n": 1}});
        let frame = json!({
            "op": "UPSERT",
            "sid": "s",
            "offset": "9",
            "key": "k",
            "data": nested.clone(),
        });
        c.unsolicited(frame);
        let Event::Upsert { data, offset, .. } = c.events.pop_front().expect("upsert") else {
            panic!("expected upsert");
        };
        assert_eq!((offset, data), (9, nested));
        assert_eq!(c.delivered("s"), Some(9));
    }

    #[tokio::test]
    async fn submit_many_flushes_immediately_on_the_group_barrier() {
        let url = broker(vec![Script::Serve], SharedLog::default()).await;
        let mut c = FailoverClient::connect(FailoverConfig {
            max_send_batch: 64,
            max_send_batch_bytes: 1 << 20,
            ..quick([url])
        })
        .await
        .unwrap();
        let items: Vec<(String, String, Value)> = (0..4)
            .map(|i| ("t".into(), format!("k{i}"), json!({"i": i})))
            .collect();
        let borrowed: Vec<(&str, &str, Value)> = items
            .iter()
            .map(|(t, k, v)| (t.as_str(), k.as_str(), v.clone()))
            .collect();
        c.submit_many(borrowed).await.unwrap();
        let flushes = c.ws.as_ref().map(|conn| conn.flush_count).unwrap_or(0);
        assert!(
            flushes >= 1,
            "barrier flush must hit the wire (got {flushes})"
        );
    }

    #[tokio::test]
    async fn batch_age_forces_a_flush_before_the_frame_count_limit() {
        let (mut conn, mut peer) = small_pipe().await;
        conn.note_queued(4);
        conn.queued_since = Some(Instant::now() - Duration::from_millis(5));
        assert!(conn.should_flush(100, usize::MAX, Duration::from_millis(2)));
        let (done, _) = tokio::join!(
            conn.send("b".into(), 100, usize::MAX, Duration::from_millis(2), false),
            peer.next()
        );
        assert!(done.is_ok());
        assert_eq!(conn.queued_sends, 0, "stale batch age must flush the sink");
    }

    #[tokio::test]
    async fn credit_notify_reopens_the_window_without_waiting_for_a_full_timeout() {
        let url = broker(vec![Script::AnswerInBatches(1)], SharedLog::default()).await;
        let mut c = FailoverClient::connect(FailoverConfig {
            max_outstanding: 2,
            request_timeout: Duration::from_secs(5),
            ..quick([url])
        })
        .await
        .unwrap();
        c.submit("t", "k0", json!({})).await.unwrap();
        let started = Instant::now();
        c.submit("t", "k1", json!({})).await.unwrap();
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "credit should return before request_timeout"
        );
    }

    #[tokio::test]
    async fn submit_many_batches_wire_flushes_and_settles_every_sequence() {
        let url = broker(vec![Script::Serve], SharedLog::default()).await;
        let mut c = FailoverClient::connect(FailoverConfig {
            max_send_batch: 32,
            max_send_batch_bytes: 512 << 10,
            ..quick([url])
        })
        .await
        .unwrap();
        let items: Vec<(String, String, Value)> = (0..32)
            .map(|i| ("t".into(), format!("k{i}"), json!({"i": i})))
            .collect();
        let borrowed: Vec<(&str, &str, Value)> = items
            .iter()
            .map(|(t, k, v)| (t.as_str(), k.as_str(), v.clone()))
            .collect();
        let seqs = c.submit_many(borrowed).await.unwrap();
        assert_eq!(seqs, (1..=32).collect::<Vec<_>>());
        let done = collect(&mut c).await;
        assert_eq!(done.len(), 32);
        assert_eq!(
            done.iter().map(|o| o.seq).collect::<Vec<_>>(),
            (1..=32).collect::<Vec<_>>()
        );
        let flushes = c.ws.as_ref().map(|conn| conn.flush_count).unwrap_or(0);
        assert!(
            flushes <= 2,
            "expected one group flush (got {flushes}) for 32 batched frames"
        );
    }

    #[tokio::test]
    async fn publish_does_not_rescan_completed_outcomes_while_write_is_outstanding() {
        let url = broker(vec![Script::Serve], SharedLog::default()).await;
        let mut c = FailoverClient::connect(quick([url])).await.unwrap();
        for i in 0..64 {
            c.submit("t", "k", json!({"i": i})).await.unwrap();
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        while c.outcomes.len() < 64 && Instant::now() < deadline {
            let _ = c.next_event(Duration::from_millis(10)).await.unwrap();
        }
        assert_eq!(c.outcomes.len(), 64, "completed writes await collection");
        c.answer_searches = 0;
        c.publish("t", "final", json!({})).await.unwrap();
        assert_eq!(
            c.answer_searches, 0,
            "outstanding writes must not scan older outcomes"
        );
    }

    #[tokio::test]
    async fn failover_restores_many_subscriptions_with_pipeline_enabled() {
        let log = SharedLog::default();
        let url = broker(vec![Script::Serve, Script::Serve], log).await;
        let mut c = FailoverClient::connect(FailoverConfig {
            subscribe_pipeline: 16,
            ..quick([url.clone()])
        })
        .await
        .unwrap();
        for i in 0..16 {
            c.subscribe(&format!("s{i}"), "orders", None, Start::After(0))
                .await
                .unwrap();
        }
        let seq = c.submit("t", "k", json!({})).await.unwrap();
        c.ws = None;
        c.find_leader(Some(url), None).await.unwrap();
        let outcome = c
            .next_outcome(Duration::from_secs(5))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(outcome.seq, seq);
        assert!(outcome.result.is_ok());
        assert_eq!(
            c.subs.len(),
            16,
            "every subscription restores after pipeline"
        );
    }
}
