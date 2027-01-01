//! Codec selection is a property of the upgraded socket. Permissions, topic
//! handles and live subscriptions are local to this authenticated session.
use super::*;
use crate::native::{Display, Item, Plan, Reader, Start, Topic, Write};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
use tokio::sync::Notify;
use volts_codec::Codec;
use volts_protocol::native::{
    decode_publish, Change, Delivery, Floor, PROTOBUF_SUBPROTOCOL, SBE_SUBPROTOCOL,
};
use volts_protocol::sbe_fixed;
use volts_storage::native::NativeRecord;

mod window;

type Result<T> = std::result::Result<T, &'static str>;
const BAD: &str = "BAD_SCHEMA";
const UNSUPPORTED: &str = "UNSUPPORTED";

pub(super) struct Connection {
    codec: Codec,
    fixed: bool,
    pub negotiated: bool,
    bindings: HashMap<u32, Binding>,
    pub subs: BTreeMap<String, Subscription>,
    pub wake: Arc<Notify>,
    last: String,
}

struct Binding {
    topic: Topic,
    action: Action,
    revision: u64,
}

pub(super) struct Subscription {
    topic: Topic,
    reader: Arc<Reader>,
    handle: u32,
    topic_handle: u32,
    revision: u64,
    codec: Codec,
    fixed: bool,
    selected: Option<BTreeSet<String>>,
    cut: u64,
    start: Start,
    count: u64,
    dseq: u64,
    window: Option<window::Window>,
}

fn number() -> Result<u32> {
    // No handle reuse on a reconnect, including after a policy barrier.
    static NEXT: AtomicU32 = AtomicU32::new(1);
    NEXT.fetch_update(Relaxed, Relaxed, |v| v.checked_add(1))
        .map_err(|_| "BUSY")
}
fn label(v: &Value) -> Result<&str> {
    v.as_str()
        .filter(|s| !s.is_empty() && s.len() <= 256 && !s.chars().any(char::is_control))
        .ok_or(BAD)
}

fn check_keys(req: &Value, allowed: &[&str]) -> Result<()> {
    if req
        .as_object()
        .ok_or(BAD)?
        .keys()
        .any(|s| !allowed.contains(&s.as_str()))
    {
        return Err(UNSUPPORTED);
    }
    Ok(())
}

impl Connection {
    pub fn new(protocol: Option<&str>) -> Self {
        let codec = match protocol {
            Some(SBE_SUBPROTOCOL | sbe_fixed::SUBPROTOCOL) => Codec::Sbe,
            Some(PROTOBUF_SUBPROTOCOL) => Codec::Protobuf,
            _ => Codec::Json,
        };
        Self {
            codec,
            fixed: protocol == Some(sbe_fixed::SUBPROTOCOL),
            negotiated: false,
            bindings: HashMap::new(),
            subs: BTreeMap::new(),
            wake: Arc::default(),
            last: String::new(),
        }
    }
    pub fn negotiate(&mut self, caps: &[String], welcome: &mut Value) {
        if self.fixed
            && caps.iter().any(|s| s == sbe_fixed::CAPABILITY)
            && caps.iter().any(|s| s == "dx_extensions_v1")
        {
            self.negotiated = true;
            welcome["capabilities"]
                .as_array_mut()
                .unwrap()
                .push(json!(sbe_fixed::CAPABILITY));
            let limits = welcome["limits"].clone();
            welcome["extensions"][sbe_fixed::CAPABILITY] = json!({"version":1,"headerLength":8,
                "byteOrder":"littleEndian","operations":["BIND","SUBSCRIBE","UNSUBSCRIBE","PUBLISH"],"limits":limits});
            return;
        }
        self.negotiated =
            !self.fixed && self.codec != Codec::Json && caps.iter().any(|s| s == "codec_registry");
        if self.negotiated {
            let protocol = if self.codec == Codec::Sbe {
                SBE_SUBPROTOCOL
            } else {
                PROTOBUF_SUBPROTOCOL
            };
            welcome["native"] = json!({"protocol":protocol,"version":1});
            welcome["capabilities"]
                .as_array_mut()
                .unwrap()
                .push(json!("codec_registry"));
        }
    }

    fn lookup(&self, id: u32, action: Action, revision: u64) -> Result<Topic> {
        let b = self.bindings.get(&id).ok_or("INVALID_HANDLE")?;
        if b.action != action || b.revision != revision {
            return Err("DENIED");
        }
        Ok(b.topic.clone())
    }
}

impl Session {
    pub(super) async fn invalidate_native(&mut self, revision: u64) {
        self.state
            .topics
            .native
            .events
            .invalidations
            .fetch_add(self.native.bindings.len() as u64, Relaxed);
        self.native.bindings.clear();
        for (sid, _) in std::mem::take(&mut self.native.subs) {
            self.my_sids.remove(&sid);
            self.sid_topics.remove(&sid);
            self.feed_value(&json!({"op":"ERROR","code":"AUTH_REVOKED","sid":sid,"revision":revision,"retryable":false})).await;
        }
    }

    /// Require unique object keys even in nested filters and business documents.
    /// The legacy decoder is used on failure only to identify mixed JSON routes.
    /// A last-wins document must never reach a native owner or binding.
    pub(super) async fn native_text(&mut self, text: &str) -> Option<Flow> {
        let binary = self.native.codec != Codec::Json;
        if !binary && !self.active {
            return None;
        }
        let max_bytes = self.state.limits.limits.max_frame_bytes;
        match volts_protocol::native::parse_control(text, max_bytes) {
            Ok(req) if self.active && self.native_handles(&req) => {
                self.flush_publish_barrier().await;
                self.native_control(req).await;
                Some(Flow::Continue)
            }
            Err(_)
                if binary
                    || volts_protocol::decode_frame(&self.state.limits, text.as_bytes())
                        .is_ok_and(|req| {
                            self.native_handles(&req)
                                || req["topic"].as_str().is_some_and(|name| {
                                    self.state.topics.native_topic(name).is_some()
                                })
                                || matches!(req["op"].as_str(), Some("QUERY_NEXT" | "QUERY_CANCEL"))
                        }) =>
            {
                self.flush_publish_barrier().await;
                self.native_error("0", "INVALID_FRAME").await;
                if self.active {
                    Some(Flow::Continue)
                } else {
                    self.close(1008).await;
                    Some(Flow::Close)
                }
            }
            _ => None,
        }
    }

    fn native_handles(&self, req: &Value) -> bool {
        let op = req["op"].as_str().unwrap_or("");
        if op == "MOVE_VIEWPORT"
            && req["subId"]
                .as_str()
                .is_some_and(|s| self.native.subs.contains_key(s))
        {
            return true;
        }
        if op == "BIND" || req.get("topicHandle").is_some() {
            return true;
        }
        if matches!(op, "UNSUBSCRIBE" | "RESUME" | "BOOKMARK_ACK")
            && req["sid"]
                .as_str()
                .is_some_and(|s| self.native.subs.contains_key(s))
        {
            return true;
        }
        let bound = |v: &Value| {
            v["topic"]
                .as_str()
                .is_some_and(|s| self.state.topics.native_topic(s).is_some())
        };
        if op == "BATCH"
            && req["entries"]
                .as_array()
                .is_some_and(|items| items.iter().any(bound))
        {
            return true;
        }
        if req["topics"].as_array().is_some_and(|topics| {
            topics
                .iter()
                .filter_map(Value::as_str)
                .any(|name| self.state.topics.native_topic(name).is_some())
        }) {
            return true;
        }
        if dx::capability(op).is_some() {
            return false;
        }
        bound(req)
    }

    pub(super) async fn native_control(&mut self, req: Value) {
        let rid = req["rid"].as_str().unwrap_or("0");
        if let Err(code) = self.run_native(&req).await {
            if req["op"] == "BIND" {
                let e = &self.state.topics.native.events;
                match code {
                    "DENIED" => &e.denied,
                    "SCHEMA_MISMATCH" => &e.mismatch,
                    _ => &e.other_bind_errors,
                }
                .fetch_add(1, Relaxed);
            }
            self.native_error(rid, code).await;
        }
    }

    async fn native_error(&mut self, rid: &str, code: &str) {
        self.state.counters.rejected.fetch_add(1, Relaxed);
        self.feed_value(&json!({"op":"ERROR","rid":rid,"code":code,"retryable":matches!(code,"BUSY"|"DISK_PRESSURE"|"OUTCOME_UNKNOWN")})).await;
    }

    async fn run_native(&mut self, req: &Value) -> Result<()> {
        let rid = label(&req["rid"])?;
        if self.native.codec == Codec::Json && !self.state.topics.native.mixed {
            return Err(UNSUPPORTED);
        }
        if self.native.fixed && rid.bytes().all(|b| b.is_ascii_digit()) {
            return Err(BAD);
        }
        match req["op"].as_str() {
            Some("BIND") => {
                let fields = if self.native.fixed {
                    ["op", "rid", "topic", "access", "manifestHash", "layoutHash"]
                } else {
                    ["op", "rid", "topic", "access", "generation", "fingerprint"]
                };
                check_keys(req, &fields)?;
                if !self.native.negotiated {
                    return Err(UNSUPPORTED);
                }
                if self.native.bindings.len() >= self.state.limits.limits.max_subscriptions * 2 {
                    return Err("BUSY");
                }
                let action = match (self.native.fixed, req["access"].as_str()) {
                    (false, Some("publish")) | (true, Some("write")) => Action::Write,
                    (false, Some("subscribe")) | (true, Some("read")) => Action::Subscribe,
                    _ => return Err(BAD),
                };
                let name = label(&req["topic"])?;
                let revision = self.state.auth.revision();
                if self.auth_denial(action, name, rid, None).is_some() {
                    return Err("DENIED");
                }
                let topic = self
                    .state
                    .topics
                    .native_topic(name)
                    .ok_or(UNSUPPORTED)?
                    .clone();
                let l = &topic.layout;
                if !l.supports(self.native.codec) || (topic.read_only && action == Action::Write) {
                    return Err(UNSUPPORTED);
                }
                let matches = if self.native.fixed {
                    req["manifestHash"] == l.schema().hash() && req["layoutHash"] == l.fingerprint()
                } else {
                    req["generation"].as_u64() == Some(l.generation())
                        && req["fingerprint"] == l.fingerprint()
                };
                if !matches {
                    return Err("SCHEMA_MISMATCH");
                }
                if self.state.auth.revision() != revision {
                    return Err("POLICY_CHANGED");
                }
                let id = number()?;
                let mut reply = json!({"op":"BOUND","rid":rid,"topicHandle":id,"generation":l.generation(),
                    "fingerprint":l.fingerprint(),"topic":l.topic(),"schemaId":l.schema_id(),
                    "templateId":l.template_id(),"layoutVersion":l.version(),"journaled":topic.durable});
                if self.native.fixed {
                    reply["manifestHash"] = json!(l.schema().hash());
                    reply["layoutHash"] = json!(l.fingerprint());
                    reply["partition"] = json!(0);
                    reply["version"] = json!(l.version());
                    reply["blockLength"] = json!(l.block_length());
                    reply["deliveryModes"] = json!(["snapshot_live", "live", "replay"]);
                    reply["limits"] = json!({"maxFrameBytes":self.state.limits.limits.max_frame_bytes,
                        "maxPayloadBytes":self.state.limits.limits.max_payload_bytes});
                }
                self.native.bindings.insert(
                    id,
                    Binding {
                        topic,
                        action,
                        revision,
                    },
                );
                self.state.topics.native.events.binds.fetch_add(1, Relaxed);
                self.feed_value(&reply).await;
            }
            Some("PUBLISH") => {
                check_keys(
                    req,
                    &[
                        "op",
                        "rid",
                        "topic",
                        "key",
                        "data",
                        "delete",
                        "expectedVersion",
                        "producerId",
                        "producerSeq",
                        "receipt",
                    ],
                )?;
                if self.native.codec != Codec::Json {
                    return Err(UNSUPPORTED);
                }
                let p: PublishFrame = serde_json::from_value(req.clone()).map_err(|_| BAD)?;
                let topic = self
                    .state
                    .topics
                    .native_topic(&p.topic)
                    .ok_or(UNSUPPORTED)?
                    .clone();
                if self
                    .auth_denial(Action::Write, &p.topic, rid, None)
                    .is_some()
                {
                    return Err("DENIED");
                }
                let expected =
                    parse_expected_version(p.expected_version.as_deref()).map_err(|_| BAD)?;
                let producer = producer_identity(p.producer_id, p.producer_seq).map_err(|_| BAD)?;
                let floor = match (self.strict_receipt, p.receipt.as_deref()) {
                    (true, Some("DURABLE")) => Floor::Durable,
                    (false, None | Some("APPLIED")) => Floor::Applied,
                    _ => return Err(UNSUPPORTED),
                };
                let trace = self.begin_native_trace(topic.layout.topic());
                let body = match (p.data, p.delete.unwrap_or(false)) {
                    (Some(data), false) => {
                        topic.stats.json_input.fetch_add(1, Relaxed);
                        Some(
                            topic
                                .layout
                                .from_json(topic.layout.canonical(), &p.key, &data)
                                .map_err(|_| BAD)?
                                .into(),
                        )
                    }
                    (None, true) => None,
                    _ => return Err(BAD),
                };
                let write = Write {
                    trace,
                    layout: topic.layout.clone(),
                    key: p.key,
                    body,
                    expected,
                    floor,
                };
                self.commit_native(rid, topic, write, producer).await?;
            }
            Some("SUBSCRIBE_VIEWPORT") => self.native_viewport(req, rid).await?,
            Some("MOVE_VIEWPORT") => self.move_native(req, rid).await?,
            Some("SUBSCRIBE") => self.subscribe_native(req, rid).await?,
            Some("UNSUBSCRIBE") => {
                let sid = label(&req["sid"])?;
                let sub = self.native.subs.get(sid).ok_or(BAD)?;
                if req["epoch"] != sub.handle {
                    return Err(BAD);
                }
                self.native.subs.remove(sid);
                self.my_sids.remove(sid);
                self.sid_topics.remove(sid);
                self.feed_value(&json!({"op":"END","sid":sid,"epoch":req["epoch"]}))
                    .await;
                self.feed_value(&json!({"op":"ACK","rid":rid})).await;
            }
            _ => return Err(UNSUPPORTED),
        }
        Ok(())
    }

    pub(super) async fn native_publish(&mut self, bytes: &[u8]) {
        let max = self.state.limits.limits.max_frame_bytes;
        let parsed = if self.native.fixed {
            sbe_fixed::decode_publish(bytes, max)
        } else {
            decode_publish(bytes, max)
        };
        let Ok(p) = parsed else {
            self.state
                .topics
                .native
                .events
                .malformed
                .fetch_add(1, Relaxed);
            self.native_error("0", "INVALID_FRAME").await;
            return;
        };
        let rid = p.correlation.to_string();
        let prepared = (|| {
            let topic =
                self.native
                    .lookup(p.topic_handle, Action::Write, self.state.auth.revision())?;
            if self
                .auth_denial(Action::Write, topic.layout.topic(), &rid, None)
                .is_some()
            {
                return Err("DENIED");
            }
            if p.payload.len() > self.state.limits.limits.max_payload_bytes {
                return Err("TOO_LARGE");
            }
            if self.native.fixed && self.strict_receipt && p.floor != Floor::Durable {
                return Err(BAD);
            }
            if p.floor != Floor::Applied && !self.strict_receipt {
                return Err(UNSUPPORTED);
            }
            let codec = self.native.codec;
            let l = &topic.layout;
            let trace = self.begin_native_trace(l.topic());
            let body = if p.payload.is_empty() {
                None
            } else {
                let view = l.decode(codec, p.payload).map_err(|_| BAD)?;
                if view.key() != p.key {
                    return Err(BAD);
                }
                match codec {
                    Codec::Sbe => &topic.stats.sbe,
                    Codec::Protobuf => &topic.stats.protobuf,
                    Codec::Json => return Err(UNSUPPORTED),
                }
                .fetch_add(1, Relaxed);
                Some(if l.canonical() == codec {
                    view.shared_bytes()
                } else {
                    let converted = view.encode(l.canonical()).map_err(|_| BAD)?;
                    topic.stats.binary_ingress_conversions.fetch_add(1, Relaxed);
                    Arc::from(converted)
                })
            };
            let write = Write {
                trace,
                layout: l.clone(),
                body,
                key: p.key.to_owned(),
                floor: p.floor,
                expected: p.expected_version,
            };
            Ok((topic, write))
        })();
        let result = match prepared {
            Ok((topic, write)) => {
                self.commit_native(
                    &rid,
                    topic,
                    write,
                    p.producer.map(|(id, n)| (id.to_owned(), n)),
                )
                .await
            }
            Err(code) => Err(code),
        };
        if let Err(code) = result {
            if code == BAD {
                self.state
                    .topics
                    .native
                    .events
                    .invalid_body
                    .fetch_add(1, Relaxed);
            }
            self.native_error(&rid, code).await;
        }
    }

    // Both codecs and mixed JSON start after envelope decoding and write
    // authorization, immediately before validating or converting the body.
    fn begin_native_trace(&mut self, topic: &str) -> crate::stage_trace::NativeSample {
        let hub = &self.state.stage_trace;
        if !hub.enabled() {
            return None;
        }
        let ord = self.trace_publish_ord;
        self.trace_publish_ord = ord.wrapping_add(1);
        crate::stage_trace::NativeTrace::begin(hub, self.trace_conn_id, ord, topic)
    }

    async fn commit_native(
        &mut self,
        rid: &str,
        topic: Topic,
        write: Write,
        producer: Option<(String, u64)>,
    ) -> Result<()> {
        if self
            .replica_write(rid)
            .or_else(|| self.not_leader(rid))
            .is_some()
        {
            return Err("NOT_LEADER");
        }
        if self.state.disk_pressure.load(Relaxed) {
            return Err("DISK_PRESSURE");
        }
        if topic.read_only || (!topic.durable && write.floor != Floor::Applied) {
            return Err(UNSUPPORTED);
        }
        let admission = topic
            .admissions
            .clone()
            .try_read_owned()
            .map_err(|_| "BUSY")?;
        if *self.state.shutting_down.borrow() {
            return Err("BUSY");
        }
        let bytes = 128
            + write.key.len()
            + write.body.as_ref().map_or(0, |b| b.len())
            + producer.as_ref().map_or(0, |(id, _)| id.len());
        let name: Arc<str> = Arc::from(topic.layout.topic());
        let lane = self.state.commit_lanes.lane(&name);
        let trace_token = write.trace.as_ref().map(|sample| sample.enqueue());
        let w = QueuedWrite {
            rid: rid.to_owned(),
            write: Ok(PreparedWrite::native(write, admission)),
            producer,
            receipt_floor: None,
            bytes,
            trace_token,
        };
        let mut reply = lane
            .commit_reusing(&topic.engine, vec![Some(w)], Vec::new())
            .await
            .map_err(|_| "OUTCOME_UNKNOWN")?;
        let (_, result) = reply.results.pop().ok_or("OUTCOME_UNKNOWN")?;
        let response = match result {
            Ok(ack) => {
                topic.stats.receipts.fetch_add(1, Relaxed);
                let mut answer = ack.to_value(rid);
                if let Some(offset) = ack.applied_offset() {
                    answer["version"] = json!(offset.to_string());
                }
                answer
            }
            Err(error) => {
                self.state.counters.rejected.fetch_add(1, Relaxed);
                volts_error_frame(rid, &error)
            }
        };
        self.feed_value(&response).await;
        Ok(())
    }
}

fn start(req: &Value) -> Result<Start> {
    if let Some(b) = req.get("bookmark") {
        if req.get("mode").is_some_and(|v| v != "live") {
            return Err(BAD);
        }
        let value = if b.as_object().is_some_and(|o| o.len() == 1) {
            &b["0"]
        } else {
            b
        };
        return match label(value)? {
            "EPOCH" => Ok(Start::Epoch),
            "NOW" => Ok(Start::Live),
            n => n
                .parse::<u64>()
                .map(Start::After)
                .map_err(|_| "CURSOR_EXPIRED"),
        };
    }
    match req.get("mode").map(|v| v.as_str().unwrap_or_default()) {
        None | Some("snapshot_live") => Ok(Start::Snapshot),
        Some("live") => Ok(Start::Live),
        _ => Err(UNSUPPORTED),
    }
}

impl Session {
    pub(super) fn native_plan(
        &self,
        topic: &Topic,
        filter: Option<&Value>,
        select: Option<&Value>,
    ) -> Result<(Plan, Option<BTreeSet<String>>)> {
        let l = &topic.layout;
        let policy = self
            .state
            .read_fields
            .descriptor_for(self.cred.as_ref(), l.topic());
        let allowed = policy.as_ref().map(|p| &p.fields);
        let mut plan = Plan::bind(l, filter, allowed)?;
        if let Some(predicate) = policy.as_ref().and_then(|p| p.predicate.as_ref()) {
            plan = plan.restrict(Plan::bind(l, Some(predicate), None)?);
        }
        let selected = match select {
            Some(v) => {
                let list = v
                    .as_array()
                    .filter(|f| !f.is_empty() && f.len() <= 128)
                    .ok_or(BAD)?;
                let mut fields = BTreeSet::new();
                for item in list {
                    let path = label(item)?;
                    let name = path.strip_prefix('/').unwrap_or(path);
                    if allowed.is_some_and(|a| !a.contains(name)) {
                        return Err("DENIED");
                    }
                    if l.field(name).is_none() || !fields.insert(name.to_owned()) {
                        return Err(BAD);
                    }
                }
                Some(fields)
            }
            None => allowed.cloned(),
        };
        Ok((plan, selected))
    }

    fn native_display(&self, topic: &Topic, req: &Value) -> Result<Option<Display>> {
        let Some(scope) = req.get("conflationScope") else {
            return if req.get("conflationMs").is_none() && req.get("criticalEvent").is_none() {
                Ok(None)
            } else {
                Err(UNSUPPORTED)
            };
        };
        // A hidden status must not be observable via the timing of a flush.
        if self.visible_fields(topic.layout.topic()).is_some() {
            return Err("DENIED");
        }
        if scope != "replaceable_state" {
            return Err(UNSUPPORTED);
        }
        let delay = match req.get("conflationMs") {
            Some(v) => v.as_u64().filter(|n| (1..=60000).contains(n)).ok_or(BAD)?,
            None => crate::wire_conflation::DEFAULT_REPLACEABLE_FLUSH_MS,
        };
        let predicate = req
            .get("criticalEvent")
            .map(|v| {
                check_keys(v, &["field", "equals"])?;
                let field = label(&v["field"])?;
                let val = v.get("equals").ok_or(BAD)?;
                Plan::bind(
                    &topic.layout,
                    Some(&json!({"op":"eq","field":field,"value":val})),
                    None,
                )
            })
            .transpose()?;
        Ok(Some(Display {
            delay: Duration::from_millis(delay),
            predicate,
            status: topic.layout.field("status"),
            critical: topic.layout.field("critical"),
        }))
    }

    fn check_native_sid(&self, sid: &str) -> Result<()> {
        if self.my_sids.contains(sid)
            || self.viewport_subs.contains(sid)
            || self.preparing_sids.contains(sid)
            || self.dx.live.handles.contains_key(sid)
            || self.dx.rpc.owns(sid)
        {
            return Err(BAD);
        }
        if self.my_sids.len()
            + self.preparing_sids.len()
            + self.dx.live.handles.len()
            + self.dx.rpc.count()
            >= self.state.limits.limits.max_subscriptions
        {
            return Err("NO_SPACE");
        }
        Ok(())
    }

    async fn subscribe_native(&mut self, req: &Value, rid: &str) -> Result<()> {
        check_keys(
            req,
            &[
                "op",
                "rid",
                "sid",
                "topic",
                "topicHandle",
                "mode",
                "where",
                "select",
                "bookmark",
                "delta",
                "conflationScope",
                "conflationMs",
                "criticalEvent",
                "generation",
            ],
        )?;
        if req.get("delta").is_some_and(|v| v != false) {
            return Err(UNSUPPORTED);
        }
        let sid = label(&req["sid"])?;
        self.check_native_sid(sid)?;
        let revision = self.state.auth.revision();
        let (topic_handle, topic, codec) = if let Some(h) = req.get("topicHandle") {
            if req.get("topic").is_some() || req.get("select").is_some() {
                return Err(UNSUPPORTED);
            }
            let id = h.as_u64().and_then(|v| u32::try_from(v).ok()).ok_or(BAD)?;
            (
                id,
                self.native.lookup(id, Action::Subscribe, revision)?,
                self.native.codec,
            )
        } else {
            if self.native.codec != Codec::Json {
                return Err(UNSUPPORTED);
            }
            let topic = self
                .state
                .topics
                .native_topic(label(&req["topic"])?)
                .ok_or(UNSUPPORTED)?
                .clone();
            (0, topic, Codec::Json)
        };
        let name = topic.layout.topic();
        if self
            .entitlement_error(Action::Subscribe, name, rid, Some(sid))
            .is_some()
        {
            return Err("DENIED");
        }
        if self.visible_fields(name).is_some()
            && (codec != Codec::Json || req.get("select").is_none())
        {
            return Err("DENIED");
        }
        if req.get("generation").is_some_and(|v| {
            v != topic.layout.generation() && v != &format!("g{}", topic.layout.generation())
        }) {
            return Err("GENERATION_CHANGED");
        }
        let start = start(req)?;
        let display = self.native_display(&topic, req)?;
        let (plan, selected) = self.native_plan(&topic, req.get("where"), req.get("select"))?;
        let handle = number()?;
        let wake = self.native.wake.clone();
        let cap = self
            .state
            .delivery_queue_capacity
            .saturating_add(self.state.slow_client.backlog);
        let source = topic.clone();
        let register = move |engine: &mut Engine| {
            let owner = engine.native.as_mut().ok_or(UNSUPPORTED)?;
            let reader = Reader::new(&source, plan, wake, cap, owner.hold_limit(), display);
            let cut = owner.subscribe(&reader, start)?;
            Ok::<_, &'static str>((reader, cut))
        };
        let (reader, cut) = if topic.durable && matches!(start, Start::After(_) | Start::Epoch) {
            let engine = topic.engine.clone();
            tokio::task::spawn_blocking(move || register(&mut engine.blocking_write()))
                .await
                .map_err(|_| "BUSY")??
        } else {
            register(&mut *topic.engine.write().await)?
        };
        if self.state.auth.revision() != revision {
            return Err("POLICY_CHANGED");
        }
        let mut accepted = json!({"op":"ACCEPTED","rid":rid,"sid":sid,"epoch":handle,"subHandle":handle,
            "topicId":name,"generation":format!("g{}",topic.layout.generation()),"partitions":[0]});
        if self.native.fixed {
            accepted["op"] = json!("SUB_BOUND");
        }
        if let Some(selection) = req.get("select") {
            accepted["select"] = selection.clone();
        }
        self.feed_value(&accepted).await;
        let mut sub = Subscription {
            topic: topic.clone(),
            reader,
            handle,
            topic_handle,
            revision,
            codec,
            selected,
            cut,
            start,
            count: 0,
            dseq: 0,
            fixed: self.native.fixed,
            window: None,
        };
        if !matches!(start, Start::Live) {
            self.feed_value(&sub.marker(sid, true)).await;
        }
        self.my_sids.insert(sid.to_owned());
        self.sid_topics.insert(sid.to_owned(), name.to_owned());
        self.native.subs.insert(sid.to_owned(), sub);
        Ok(())
    }

    /// Drain one item at a time in rotation. The session acknowledges policy
    /// barriers only outside this step, after the preceding write is flushed.
    pub(super) async fn native_delivery(&mut self) {
        let c = &mut self.native;
        let next = c
            .subs
            .range::<String, _>((
                std::ops::Bound::Excluded(&c.last),
                std::ops::Bound::Unbounded,
            ))
            .chain(c.subs.range(..=c.last.clone()))
            .find_map(|(sid, sub)| sub.reader.pop_traced().map(|item| (sid.clone(), item)));
        let Some((sid, (item, trace))) = next else {
            return;
        };
        // Notify coalesces permits. A second reader may still have its
        // only frame queued even when the first one just became empty.
        if c.subs.len() > 1 {
            c.wake.notify_one();
        }
        c.last = sid.clone();
        let sub = c.subs.get_mut(&sid).unwrap();
        if self.state.auth.revision() != sub.revision
            || self.state.auth.check_session(self.cred.as_ref()).is_err()
        {
            return;
        }
        let result = sub.write(&sid, item, &mut self.out);
        let delivered = trace.is_some()
            && result.is_ok()
            && !self.out.is_empty()
            && self.out.refused_after_close == 0;
        if let Err(code) = result {
            c.subs.remove(&sid);
            self.my_sids.remove(&sid);
            self.sid_topics.remove(&sid);
            self.feed_value(&json!({"op":"ERROR","sid":sid,"code":code,"retryable":true}))
                .await;
        }
        self.state.counters.transmitted.fetch_add(1, Relaxed);
        self.flush().await;
        if delivered && !self.broken {
            if let Some(sample) = trace {
                sample.flushed();
            }
        }
    }
}

impl Subscription {
    fn marker(&mut self, sid: &str, begin: bool) -> Value {
        let op = match (self.start, begin) {
            (Start::Snapshot, true) => "SNAPSHOT_BEGIN",
            (Start::Snapshot, false) => "SNAPSHOT_END",
            (_, true) => "REPLAY_BEGIN",
            (_, false) => "REPLAY_END",
        };
        let mut marker = json!({"op":op,"sid":sid,"epoch":self.handle,"cut":self.cut.to_string()});
        if self.codec == Codec::Json {
            self.dseq += 1;
            marker["dseq"] = json!(self.dseq.to_string());
            marker["cut"] = json!({"0":self.cut.to_string()});
        }
        if !begin {
            marker["count"] = json!(self.count.to_string());
        }
        marker
    }

    fn write(&mut self, sid: &str, item: Item, out: &mut WsOut) -> Result<()> {
        let (change, row) = match item {
            Item::Expired => return Err("SLOW_CLIENT"),
            Item::End => {
                out.push_text(self.marker(sid, false).to_string());
                self.start = Start::Live;
                return Ok(());
            }
            Item::Row(change, row) => (change, row),
        };
        self.dseq = self.dseq.checked_add(1).ok_or("OVERFLOW")?;
        self.count += 1;
        match self.start {
            Start::Snapshot => &self.topic.stats.snapshot,
            Start::After(_) | Start::Epoch => &self.topic.stats.replay,
            Start::Live => &self.topic.stats.live,
        }
        .fetch_add(1, Relaxed);
        if self.window.is_some() {
            return self.advance_window(sid, change, row, out);
        }
        let visible = matches!(change, Change::Snapshot | Change::Upsert);
        if self.codec == Codec::Json {
            out.push_text(self.json_row(sid, change, &row));
        } else {
            let l = &self.topic.layout;
            let converted;
            let payload = if visible {
                let body = row.body.as_deref().ok_or("CORRUPT_LOG")?;
                if l.canonical() == self.codec {
                    body
                } else {
                    converted = l
                        .decode(l.canonical(), body)
                        .and_then(|v| v.encode(self.codec))
                        .map_err(|_| "CORRUPT_LOG")?;
                    self.topic
                        .stats
                        .binary_egress_conversions
                        .fetch_add(1, Relaxed);
                    &converted
                }
            } else {
                &[]
            };
            let d = Delivery {
                topic_handle: self.topic_handle,
                sub_handle: self.handle,
                epoch: self.handle.into(),
                dseq: self.dseq,
                offset: row.offset,
                version: row.version,
                change,
                key: &row.key,
                payload,
            };
            let payload = if self.fixed {
                sbe_fixed::encode_delivery(
                    &d,
                    row.previous_version,
                    row.ingest_ns,
                    DEFAULT_LIMITS.max_frame_bytes,
                )
            } else {
                d.encode(DEFAULT_LIMITS.max_frame_bytes)
            };
            out.push_binary(payload.map_err(|_| "TOO_LARGE")?);
            if visible {
                match self.codec {
                    Codec::Sbe => &self.topic.stats.sbe_output,
                    Codec::Protobuf => &self.topic.stats.protobuf_output,
                    Codec::Json => unreachable!(),
                }
                .fetch_add(1, Relaxed);
            }
        }
        Ok(())
    }

    fn json_row(&self, sid: &str, change: Change, r: &NativeRecord) -> String {
        let mut frame = json!({"sid":sid,"epoch":self.handle,"dseq":self.dseq.to_string()});
        if change != Change::Snapshot {
            frame["key"] = json!(r.key);
            frame["version"] = json!(r.version.to_string());
            frame["offset"] = json!(r.offset.to_string());
            frame["p"] = json!(0);
        }
        if matches!(change, Change::Delete | Change::FilterExit) {
            frame["op"] = json!("REMOVE");
            frame["reason"] = json!(if change == Change::Delete {
                "DELETE"
            } else {
                "FILTER_EXIT"
            });
            return frame.to_string();
        }
        // Splice only the broker-encoded compact JSON body. All client strings
        // and dynamic metadata are escaped by serde before insertion.
        let data = self
            .topic
            .projected(r, self.selected.as_ref(), self.revision);
        let snapshot = change == Change::Snapshot;
        frame["op"] = json!(if snapshot { "ROWS" } else { "UPSERT" });
        let mut text = frame.to_string();
        text.pop();
        if snapshot {
            text.push_str(",\"rows\":[");
            text.push_str(&json!({"key":r.key,"version":r.version.to_string()}).to_string());
            text.pop();
        }
        text.push_str(",\"data\":");
        text.push_str(&data);
        text.push_str(if snapshot { "}]}" } else { "}" });
        text
    }
}
