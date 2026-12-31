//! Pre-serialized outbound frames.
//!
//! The engine serializes each committed record body once per commit and shares it, as an
//! `Arc<str>`, across every subscriber. A per-subscriber frame is only a small descriptor
//! (`op`, `sid`, `epoch`, `dseq`) plus that shared body, so fanout to N subscribers costs one
//! JSON encode and N reference-count increments, with no per-subscriber allocation or copy.
//! The session writer renders the descriptor and WebSocket header straight into its socket
//! buffer ([`OutFrame::write_ws`]).

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock, Weak};

#[cfg(test)]
use std::cell::Cell;

use serde_json::Value;
use volts_views::{view_checksum, GroupImage};

use crate::wire_pool;

/// Legacy fixed body-reference threshold used by unit tests and backwards-compatible paths.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) const VECTORED_BODY_BYTES: usize = 16 * 1024;

/// Body-reference sweep points for per-transport egress (issue D6).
pub(crate) const BODY_REF_4K: usize = 4 * 1024;
pub(crate) const BODY_REF_16K: usize = 16 * 1024;
pub(crate) const BODY_REF_64K: usize = 64 * 1024;

#[derive(Debug, Clone)]
pub struct OutFrame {
    repr: Repr,
    /// Subscription id when known without materializing the frame body.
    delivery_sid: Option<Arc<str>>,
    /// SOW key of a keyed change (UPSERT or REMOVE), for latest-by-key slow-client holds.
    change_key: Option<Arc<str>>,
    /// Commit offset of a change frame (`0`: not a change), for resume cursors.
    offset: u64,
    /// The body is a delta against the subscriber's previous version of the key.
    delta: bool,
    /// Preempt ordinary wire batches on the session priority lane (set at emit time).
    priority: bool,
}

#[derive(Debug, Clone)]
enum Repr {
    DirectLive(DirectLiveUpsert),
    Text(String),
    Spliced {
        op: &'static str,
        wire: Arc<SubscriptionWireIdentity>,
        dseq: u64,
        body: Arc<str>,
    },
    /// `{"checksum":"<sum>",` followed by `rest`.
    #[allow(dead_code)]
    Checksummed {
        sum: Arc<LazyChecksum>,
        rest: String,
    },
    /// Grouped view marker with shared numeric tails.
    ViewGrouped {
        sum: Arc<LazyChecksum>,
        sid_json: Arc<str>,
        epoch: u32,
        dseq: u64,
        offset: Arc<str>,
    },
    ViewJoin {
        sid_json: Arc<str>,
        epoch: u32,
        dseq: u64,
        offset: Arc<str>,
        watermark: Arc<str>,
    },
}

/// Immutable commit-time data. Plain keys reuse the change key's allocation.
/// Escaped keys carry JSON string bytes, including their quotes.
#[derive(Debug, Clone)]
struct DirectLiveUpsert {
    wire: Arc<SubscriptionWireIdentity>,
    dseq: u64,
    offset: u64,
    escaped: Option<Arc<str>>,
    text: Arc<str>,
}

/// Whether `key` can be wrapped in quotes without JSON escaping.
pub(crate) fn is_plain_json_string_key(key: &str) -> bool {
    !key.bytes().any(|b| b == b'"' || b == b'\\' || b < 0x20)
}

const CHECKSUM_HEX: usize = 64;

/// Cached wire prefix for one subscription generation through the opening `dseq` quote.
#[derive(Debug)]
#[doc(hidden)]
pub struct SubscriptionWireIdentity {
    delivery_sid: Arc<str>,
    sid_json: Arc<str>,
    #[allow(dead_code)]
    epoch: u32,
    upsert_prefix: Arc<[u8]>,
    remove_prefix: Arc<[u8]>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct WireIdentityKey {
    delivery_ptr: usize,
    epoch: u32,
}

fn wire_prefix_tail(op: &str, sid_json: &str, epoch: u32) -> Vec<u8> {
    let mut out = Vec::with_capacity(40 + op.len() + sid_json.len());
    out.extend_from_slice(b"{\"op\":\"");
    out.extend_from_slice(op.as_bytes());
    out.extend_from_slice(b"\",\"sid\":");
    out.extend_from_slice(sid_json.as_bytes());
    out.extend_from_slice(b",\"epoch\":");
    out.extend_from_slice(itoa::Buffer::new().format(epoch).as_bytes());
    out.extend_from_slice(b",\"dseq\":\"");
    out
}

#[cfg(test)]
thread_local! {
    // The observed publish paths are synchronous. Other parallel tests may use
    // the global interner while this thread exercises its own delivery path.
    static WIRE_IDENTITY_INTERN_LOCKS: Cell<usize> = const { Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn reset_wire_identity_intern_locks_for_test() {
    WIRE_IDENTITY_INTERN_LOCKS.set(0);
}

#[cfg(test)]
pub(crate) fn wire_identity_intern_locks_for_test() -> usize {
    WIRE_IDENTITY_INTERN_LOCKS.get()
}

impl SubscriptionWireIdentity {
    pub(crate) fn new(sid_json: Arc<str>, delivery_sid: Arc<str>, epoch: u32) -> Arc<Self> {
        let sid = sid_json.as_ref();
        let upsert_prefix = wire_prefix_tail("UPSERT", sid, epoch);
        let remove_prefix = wire_prefix_tail("REMOVE", sid, epoch);
        Arc::new(Self {
            delivery_sid,
            sid_json,
            epoch,
            upsert_prefix: upsert_prefix.into(),
            remove_prefix: remove_prefix.into(),
        })
    }

    pub(crate) fn intern(sid_json: &Arc<str>, delivery_sid: &Arc<str>, epoch: u32) -> Arc<Self> {
        let key = WireIdentityKey {
            delivery_ptr: Arc::as_ptr(delivery_sid).cast::<()>() as usize,
            epoch,
        };
        #[cfg(test)]
        WIRE_IDENTITY_INTERN_LOCKS.set(WIRE_IDENTITY_INTERN_LOCKS.get() + 1);
        let mut guard = wire_identity_intern()
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        guard.retain(|_, weak| weak.strong_count() > 0);
        if let Some(strong) = guard.get(&key).and_then(|w| w.upgrade()) {
            return strong;
        }
        let created = Self::new(sid_json.clone(), delivery_sid.clone(), epoch);
        guard.insert(key, Arc::downgrade(&created));
        created
    }

    pub(crate) fn delivery_sid(&self) -> &str {
        &self.delivery_sid
    }

    pub(crate) fn sid_json(&self) -> &Arc<str> {
        &self.sid_json
    }

    fn prefix_for(&self, op: &str) -> &[u8] {
        if op == "REMOVE" {
            &self.remove_prefix
        } else {
            &self.upsert_prefix
        }
    }

    pub(crate) fn upsert_prefix_bytes(&self) -> &[u8] {
        &self.upsert_prefix
    }
}

fn wire_identity_intern() -> &'static Mutex<HashMap<WireIdentityKey, Weak<SubscriptionWireIdentity>>>
{
    static INTERN: OnceLock<Mutex<HashMap<WireIdentityKey, Weak<SubscriptionWireIdentity>>>> =
        OnceLock::new();
    INTERN.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Drop cached wire identity for a subscription generation after unsubscribe.
pub(crate) fn retire_subscription_wire_identity(delivery_sid: &str, epoch: u32) {
    #[cfg(test)]
    WIRE_IDENTITY_INTERN_LOCKS.set(WIRE_IDENTITY_INTERN_LOCKS.get() + 1);
    let mut guard = wire_identity_intern()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    guard.retain(|key, weak| {
        if key.epoch != epoch {
            return true;
        }
        match weak.upgrade() {
            Some(id) if id.delivery_sid.as_ref() == delivery_sid => false,
            Some(_) => true,
            None => false,
        }
    });
}

/// UTF-8 byte length of `n` in decimal (matches `itoa` / JSON number encoding).
#[inline(always)]
const fn u64_decimal_utf8_len(n: u64) -> usize {
    match n.checked_ilog10() {
        None => 1,
        Some(d) => d as usize + 1,
    }
}

fn dseq_utf8_len(dseq: u64) -> usize {
    u64_decimal_utf8_len(dseq)
}

fn write_spliced_head(out: &mut Vec<u8>, prefix: &[u8], dseq: u64) {
    out.extend_from_slice(prefix);
    out.extend_from_slice(itoa::Buffer::new().format(dseq).as_bytes());
    out.extend_from_slice(b"\",");
}

fn spliced_head_len(prefix: &[u8], dseq: u64) -> usize {
    prefix.len() + dseq_utf8_len(dseq) + 2
}

/// A grouped view's checksum at one cut. For all but small views it is computed by the first
/// session that writes it rather than by the commit.
#[derive(Debug)]
pub(crate) struct LazyChecksum {
    cut: u64,
    image: Mutex<Option<Arc<GroupImage>>>,
    text: OnceLock<String>,
}

impl LazyChecksum {
    pub fn new(cut: u64, image: Arc<GroupImage>) -> Self {
        Self {
            cut,
            image: Mutex::new(Some(image)),
            text: OnceLock::new(),
        }
    }

    pub fn ready(text: String) -> Self {
        Self {
            cut: 0,
            image: Mutex::default(),
            text: OnceLock::from(text),
        }
    }

    fn text(&self) -> &str {
        self.text.get_or_init(|| {
            let image = crate::sync::lock_unpoisoned(&self.image).take();
            view_checksum(self.cut, &image.unwrap_or_default().digest())
        })
    }

    /// Length of the checksum field without materializing a cold lazy checksum.
    fn text_len(&self) -> usize {
        self.text.get().map(String::len).unwrap_or(CHECKSUM_HEX)
    }

    #[cfg(test)]
    fn is_text_materialized(&self) -> bool {
        self.text.get().is_some()
    }
}

/// One committed change's shared frame body.
#[derive(Debug, Clone)]
pub(crate) struct ChangeBody {
    pub offset: u64,
    pub upsert: bool,
    /// `body` holds only the changed fields.
    pub delta: bool,
    pub body: Arc<str>,
}

impl ChangeBody {
    /// The change to `key` as a subscription's frame number `dseq`.
    #[cfg(test)]
    pub fn into_frame(
        self,
        sid_json: &Arc<str>,
        delivery_sid: &Arc<str>,
        epoch: u32,
        dseq: u64,
        key: Arc<str>,
    ) -> OutFrame {
        let frame = if self.upsert {
            OutFrame::upsert(sid_json, delivery_sid, epoch, dseq, self.body, key)
        } else {
            OutFrame::remove(sid_json, delivery_sid, epoch, dseq, self.body, key)
        };
        frame.at_offset(self.offset, self.delta)
    }

    pub fn into_frame_wire(
        self,
        wire: &Arc<SubscriptionWireIdentity>,
        dseq: u64,
        key: Arc<str>,
    ) -> OutFrame {
        let frame = if self.upsert {
            OutFrame::upsert_wire(wire, dseq, self.body, key)
        } else {
            OutFrame::remove_wire(wire, dseq, self.body, key)
        };
        frame.at_offset(self.offset, self.delta)
    }
}

/// Bytes a frame contributes to a session write: copied into the coalescing buffer, or
/// referenced from a shared (or owned) buffer for a vectored write.
pub(crate) enum WsChunk {
    Copied,
    Shared(Arc<str>),
    Owned(String),
}

impl OutFrame {
    pub fn from_text(text: String) -> Self {
        Self {
            repr: Repr::Text(text),
            delivery_sid: None,
            change_key: None,
            offset: 0,
            delta: false,
            priority: false,
        }
    }

    pub fn from_value(value: &Value) -> Self {
        let delivery_sid = value.get("sid").and_then(|v| v.as_str()).map(Arc::from);
        let mut frame =
            Self::from_text(serde_json::to_string(value).unwrap_or_else(|_| "{}".into()));
        frame.delivery_sid = delivery_sid;
        frame
    }

    pub(crate) fn view_join_marker(
        sid_json: Arc<str>,
        delivery_sid: Arc<str>,
        epoch: u32,
        dseq: u64,
        offset: Arc<str>,
        watermark: Arc<str>,
    ) -> Self {
        Self {
            repr: Repr::ViewJoin {
                sid_json,
                epoch,
                dseq,
                offset,
                watermark,
            },
            delivery_sid: Some(delivery_sid),
            change_key: None,
            offset: 0,
            delta: false,
            priority: false,
        }
    }

    pub(crate) fn view_grouped_marker(
        sum: Arc<LazyChecksum>,
        sid_json: Arc<str>,
        delivery_sid: Arc<str>,
        epoch: u32,
        dseq: u64,
        offset: Arc<str>,
    ) -> Self {
        Self {
            repr: Repr::ViewGrouped {
                sum,
                sid_json,
                epoch,
                dseq,
                offset,
            },
            delivery_sid: Some(delivery_sid),
            change_key: None,
            offset: 0,
            delta: false,
            priority: false,
        }
    }

    /// `{"op":"<op>","sid":<sid>,"epoch":<e>,"dseq":"<d>",` followed by the shared `body`.
    #[cfg(test)]
    pub(crate) fn spliced(
        op: &'static str,
        sid_json: &Arc<str>,
        delivery_sid: &Arc<str>,
        epoch: u32,
        dseq: u64,
        body: Arc<str>,
    ) -> Self {
        let wire = SubscriptionWireIdentity::intern(sid_json, delivery_sid, epoch);
        Self::spliced_wire(op, wire, dseq, body)
    }

    pub(crate) fn spliced_wire(
        op: &'static str,
        wire: Arc<SubscriptionWireIdentity>,
        dseq: u64,
        body: Arc<str>,
    ) -> Self {
        Self {
            repr: Repr::Spliced {
                op,
                wire,
                dseq,
                body,
            },
            delivery_sid: None,
            change_key: None,
            offset: 0,
            delta: false,
            priority: false,
        }
    }

    /// The object `rest` with `sum` as its first member, `checksum`.
    #[allow(dead_code)]
    pub(crate) fn checksummed(sum: Arc<LazyChecksum>, rest: &Value) -> Self {
        let sid = rest.get("sid").and_then(|v| v.as_str()).map(Arc::from);
        let mut frame = Self::from_value(rest);
        if let Repr::Text(text) = frame.repr {
            let rest = text.get(1..).unwrap_or("}").to_string();
            frame.repr = Repr::Checksummed { sum, rest };
        }
        frame.delivery_sid = sid;
        frame
    }

    /// Give up what the frame holds beyond its text, before it is kept in a backlog.
    pub(crate) fn settle(&mut self) {
        if let Repr::DirectLive(live) = &self.repr {
            self.repr = Repr::Spliced {
                op: "UPSERT",
                wire: live.wire.clone(),
                dseq: live.dseq,
                body: live.materialize_tail(self.change_key.as_deref()),
            };
            return;
        }
        if matches!(
            self.repr,
            Repr::Checksummed { .. } | Repr::ViewGrouped { .. } | Repr::ViewJoin { .. }
        ) {
            let mut out = Vec::with_capacity(self.len());
            self.write_json(&mut out);
            self.repr = Repr::Text(String::from_utf8(out).unwrap_or_default());
        }
    }

    /// Unprojected live UPSERT for a single direct reader (caller enforces eligibility).
    pub(crate) fn direct_live_upsert(
        wire: Arc<SubscriptionWireIdentity>,
        dseq: u64,
        offset: u64,
        key: Arc<str>,
        text: Arc<str>,
    ) -> Self {
        let escaped = (!is_plain_json_string_key(&key)).then(|| Arc::from(json_string(&key)));
        Self {
            repr: Repr::DirectLive(DirectLiveUpsert {
                wire,
                dseq,
                offset,
                escaped,
                text,
            }),
            delivery_sid: None,
            change_key: Some(key),
            offset,
            delta: false,
            priority: false,
        }
    }

    /// An UPSERT frame keyed by `key` (used for latest-by-key coalescing).
    #[cfg(test)]
    pub(crate) fn upsert(
        sid_json: &Arc<str>,
        delivery_sid: &Arc<str>,
        epoch: u32,
        dseq: u64,
        body: Arc<str>,
        key: Arc<str>,
    ) -> Self {
        let wire = SubscriptionWireIdentity::intern(sid_json, delivery_sid, epoch);
        Self::upsert_wire(&wire, dseq, body, key)
    }

    pub(crate) fn upsert_wire(
        wire: &Arc<SubscriptionWireIdentity>,
        dseq: u64,
        body: Arc<str>,
        key: Arc<str>,
    ) -> Self {
        let mut f = Self::spliced_wire("UPSERT", wire.clone(), dseq, body);
        f.change_key = Some(key);
        f
    }

    /// A REMOVE frame for `key`.
    #[cfg(test)]
    pub(crate) fn remove(
        sid_json: &Arc<str>,
        delivery_sid: &Arc<str>,
        epoch: u32,
        dseq: u64,
        body: Arc<str>,
        key: Arc<str>,
    ) -> Self {
        let wire = SubscriptionWireIdentity::intern(sid_json, delivery_sid, epoch);
        Self::remove_wire(&wire, dseq, body, key)
    }

    pub(crate) fn remove_wire(
        wire: &Arc<SubscriptionWireIdentity>,
        dseq: u64,
        body: Arc<str>,
        key: Arc<str>,
    ) -> Self {
        let mut f = Self::spliced_wire("REMOVE", wire.clone(), dseq, body);
        f.change_key = Some(key);
        f
    }

    /// SOW key of an UPSERT or REMOVE frame.
    pub fn change_key(&self) -> Option<&Arc<str>> {
        self.change_key.as_ref()
    }

    /// Tag a change frame with its commit offset and whether its body is a delta.
    pub(crate) fn at_offset(mut self, offset: u64, delta: bool) -> Self {
        self.offset = offset;
        self.delta = delta;
        self
    }

    pub(crate) fn with_priority(mut self, priority: bool) -> Self {
        self.priority = priority;
        self
    }

    #[allow(dead_code)]
    pub(crate) fn set_priority(&mut self, priority: bool) {
        self.priority = priority;
    }

    /// Commit offset of a change frame (`0` for other frames).
    pub fn offset(&self) -> u64 {
        self.offset
    }

    /// Whether this UPSERT carries only the fields that changed.
    pub fn is_delta(&self) -> bool {
        self.delta
    }

    /// The frame as JSON text (allocates for spliced frames).
    pub fn into_text(self) -> String {
        match self.repr {
            Repr::Text(t) => t,
            Repr::DirectLive(_)
            | Repr::Spliced { .. }
            | Repr::Checksummed { .. }
            | Repr::ViewGrouped { .. }
            | Repr::ViewJoin { .. } => {
                let mut out = Vec::with_capacity(self.len());
                self.write_json(&mut out);
                String::from_utf8(out).unwrap_or_default()
            }
        }
    }

    pub fn len(&self) -> usize {
        match &self.repr {
            Repr::DirectLive(live) => live.json_len(self.change_key.as_deref()),
            Repr::Text(t) => t.len(),
            Repr::Spliced {
                op,
                wire,
                dseq,
                body,
            } => spliced_head_len(wire.prefix_for(op), *dseq) + body.len(),
            Repr::Checksummed { rest, .. } => {
                CHECKSUM_OPEN.len() + CHECKSUM_HEX + CHECKSUM_CLOSE.len() + rest.len()
            }
            Repr::ViewGrouped {
                sum,
                sid_json,
                epoch,
                dseq,
                offset,
            } => view_grouped_marker_len(sum, sid_json, *epoch, *dseq, offset),
            Repr::ViewJoin {
                sid_json,
                epoch,
                dseq,
                offset,
                watermark,
            } => view_join_marker_len(sid_json, *epoch, *dseq, offset, watermark),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Subscription id without parsing grouped-view checksum bodies.
    pub fn delivery_sid(&self) -> Option<&str> {
        self.delivery_sid.as_deref().or_else(|| match &self.repr {
            Repr::DirectLive(live) => Some(live.wire.delivery_sid()),
            Repr::Spliced { wire, .. } => Some(wire.delivery_sid()),
            _ => None,
        })
    }

    /// The subscription a frame belongs to, if any.
    pub fn sid(&self) -> Option<String> {
        self.delivery_sid()
            .map(str::to_string)
            .or_else(|| match &self.repr {
                Repr::DirectLive(live) => Some(live.wire.delivery_sid().to_owned()),
                Repr::Spliced { wire, .. } => serde_json::from_str(wire.sid_json()).ok(),
                Repr::ViewGrouped { sid_json, .. } | Repr::ViewJoin { sid_json, .. } => {
                    serde_json::from_str(sid_json).ok()
                }
                Repr::Text(_) | Repr::Checksummed { .. } => {
                    self.to_value().get("sid")?.as_str().map(str::to_string)
                }
            })
    }

    /// Key of an UPSERT frame (used for latest-by-key coalescing).
    pub fn upsert_key(&self) -> Option<&Arc<str>> {
        match &self.repr {
            Repr::DirectLive(_) => self.change_key.as_ref(),
            Repr::Spliced { op, .. } if *op == "UPSERT" => self.change_key.as_ref(),
            _ => None,
        }
    }

    /// Whether this frame must end an in-progress session wire batch.
    pub(crate) fn closes_session_batch(&self) -> bool {
        match &self.repr {
            Repr::DirectLive(_) => false,
            Repr::Spliced { op, .. } => !matches!(*op, "UPSERT" | "REMOVE"),
            Repr::ViewGrouped { .. } | Repr::ViewJoin { .. } => true,
            Repr::Text(_) | Repr::Checksummed { .. } => true,
        }
    }

    /// Safety-critical keyed change that must preempt ordinary replaceable wire batches.
    pub(crate) fn is_priority_wire_frame(&self) -> bool {
        self.priority
    }

    pub fn to_value(&self) -> Value {
        match &self.repr {
            Repr::Text(t) => serde_json::from_str(t).unwrap_or(Value::Null),
            Repr::DirectLive(_)
            | Repr::Spliced { .. }
            | Repr::Checksummed { .. }
            | Repr::ViewGrouped { .. }
            | Repr::ViewJoin { .. } => {
                let mut out = Vec::with_capacity(self.len());
                self.write_json(&mut out);
                serde_json::from_slice(&out).unwrap_or(Value::Null)
            }
        }
    }

    /// Append the frame's JSON text to `out`.
    pub fn write_json(&self, out: &mut Vec<u8>) {
        match &self.repr {
            Repr::DirectLive(live) => live.write_json(out, self.change_key.as_deref()),
            Repr::Text(t) => out.extend_from_slice(t.as_bytes()),
            Repr::Spliced {
                op,
                wire,
                dseq,
                body,
            } => {
                write_spliced_head(out, wire.prefix_for(op), *dseq);
                out.extend_from_slice(body.as_bytes());
            }
            Repr::Checksummed { sum, rest, .. } => write_checksummed(out, sum, rest),
            Repr::ViewGrouped {
                sum,
                sid_json,
                epoch,
                dseq,
                offset,
            } => write_view_grouped_marker(out, sum, sid_json, *epoch, *dseq, offset),
            Repr::ViewJoin {
                sid_json,
                epoch,
                dseq,
                offset,
                watermark,
            } => write_view_join_marker(out, sid_json, *epoch, *dseq, offset, watermark),
        }
    }

    /// Append an unmasked WebSocket text frame (server to client) holding this frame to
    /// `out`. A body of at least `reference_from` bytes is not copied: the WebSocket header
    /// and JSON head go into `out` and the body is returned for the caller to write after
    /// them.
    pub(crate) fn write_ws(self, out: &mut Vec<u8>, reference_from: usize) -> WsChunk {
        match self.repr {
            Repr::DirectLive(live) => {
                let key = self.change_key.as_deref();
                let tail_len = live.tail_len(key);
                let prefix = live.wire.upsert_prefix_bytes();
                let mut digits = itoa::Buffer::new();
                let dseq = digits.format(live.dseq).as_bytes();
                ws_header(out, OPCODE_TEXT, prefix.len() + dseq.len() + 2 + tail_len);
                out.extend_from_slice(prefix);
                out.extend_from_slice(dseq);
                out.extend_from_slice(b"\",");
                if tail_len >= reference_from {
                    WsChunk::Shared(live.materialize_tail(key))
                } else {
                    live.write_tail(out, key);
                    WsChunk::Copied
                }
            }
            Repr::Text(t) => {
                ws_header(out, OPCODE_TEXT, t.len());
                if t.len() >= reference_from {
                    WsChunk::Owned(t)
                } else {
                    out.extend_from_slice(t.as_bytes());
                    WsChunk::Copied
                }
            }
            Repr::Spliced {
                op,
                wire,
                dseq,
                body,
            } => {
                let prefix = wire.prefix_for(op);
                let mut buf = itoa::Buffer::new();
                let digits = buf.format(dseq).as_bytes();
                let len = prefix.len() + digits.len() + 2 + body.len();
                ws_header(out, OPCODE_TEXT, len);
                out.extend_from_slice(prefix);
                out.extend_from_slice(digits);
                out.extend_from_slice(b"\",");
                if body.len() >= reference_from {
                    WsChunk::Shared(body)
                } else {
                    out.extend_from_slice(body.as_bytes());
                    WsChunk::Copied
                }
            }
            repr
            @ (Repr::Checksummed { .. } | Repr::ViewGrouped { .. } | Repr::ViewJoin { .. }) => {
                let frame = OutFrame {
                    repr,
                    delivery_sid: self.delivery_sid,
                    change_key: self.change_key,
                    offset: self.offset,
                    delta: self.delta,
                    priority: self.priority,
                };
                ws_header(out, OPCODE_TEXT, frame.len());
                frame.write_json(out);
                WsChunk::Copied
            }
        }
    }
}

const CHECKSUM_OPEN: &str = "{\"checksum\":\"";
const CHECKSUM_CLOSE: &str = "\",";

const VIEW_JOIN_WATERMARK_KEY: &[u8] = b"\"watermark\":\"";
const VIEW_JOIN_OFFSET_KEY: &[u8] = b"\",\"offset\":\"";
const VIEW_JOIN_TAIL_CLOSE: &[u8] = b"\"}";

const VIEW_GROUPED_REST_PREFIX: &[u8] = b"\"op\":\"VIEW_GROUPED\",\"sid\":";
const VIEW_GROUPED_EPOCH_KEY: &[u8] = b",\"epoch\":";
const VIEW_GROUPED_DSEQ_KEY: &[u8] = b",\"dseq\":\"";
const VIEW_GROUPED_OFFSET_KEY: &[u8] = b"\",\"offset\":\"";
const VIEW_GROUPED_REST_CLOSE: &[u8] = b"\"}";

fn write_checksummed_prefix(out: &mut Vec<u8>, sum: &LazyChecksum) {
    out.extend_from_slice(CHECKSUM_OPEN.as_bytes());
    out.extend_from_slice(sum.text().as_bytes());
    out.extend_from_slice(CHECKSUM_CLOSE.as_bytes());
}

fn write_checksummed(out: &mut Vec<u8>, sum: &LazyChecksum, rest: &str) {
    write_checksummed_prefix(out, sum);
    out.extend_from_slice(rest.as_bytes());
}

fn view_join_marker_len(
    sid_json: &str,
    epoch: u32,
    dseq: u64,
    offset: &str,
    watermark: &str,
) -> usize {
    head_len("VIEW_JOIN", sid_json, epoch, dseq)
        + VIEW_JOIN_WATERMARK_KEY.len()
        + watermark.len()
        + VIEW_JOIN_OFFSET_KEY.len()
        + offset.len()
        + VIEW_JOIN_TAIL_CLOSE.len()
}

fn write_view_join_marker(
    out: &mut Vec<u8>,
    sid_json: &str,
    epoch: u32,
    dseq: u64,
    offset: &str,
    watermark: &str,
) {
    write_head(out, "VIEW_JOIN", sid_json, epoch, dseq);
    out.extend_from_slice(VIEW_JOIN_WATERMARK_KEY);
    out.extend_from_slice(watermark.as_bytes());
    out.extend_from_slice(VIEW_JOIN_OFFSET_KEY);
    out.extend_from_slice(offset.as_bytes());
    out.extend_from_slice(VIEW_JOIN_TAIL_CLOSE);
}

fn view_grouped_marker_rest_len(sid_json: &str, epoch: u32, dseq: u64, offset: &str) -> usize {
    VIEW_GROUPED_REST_PREFIX.len()
        + sid_json.len()
        + VIEW_GROUPED_EPOCH_KEY.len()
        + itoa::Buffer::new().format(epoch).len()
        + VIEW_GROUPED_DSEQ_KEY.len()
        + itoa::Buffer::new().format(dseq).len()
        + VIEW_GROUPED_OFFSET_KEY.len()
        + offset.len()
        + VIEW_GROUPED_REST_CLOSE.len()
}

fn view_grouped_marker_len(
    sum: &LazyChecksum,
    sid_json: &str,
    epoch: u32,
    dseq: u64,
    offset: &str,
) -> usize {
    CHECKSUM_OPEN.len()
        + sum.text_len()
        + CHECKSUM_CLOSE.len()
        + view_grouped_marker_rest_len(sid_json, epoch, dseq, offset)
}

fn write_view_grouped_marker_rest(
    out: &mut Vec<u8>,
    sid_json: &str,
    epoch: u32,
    dseq: u64,
    offset: &str,
) {
    out.extend_from_slice(VIEW_GROUPED_REST_PREFIX);
    out.extend_from_slice(sid_json.as_bytes());
    out.extend_from_slice(VIEW_GROUPED_EPOCH_KEY);
    out.extend_from_slice(itoa::Buffer::new().format(epoch).as_bytes());
    out.extend_from_slice(VIEW_GROUPED_DSEQ_KEY);
    out.extend_from_slice(itoa::Buffer::new().format(dseq).as_bytes());
    out.extend_from_slice(VIEW_GROUPED_OFFSET_KEY);
    out.extend_from_slice(offset.as_bytes());
    out.extend_from_slice(VIEW_GROUPED_REST_CLOSE);
}

fn write_view_grouped_marker(
    out: &mut Vec<u8>,
    sum: &LazyChecksum,
    sid_json: &str,
    epoch: u32,
    dseq: u64,
    offset: &str,
) {
    write_checksummed_prefix(out, sum);
    write_view_grouped_marker_rest(out, sid_json, epoch, dseq, offset);
}

/// JSON digits for a commit offset, shared across subscribers at the same cut.
pub(crate) fn shared_u64_digits(n: u64) -> Arc<str> {
    Arc::from(itoa::Buffer::new().format(n))
}

pub const OPCODE_TEXT: u8 = 0x1;
pub const OPCODE_CLOSE: u8 = 0x8;
pub const OPCODE_PONG: u8 = 0xA;

/// RFC 6455 header for a final, unmasked frame of `len` payload bytes.
pub(crate) fn ws_header(out: &mut Vec<u8>, opcode: u8, len: usize) {
    out.push(0x80 | opcode);
    if len < 126 {
        out.push(len as u8);
    } else if len <= u16::MAX as usize {
        out.push(126);
        out.extend_from_slice(&(len as u16).to_be_bytes());
    } else {
        out.push(127);
        out.extend_from_slice(&(len as u64).to_be_bytes());
    }
}

fn head_len(op: &str, sid_json: &str, epoch: u32, dseq: u64) -> usize {
    // {"op":"  ","sid":  ,"epoch":  ,"dseq":"  ",
    7 + op.len()
        + 8
        + sid_json.len()
        + 9
        + itoa::Buffer::new().format(epoch).len()
        + 9
        + itoa::Buffer::new().format(dseq).len()
        + 2
}

fn write_head(out: &mut Vec<u8>, op: &str, sid_json: &str, epoch: u32, dseq: u64) {
    out.extend_from_slice(b"{\"op\":\"");
    out.extend_from_slice(op.as_bytes());
    out.extend_from_slice(b"\",\"sid\":");
    out.extend_from_slice(sid_json.as_bytes());
    out.extend_from_slice(b",\"epoch\":");
    out.extend_from_slice(itoa::Buffer::new().format(epoch).as_bytes());
    out.extend_from_slice(b",\"dseq\":\"");
    out.extend_from_slice(itoa::Buffer::new().format(dseq).as_bytes());
    out.extend_from_slice(b"\",");
}

pub(crate) fn json_string(s: &str) -> String {
    serde_json::to_string(s).unwrap_or_else(|_| "\"\"".into())
}

#[allow(dead_code)]
pub(crate) fn push_u64(out: &mut String, n: u64) {
    out.push_str(itoa::Buffer::new().format(n));
}

/// `{"op":"<op>","sid":<sid>,"epoch":<e>,"dseq":"<d>",` followed by a shared body.
pub(crate) fn splice(op: &str, sid_json: &str, epoch: u32, dseq: u64, body: &str) -> String {
    let mut out = Vec::with_capacity(head_len(op, sid_json, epoch, dseq) + body.len());
    write_head(&mut out, op, sid_json, epoch, dseq);
    out.extend_from_slice(body.as_bytes());
    String::from_utf8(out).unwrap_or_default()
}

/// Shared tail of an UPSERT: `"p":0,"offset":"<o>","key":<k>,"version":"<o>"[,"delta":true],"data":<doc>}`.
pub(crate) fn upsert_body(offset: u64, key_json: &str, doc: &Value, delta: bool) -> Arc<str> {
    let mut buf = upsert_head(offset, key_json, delta.then_some(0), 0);
    let _ = serde_json::to_writer(&mut buf, doc);
    buf.push(b'}');
    wire_pool::freeze_utf8(buf, "\"data\":null}")
}

/// Delta UPSERT tail naming the version it applies to:
/// `"p":0,"offset":"<o>","key":<k>,"version":"<o>","prev":"<p>","delta":true,"data":<fields>}`.
/// A client whose version of the key is not `prev` must not apply it.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn delta_body(offset: u64, key_json: &str, doc: &Value, prev: u64) -> Arc<str> {
    let mut data = Vec::new();
    let _ = serde_json::to_writer(&mut data, doc);
    delta_body_raw(offset, key_json, &data, prev)
}

/// [`delta_body`] with `data` already serialized as a JSON object.
pub(crate) fn delta_body_raw(offset: u64, key_json: &str, data: &[u8], prev: u64) -> Arc<str> {
    let mut buf = upsert_head(offset, key_json, Some(prev), data.len());
    buf.extend_from_slice(data);
    buf.push(b'}');
    wire_pool::freeze_utf8(buf, "\"data\":null}")
}

/// A shared full UPSERT for a raw key. Plain keys are quoted directly
/// in the pooled body buffer instead of allocating a temporary JSON string.
pub(crate) fn shared_upsert_body(offset: u64, key: &str, doc: &str) -> Arc<str> {
    if !is_plain_json_string_key(key) {
        return upsert_body_raw(offset, &json_string(key), doc, false);
    }
    let mut buf = wire_pool::acquire(upsert_change_tail_len(
        offset,
        key.len() + 2,
        doc.len(),
        None,
    ));
    append_upsert_tail_parts(
        &mut buf,
        offset,
        key.as_bytes(),
        true,
        doc.as_bytes(),
        None,
        &mut itoa::Buffer::new(),
    );
    wire_pool::freeze_utf8(buf, "\"data\":null}")
}

#[test]
fn shared_upserts_preserve_exact_wire_bytes_for_raw_keys() {
    let long = "a".repeat(65_536);
    let doc = r#"{"name":"h\\i","data":[1,2,3]}"#;
    for key in ["", "A123", "漢字🦀", "\"", "a\\b", "\0\n\u{1f}", &long] {
        for offset in [1, 9, 10, 999, 1_000, u64::MAX] {
            let encoded = json_string(key);
            let reference = upsert_body_raw(offset, &encoded, doc, false);
            let actual = shared_upsert_body(offset, key, doc);
            assert_eq!(actual, reference);
            assert_eq!(
                actual.len(),
                upsert_change_tail_len(offset, encoded.len(), doc.len(), None)
            );
        }
    }
}

/// [`upsert_body`] for a document already serialized as compact JSON.
pub(crate) fn upsert_body_raw(
    offset: u64,
    key_json: &str,
    doc_json: &str,
    delta: bool,
) -> Arc<str> {
    let mut buf = upsert_head(offset, key_json, delta.then_some(0), doc_json.len());
    buf.extend_from_slice(doc_json.as_bytes());
    buf.push(b'}');
    wire_pool::freeze_utf8(buf, "\"data\":null}")
}

impl DirectLiveUpsert {
    fn key<'a>(&'a self, raw: Option<&'a str>) -> &'a str {
        self.escaped
            .as_deref()
            .or(raw)
            .expect("direct UPSERT always has a change key")
    }

    fn tail_len(&self, raw: Option<&str>) -> usize {
        let len = self.key(raw).len() + if self.escaped.is_none() { 2 } else { 0 };
        upsert_change_tail_len(self.offset, len, self.text.len(), None)
    }

    fn json_len(&self, raw: Option<&str>) -> usize {
        spliced_head_len(self.wire.upsert_prefix_bytes(), self.dseq) + self.tail_len(raw)
    }

    fn write_tail(&self, out: &mut Vec<u8>, raw: Option<&str>) {
        append_upsert_tail_parts(
            out,
            self.offset,
            self.key(raw).as_bytes(),
            self.escaped.is_none(),
            self.text.as_bytes(),
            None,
            &mut itoa::Buffer::new(),
        );
    }

    fn write_json(&self, out: &mut Vec<u8>, raw: Option<&str>) {
        write_spliced_head(out, self.wire.upsert_prefix_bytes(), self.dseq);
        self.write_tail(out, raw);
    }

    fn materialize_tail(&self, raw: Option<&str>) -> Arc<str> {
        let mut buf = wire_pool::acquire(self.tail_len(raw));
        self.write_tail(&mut buf, raw);
        wire_pool::freeze_utf8(buf, "\"data\":null}")
    }
}

/// Session-buffer encoding for a replay UPSERT with an already quoted key.
pub(crate) fn write_upsert_change_ws(
    out: &mut Vec<u8>,
    reference_from: usize,
    wire: &SubscriptionWireIdentity,
    dseq: u64,
    offset: u64,
    key_json: &[u8],
    payload: &[u8],
) -> WsChunk {
    let tail_len = upsert_change_tail_len(offset, key_json.len(), payload.len(), None);
    let prefix = wire.upsert_prefix_bytes();
    if tail_len >= reference_from {
        let key_json_str = std::str::from_utf8(key_json).unwrap_or("\"\"");
        let payload_str = std::str::from_utf8(payload).unwrap_or("null");
        let body = upsert_body_raw(offset, key_json_str, payload_str, false);
        let mut dseq_buf = itoa::Buffer::new();
        let digits = dseq_buf.format(dseq).as_bytes();
        let len = prefix.len() + digits.len() + 2 + body.len();
        ws_header(out, OPCODE_TEXT, len);
        out.extend_from_slice(prefix);
        out.extend_from_slice(digits);
        out.extend_from_slice(b"\",");
        return WsChunk::Shared(body);
    }
    let mut dseq_buf = itoa::Buffer::new();
    let dseq_digits = dseq_buf.format(dseq);
    let frame_len = prefix.len() + dseq_digits.len() + 2 + tail_len;
    ws_header(out, OPCODE_TEXT, frame_len);
    out.extend_from_slice(prefix);
    out.extend_from_slice(dseq_digits.as_bytes());
    out.extend_from_slice(b"\",");
    let mut off_digits = itoa::Buffer::new();
    append_upsert_change_tail(out, offset, key_json, payload, None, &mut off_digits);
    WsChunk::Copied
}

/// Exact byte length of [`append_upsert_change_tail`] output (no serialization).
#[inline(always)]
pub(crate) const fn upsert_change_tail_len(
    offset: u64,
    key_json_len: usize,
    data_len: usize,
    prev: Option<u64>,
) -> usize {
    const PREFIX: usize = 16; // b"\"p\":0,\"offset\":\""
    const MID_KEY: usize = 8; // b"\",\"key\":"
    const MID_VERSION: usize = 12; // b",\"version\":\""
    const SUFFIX_FULL: usize = 9; // b"\",\"data\":"
    const SUFFIX_DELTA: usize = 22; // b"\",\"delta\":true,\"data\":"
    const MID_PREV: usize = 10; // b"\",\"prev\":\""
    const CLOSE: usize = 1; // '}'

    let off_len = u64_decimal_utf8_len(offset);
    let mut len = PREFIX + off_len + MID_KEY + key_json_len + MID_VERSION + off_len;
    match prev {
        None => {
            len += SUFFIX_FULL + data_len + CLOSE;
        }
        Some(prev) => {
            len += SUFFIX_DELTA + data_len + CLOSE;
            if prev > 0 {
                len += MID_PREV + u64_decimal_utf8_len(prev);
            }
        }
    }
    len
}

/// Append the shared UPSERT change object tail (after `dseq`) to `buf`.
pub(crate) fn append_upsert_change_tail(
    buf: &mut Vec<u8>,
    offset: u64,
    key_json: &[u8],
    data: &[u8],
    prev: Option<u64>,
    offset_digits: &mut itoa::Buffer,
) {
    append_upsert_tail_parts(buf, offset, key_json, false, data, prev, offset_digits);
}

fn append_upsert_tail_parts(
    buf: &mut Vec<u8>,
    offset: u64,
    key_json: &[u8],
    quote_plain: bool,
    data: &[u8],
    prev: Option<u64>,
    offset_digits: &mut itoa::Buffer,
) {
    let off = offset_digits.format(offset).as_bytes();
    buf.extend_from_slice(b"\"p\":0,\"offset\":\"");
    buf.extend_from_slice(off);
    buf.extend_from_slice(b"\",\"key\":");
    if quote_plain {
        buf.push(b'"');
    }
    buf.extend_from_slice(key_json);
    if quote_plain {
        buf.push(b'"');
    }
    buf.extend_from_slice(b",\"version\":\"");
    buf.extend_from_slice(off);
    if let Some(prev) = prev {
        if prev > 0 {
            buf.extend_from_slice(b"\",\"prev\":\"");
            buf.extend_from_slice(itoa::Buffer::new().format(prev).as_bytes());
        }
        buf.extend_from_slice(b"\",\"delta\":true,\"data\":");
    } else {
        buf.extend_from_slice(b"\",\"data\":");
    }
    buf.extend_from_slice(data);
    buf.push(b'}');
}

/// Prefix of [`append_upsert_change_tail`] before the JSON `data` payload.
pub(crate) fn append_upsert_change_open(
    buf: &mut Vec<u8>,
    offset: u64,
    key_json: &[u8],
    prev: Option<u64>,
    offset_digits: &mut itoa::Buffer,
) {
    let off = offset_digits.format(offset).as_bytes();
    buf.extend_from_slice(b"\"p\":0,\"offset\":\"");
    buf.extend_from_slice(off);
    buf.extend_from_slice(b"\",\"key\":");
    buf.extend_from_slice(key_json);
    buf.extend_from_slice(b",\"version\":\"");
    buf.extend_from_slice(off);
    if let Some(prev) = prev {
        if prev > 0 {
            buf.extend_from_slice(b"\",\"prev\":\"");
            buf.extend_from_slice(itoa::Buffer::new().format(prev).as_bytes());
        }
        buf.extend_from_slice(b"\",\"delta\":true,\"data\":");
    } else {
        buf.extend_from_slice(b"\",\"data\":");
    }
}

/// `prev`: `Some` for a delta; a non-zero value names the version the delta applies to.
fn upsert_head(offset: u64, key_json: &str, prev: Option<u64>, extra: usize) -> Vec<u8> {
    let mut buf: Vec<u8> = wire_pool::acquire(96 + key_json.len() + extra);
    let mut offset_digits = itoa::Buffer::new();
    append_upsert_change_open(
        &mut buf,
        offset,
        key_json.as_bytes(),
        prev,
        &mut offset_digits,
    );
    buf
}

pub(crate) fn remove_body(offset: u64, key_json: &str, reason: &str) -> Arc<str> {
    let cap = 64 + key_json.len() + reason.len();
    let mut buf = wire_pool::acquire(cap);
    buf.extend_from_slice(b"\"p\":0,\"offset\":\"");
    buf.extend_from_slice(itoa::Buffer::new().format(offset).as_bytes());
    buf.extend_from_slice(b"\",\"key\":");
    buf.extend_from_slice(key_json.as_bytes());
    buf.extend_from_slice(b",\"reason\":\"");
    buf.extend_from_slice(reason.as_bytes());
    buf.extend_from_slice(b"\"}");
    wire_pool::freeze_utf8(buf, "\"reason\":\"error\"}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn spliced_upsert_is_valid_json() {
        let doc = json!({"orderId": "k\"1", "px": 1.5});
        let body = upsert_body(7, &json_string("k\"1"), &doc, false);
        let text = splice("UPSERT", &json_string("s-1"), 1, 9, &body);
        let v: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(v["op"], "UPSERT");
        assert_eq!(v["sid"], "s-1");
        assert_eq!(v["dseq"], "9");
        assert_eq!(v["offset"], "7");
        assert_eq!(v["key"], "k\"1");
        assert_eq!(v["data"]["px"], 1.5);
        let rm = splice("REMOVE", "\"s\"", 2, 3, &remove_body(8, "\"k\"", "DELETE"));
        let v: Value = serde_json::from_str(&rm).unwrap();
        assert_eq!(v["reason"], "DELETE");
    }

    #[test]
    fn checksummed_delivery_sid_without_parsing_checksum_body() {
        let sum = LazyChecksum::ready("abc".repeat(64));
        let rest = json!({
            "op": "VIEW_GROUPED",
            "sid": "sub-77",
            "epoch": 1,
            "dseq": "2",
            "offset": "9",
        });
        let frame = OutFrame::checksummed(Arc::new(sum), &rest);
        assert_eq!(frame.delivery_sid(), Some("sub-77"));
    }

    #[test]
    fn priority_wire_frame_flag_without_body_scan() {
        use crate::wire_conflation::body_indicates_critical;

        let sid: Arc<str> = json_string("sub-pri").into();
        let delivery_sid: Arc<str> = Arc::from("sub-pri");
        let body = upsert_body(1, "\"k\"", &json!({"status": "FILLED"}), false);
        assert!(body_indicates_critical(body.as_ref()));

        let ordinary = OutFrame::spliced("UPSERT", &sid, &delivery_sid, 1, 1, body.clone());
        assert!(!ordinary.is_priority_wire_frame());

        let marked = ordinary.clone().with_priority(true);
        assert!(marked.is_priority_wire_frame());
    }

    #[test]
    fn spliced_frame_shares_its_body_and_renders_like_splice() {
        let sid: Arc<str> = json_string("sub-42").into();
        let body = upsert_body(3, "\"k\"", &json!({"a": 1}), false);
        let delivery_sid: Arc<str> = Arc::from("sub-42");
        let a = OutFrame::upsert(&sid, &delivery_sid, 1, 12_345, body.clone(), "k".into());
        let b = OutFrame::spliced("UPSERT", &sid, &delivery_sid, 1, 12_346, body.clone());
        assert_eq!(Arc::strong_count(&body), 3);
        let expected = splice("UPSERT", &sid, 1, 12_345, &body);
        assert_eq!(a.len(), expected.len());
        assert_eq!(a.clone().into_text(), expected);
        assert_eq!(a.to_value()["dseq"], "12345");
        assert_eq!(b.to_value()["dseq"], "12346");
        assert_eq!(a.upsert_key().map(|k| &**k), Some("k"));
    }

    #[test]
    fn delta_body_names_the_version_it_applies_to() {
        let body = delta_body(9, "\"k\"", &json!({"px": 2}), 7);
        let v: Value = serde_json::from_str(&splice("UPSERT", "\"s\"", 1, 3, &body)).unwrap();
        assert_eq!(
            (&v["version"], &v["prev"], &v["delta"], &v["data"]["px"]),
            (&json!("9"), &json!("7"), &json!(true), &json!(2))
        );
        let full = upsert_body(9, "\"k\"", &json!({"px": 2}), false);
        let v: Value = serde_json::from_str(&splice("UPSERT", "\"s\"", 1, 3, &full)).unwrap();
        assert!(v.get("prev").is_none() && v.get("delta").is_none());
    }

    fn oracle_upsert_change_tail_len(
        offset: u64,
        key_json: &[u8],
        data: &[u8],
        prev: Option<u64>,
    ) -> usize {
        let mut buf = Vec::new();
        let mut digits = itoa::Buffer::new();
        append_upsert_change_tail(&mut buf, offset, key_json, data, prev, &mut digits);
        buf.len()
    }

    #[test]
    fn u64_decimal_utf8_len_matches_itoa() {
        let samples = [0_u64, 1, 9, 10, 99, 100, 999_999, u64::MAX];
        for n in samples {
            assert_eq!(
                u64_decimal_utf8_len(n),
                itoa::Buffer::new().format(n).len(),
                "n={n}"
            );
        }
    }

    #[test]
    fn upsert_change_tail_len_is_const_pure_arithmetic() {
        const LEN: usize = upsert_change_tail_len(42, 4, 11, None);
        assert_eq!(LEN, 46 + 2 * 2 + 4 + 11);
    }

    #[test]
    fn upsert_change_tail_len_matches_oracle_on_numeric_boundaries() {
        for offset in [0_u64, 1, 9, 10, 99, 100, 999_999, u64::MAX] {
            for prev in [None, Some(0_u64), Some(7), Some(u64::MAX)] {
                let key_json = json_string("k");
                let data = br#"{"n":1}"#;
                let got = upsert_change_tail_len(offset, key_json.len(), data.len(), prev);
                let oracle = oracle_upsert_change_tail_len(offset, key_json.as_bytes(), data, prev);
                assert_eq!(got, oracle, "offset={offset} prev={prev:?}");
                let pooled_len = match prev {
                    None => upsert_body_raw(
                        offset,
                        &key_json,
                        std::str::from_utf8(data).unwrap(),
                        false,
                    )
                    .len(),
                    Some(0) => {
                        upsert_body_raw(offset, &key_json, std::str::from_utf8(data).unwrap(), true)
                            .len()
                    }
                    Some(p) => delta_body_raw(offset, &key_json, data, p).len(),
                };
                assert_eq!(got, pooled_len, "offset={offset} prev={prev:?}");
            }
        }
    }

    #[test]
    fn upsert_change_tail_len_matches_oracle_on_escaped_keys_and_payloads() {
        let keys = [
            "",
            "k\"1",
            "line\nbreak",
            "back\\slash",
            "注",
            "\u{0001}control",
        ];
        let payloads: &[&[u8]] = &[b"{}", b"null", br#"{"x":"y\"z"}"#, "日本".as_bytes(), &[]];
        for key in keys {
            let key_json = json_string(key);
            for data in payloads {
                for prev in [None, Some(7_u64)] {
                    let got = upsert_change_tail_len(12345, key_json.len(), data.len(), prev);
                    let oracle =
                        oracle_upsert_change_tail_len(12345, key_json.as_bytes(), data, prev);
                    assert_eq!(got, oracle, "key={key:?} data_len={}", data.len());
                }
            }
        }
    }

    #[test]
    fn direct_live_plain_keys_reuse_storage_and_escaped_keys_keep_the_original() {
        let sid: Arc<str> = Arc::from("s");
        let wire = SubscriptionWireIdentity::new(json_string(&sid).into(), sid.clone(), 7);
        let payload: Arc<str> = Arc::from(r#"{"n":10}"#);
        for (name, needs_escape) in [("ABC.注", false), ("a\"\\\u{0}\n", true)] {
            let key: Arc<str> = Arc::from(name);
            let frame = OutFrame::direct_live_upsert(
                wire.clone(),
                u64::MAX,
                u64::MAX,
                key.clone(),
                payload.clone(),
            );
            let Repr::DirectLive(live) = &frame.repr else {
                panic!("expected a direct frame");
            };
            assert_eq!(live.escaped.is_some(), needs_escape);
            assert!(Arc::ptr_eq(&live.wire, &wire));
            assert!(Arc::ptr_eq(&live.text, &payload));
            assert!(Arc::ptr_eq(frame.change_key().unwrap(), &key));
            assert_eq!(Arc::strong_count(&key), 2);
            assert_eq!(Arc::strong_count(&wire), 2);
            assert_eq!(Arc::strong_count(&sid), 2);
            let reference = OutFrame::upsert_wire(
                &wire,
                u64::MAX,
                upsert_body_raw(u64::MAX, &json_string(name), &payload, false),
                key.clone(),
            );
            assert_eq!(frame.to_value()["key"], name);
            assert_eq!(frame.into_text(), reference.into_text());
        }
    }

    #[test]
    fn direct_live_and_ws_len_match_encoded_bytes() {
        let sid: Arc<str> = json_string("sub-ws").into();
        let delivery: Arc<str> = Arc::from("sub-ws");
        let wire = SubscriptionWireIdentity::intern(&sid, &delivery, 3);
        let key = Arc::from(r#"k"注"#);
        let key_json: Arc<[u8]> = json_string(&key).into_bytes().into();
        let text: Arc<str> = Arc::from(r#"{"i":9}"#);
        for (offset, dseq) in [(0_u64, 0_u64), (999_999, 12_345_678_901_234_567)] {
            let live_frame =
                OutFrame::direct_live_upsert(wire.clone(), dseq, offset, key.clone(), text.clone());
            let mut json = Vec::new();
            live_frame.write_json(&mut json);
            assert_eq!(live_frame.len(), json.len());
            let mut ws = Vec::new();
            let chunk = live_frame.write_ws(&mut ws, usize::MAX);
            assert!(matches!(chunk, WsChunk::Copied));
            let tail_got = upsert_change_tail_len(offset, key_json.len(), text.len(), None);
            let tail_oracle =
                oracle_upsert_change_tail_len(offset, &key_json, text.as_bytes(), None);
            assert_eq!(tail_got, tail_oracle);
            let mut ws2 = Vec::new();
            write_upsert_change_ws(
                &mut ws2,
                usize::MAX,
                &wire,
                dseq,
                offset,
                &key_json,
                text.as_bytes(),
            );
            assert_eq!(ws.len(), ws2.len());
        }
    }

    /// Decode one unmasked server frame: (opcode, payload, bytes consumed).
    fn parse_ws(buf: &[u8]) -> (u8, Vec<u8>, usize) {
        let opcode = buf[0] & 0x0f;
        assert_eq!(buf[0] & 0x80, 0x80, "FIN");
        assert_eq!(buf[1] & 0x80, 0, "server frames are unmasked");
        let (len, at) = match buf[1] & 0x7f {
            126 => (u16::from_be_bytes([buf[2], buf[3]]) as usize, 4),
            127 => (
                u64::from_be_bytes(buf[2..10].try_into().unwrap()) as usize,
                10,
            ),
            n => (n as usize, 2),
        };
        (opcode, buf[at..at + len].to_vec(), at + len)
    }

    #[test]
    fn typed_view_grouped_marker_matches_json_value() {
        let sid: Arc<str> = json_string("view:grouped").into();
        let sum = Arc::new(LazyChecksum::ready("ab".repeat(32)));
        let delivery_sid: Arc<str> = Arc::from("view:grouped");
        let frame =
            OutFrame::view_grouped_marker(sum, sid, delivery_sid, 1, 9, shared_u64_digits(42));
        let mut raw = Vec::new();
        frame.clone().write_json(&mut raw);
        let text = frame.clone().into_text();
        let value: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(value["op"], "VIEW_GROUPED");
        assert_eq!(value["offset"], "42");
        assert_eq!(value["checksum"].as_str().unwrap().len(), 64);
        assert_eq!(serde_json::from_str::<Value>(&text).unwrap(), value);
    }

    fn render_frame_bytes(frame: &OutFrame) -> Vec<u8> {
        let mut out = Vec::new();
        frame.write_json(&mut out);
        out
    }

    #[test]
    fn view_marker_len_matches_rendered_bytes() {
        let cases = [
            (
                "join-escaped",
                OutFrame::view_join_marker(
                    json_string(r#"s"ub\line"#).into(),
                    Arc::from(r#"s"ub\line"#),
                    3,
                    99_999,
                    shared_u64_digits(0),
                    Arc::from(""),
                ),
            ),
            (
                "join-unicode",
                OutFrame::view_join_marker(
                    json_string("注文🔔").into(),
                    Arc::from("注文🔔"),
                    1,
                    7,
                    shared_u64_digits(12),
                    Arc::from("水💧印"),
                ),
            ),
            (
                "grouped-ready-64",
                OutFrame::view_grouped_marker(
                    Arc::new(LazyChecksum::ready("cd".repeat(32))),
                    json_string("v:g").into(),
                    Arc::from("v:g"),
                    2,
                    1,
                    shared_u64_digits(5),
                ),
            ),
            (
                "grouped-ready-empty",
                OutFrame::view_grouped_marker(
                    Arc::new(LazyChecksum::ready(String::new())),
                    json_string("v").into(),
                    Arc::from("v"),
                    0,
                    0,
                    shared_u64_digits(1),
                ),
            ),
            (
                "grouped-escaped-sid",
                OutFrame::view_grouped_marker(
                    Arc::new(LazyChecksum::ready("ef".repeat(32))),
                    json_string(r#"a"b"#).into(),
                    Arc::from(r#"a"b"#),
                    9,
                    8_765,
                    shared_u64_digits(77),
                ),
            ),
        ];
        for (name, frame) in cases {
            let rendered = render_frame_bytes(&frame);
            assert_eq!(frame.len(), rendered.len(), "{name}: len vs render");
            assert_eq!(frame.len(), frame.len(), "{name}: len idempotent");
            let again = render_frame_bytes(&frame);
            assert_eq!(rendered, again, "{name}: stable render");
            serde_json::from_slice::<Value>(&rendered).unwrap_or_else(|e| panic!("{name}: {e}"));
        }
    }

    #[test]
    fn view_grouped_len_does_not_materialize_cold_checksum() {
        use std::sync::Arc as StdArc;

        use volts_views::GroupImage;

        let sum = StdArc::new(LazyChecksum::new(42, StdArc::new(GroupImage::default())));
        assert!(!sum.is_text_materialized());
        let sid: Arc<str> = json_string("cold").into();
        let frame = OutFrame::view_grouped_marker(
            sum.clone(),
            sid,
            Arc::from("cold"),
            1,
            2,
            shared_u64_digits(3),
        );
        let len_a = frame.len();
        let len_b = frame.len();
        assert_eq!(len_a, len_b);
        assert!(
            !sum.is_text_materialized(),
            "repeated len() must not populate cold checksum"
        );
        let rendered = render_frame_bytes(&frame);
        assert_eq!(len_a, rendered.len());
        assert!(
            sum.is_text_materialized(),
            "write_json may materialize checksum"
        );
    }

    fn legacy_head_bytes(op: &str, sid_json: &str, epoch: u32, dseq: u64) -> Vec<u8> {
        let mut out = Vec::new();
        write_head(&mut out, op, sid_json, epoch, dseq);
        out
    }

    #[test]
    fn spliced_wire_head_matches_legacy_encoder() {
        let long_sid = "k".repeat(200);
        let cases: &[(&str, &str, &str, u32, &[u64])] = &[
            (
                "standard",
                "UPSERT",
                "sub-42",
                1,
                &[1, 9, 12_345, 99_999_999_999_999],
            ),
            ("escaped-sid", "REMOVE", r#"quote"and\slash"#, 2, &[1, 42]),
            ("unicode-sid", "UPSERT", "注文🔔", 1, &[7]),
            ("long-sid", "UPSERT", long_sid.as_str(), 3, &[100]),
        ];
        for (name, op, sid, epoch, dseqs) in cases {
            let sid_json = json_string(sid);
            let delivery: Arc<str> = Arc::from(*sid);
            let sid_arc: Arc<str> = sid_json.clone().into();
            let wire = SubscriptionWireIdentity::intern(&sid_arc, &delivery, *epoch);
            let prefix = wire.prefix_for(op);
            for &dseq in *dseqs {
                let mut fast = Vec::new();
                write_spliced_head(&mut fast, prefix, dseq);
                let legacy = legacy_head_bytes(op, &sid_json, *epoch, dseq);
                assert_eq!(fast, legacy, "{name} dseq={dseq}");
                assert_eq!(
                    spliced_head_len(prefix, dseq),
                    head_len(op, &sid_json, *epoch, dseq),
                    "{name} len dseq={dseq}"
                );
            }
        }
        let shared_sid: Arc<str> = json_string("multi").into();
        let shared_delivery: Arc<str> = Arc::from("multi");
        let shared_wire = SubscriptionWireIdentity::intern(&shared_sid, &shared_delivery, 1);
        for (op, dseq) in [("UPSERT", 1_u64), ("REMOVE", 2), ("UPSERT", 3)] {
            let body: Arc<str> = Arc::from("\"n\":1}");
            let frame = OutFrame::spliced_wire(op, shared_wire.clone(), dseq, body);
            let expected = splice(op, &shared_sid, 1, dseq, "\"n\":1}");
            assert_eq!(frame.len(), expected.len(), "multi {op} {dseq}");
            assert_eq!(frame.into_text(), expected, "multi {op} {dseq}");
        }
    }

    #[test]
    fn live_wire_path_avoids_interner_and_matches_oracle() {
        reset_wire_identity_intern_locks_for_test();
        let raw: Arc<str> = Arc::from(r#"s"注文\x"#);
        let sid: Arc<str> = json_string(&raw).into();
        let wire = SubscriptionWireIdentity::new(sid.clone(), raw.clone(), 7);
        let key: Arc<str> = Arc::from("k");
        for (upsert, dseq, offset) in [(true, 9u64, 3), (false, 10, 11), (true, u64::MAX, 99)] {
            let body = if upsert {
                upsert_body(offset, r#""k""#, &serde_json::json!({"n": 1}), true)
            } else {
                remove_body(offset, r#""k""#, "DELETE")
            };
            let change = ChangeBody {
                offset,
                upsert,
                delta: upsert,
                body,
            };
            let frame = change.clone().into_frame_wire(&wire, dseq, key.clone());
            let legacy = change.into_frame(&sid, &raw, 7, dseq, key.clone());
            assert_eq!(frame.len(), legacy.len());
            assert_eq!(frame.delivery_sid(), Some(raw.as_ref()));
            assert_eq!(frame.offset(), offset);
            assert_eq!(frame.is_delta(), upsert);
            assert_eq!(frame.into_text(), legacy.into_text());
        }
        reset_wire_identity_intern_locks_for_test();
        for (upsert, dseq) in [(true, 1u64), (false, 2)] {
            let body = if upsert {
                upsert_body(1, r#""k""#, &serde_json::json!({}), false)
            } else {
                remove_body(1, r#""k""#, "X")
            };
            let _ = ChangeBody {
                offset: 1,
                upsert,
                delta: false,
                body,
            }
            .into_frame_wire(&wire, dseq, key.clone());
        }
        assert_eq!(wire_identity_intern_locks_for_test(), 0);
    }

    #[test]
    fn spliced_ws_digits_and_exact_payload_boundaries() {
        let raw: Arc<str> = Arc::from("A\"\\🦀");
        let sid: Arc<str> = json_string(&raw).into();
        for (epoch, dseq) in [(1u32, 9u64), (10, 10), (u32::MAX, u64::MAX)] {
            let wire = SubscriptionWireIdentity::new(sid.clone(), raw.clone(), epoch);
            for op in ["UPSERT", "REMOVE"] {
                let prefix = format!(
                    "{{\"op\":\"{op}\",\"sid\":{sid},\"epoch\":{epoch},\"dseq\":\"{dseq}\","
                );
                for payload_len in [125usize, 126, 65_535, 65_536] {
                    let empty_tail = "\"value\":\"\"}";
                    let pad = "a".repeat(payload_len - prefix.len() - empty_tail.len());
                    let body: Arc<str> = format!("\"value\":\"{pad}\"}}").into();
                    let expected = format!("{prefix}{body}");
                    assert_eq!(expected.len(), payload_len);
                    for cut in [body.len(), body.len() + 1] {
                        let frame = OutFrame::spliced_wire(op, wire.clone(), dseq, body.clone());
                        assert_eq!(frame.len(), payload_len);
                        let mut out = vec![0xaa];
                        match frame.write_ws(&mut out, cut) {
                            WsChunk::Shared(b) => {
                                assert_eq!(cut, body.len());
                                assert!(Arc::ptr_eq(&b, &body));
                                out.extend_from_slice(b.as_bytes());
                            }
                            WsChunk::Copied => assert!(cut > body.len()),
                            WsChunk::Owned(_) => panic!("unexpected owned body"),
                        }
                        assert_eq!(out[0], 0xaa);
                        let (opcode, payload, used) = parse_ws(&out[1..]);
                        assert_eq!(opcode, OPCODE_TEXT);
                        assert_eq!(used + 1, out.len());
                        assert_eq!(payload.as_slice(), expected.as_bytes());
                    }
                }
            }
        }
    }

    #[test]
    fn ws_payload_oracle_at_header_length_boundaries() {
        let sid: Arc<str> = json_string("s").into();
        let delivery: Arc<str> = Arc::from("s");
        let wire = SubscriptionWireIdentity::intern(&sid, &delivery, 1);
        for pad in [100usize, 125, 126, 200, 65_535, 70_000] {
            let doc = json!({"pad": "x".repeat(pad)});
            let body = upsert_body(1, "\"k\"", &doc, false);
            let frame = OutFrame::upsert_wire(&wire, 1, body.clone(), "k".into());
            let legacy = OutFrame::upsert(&sid, &delivery, 1, 1, body, "k".into());
            let expected = legacy.into_text();
            let mut out = Vec::new();
            let chunk = frame.write_ws(&mut out, VECTORED_BODY_BYTES);
            match chunk {
                WsChunk::Copied => {}
                WsChunk::Shared(b) => out.extend_from_slice(b.as_bytes()),
                WsChunk::Owned(t) => out.extend_from_slice(t.as_bytes()),
            }
            let (op, payload, _) = parse_ws(&out);
            assert_eq!(op, OPCODE_TEXT);
            assert_eq!(String::from_utf8(payload).unwrap(), expected, "pad {pad}");
        }
    }

    #[test]
    fn ws_frames_carry_the_exact_json_at_every_length_class() {
        let sid: Arc<str> = json_string("s").into();
        for size in [10usize, 125, 126, 200, 65_535, 70_000] {
            let doc = json!({"pad": "x".repeat(size)});
            let body = upsert_body(1, "\"k\"", &doc, false);
            let delivery_sid: Arc<str> = Arc::from("s");
            let frame = OutFrame::upsert(&sid, &delivery_sid, 1, 1, body.clone(), "k".into());
            let expected = frame.clone().into_text();
            let mut out = Vec::new();
            let chunk = frame.write_ws(&mut out, VECTORED_BODY_BYTES);
            match chunk {
                WsChunk::Copied => {}
                WsChunk::Shared(b) => out.extend_from_slice(b.as_bytes()),
                WsChunk::Owned(t) => out.extend_from_slice(t.as_bytes()),
            }
            let (op, payload, used) = parse_ws(&out);
            assert_eq!(op, OPCODE_TEXT);
            assert_eq!(used, out.len());
            assert_eq!(String::from_utf8(payload).unwrap(), expected, "size {size}");
        }
        let text = "y".repeat(VECTORED_BODY_BYTES + 1);
        let mut out = Vec::new();
        assert!(matches!(
            OutFrame::from_text(text.clone()).write_ws(&mut out, VECTORED_BODY_BYTES),
            WsChunk::Owned(t) if t == text
        ));
    }

    #[test]
    fn wire_body_pool_preserves_frame_bytes() {
        use crate::wire_pool;

        fn build_bodies() -> [Arc<str>; 3] {
            [
                upsert_body(42, "\"k\"", &json!({"z": 1}), false),
                delta_body_raw(9, "\"k\"", br#"{"px":2}"#, 7),
                remove_body(5, "\"k\"", "FILTER_EXIT"),
            ]
        }

        wire_pool::set_pool_enabled_for_test(Some(true));
        wire_pool::reset_for_test();
        let pooled = build_bodies();

        wire_pool::set_pool_enabled_for_test(Some(false));
        wire_pool::reset_for_test();
        let direct = build_bodies();

        for (i, name) in ["upsert", "delta", "remove"].iter().enumerate() {
            assert_eq!(&*pooled[i], &*direct[i], "{name}: body parity");
            let sid: Arc<str> = json_string("s").into();
            let delivery: Arc<str> = Arc::from("s");
            let wire = SubscriptionWireIdentity::intern(&sid, &delivery, 1);
            let frame_pool = OutFrame::upsert_wire(&wire, 3, pooled[i].clone(), "k".into());
            let frame_direct = OutFrame::upsert_wire(&wire, 3, direct[i].clone(), "k".into());
            assert_eq!(
                frame_pool.into_text(),
                frame_direct.into_text(),
                "{name}: frame"
            );
        }
        wire_pool::reset_for_test();
    }
}
