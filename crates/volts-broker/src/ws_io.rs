//! Server-side WebSocket egress: frames are encoded straight into one coalescing buffer per
//! session and written with as few syscalls as possible. Large bodies (SOW `ROWS` chunks,
//! big documents) are written from their shared buffers with vectored writes instead of
//! being copied. WebSocket framing is handled by tungstenite; application text
//! payloads are decoded by [`crate::ws_inbound::decode_inbound_message`].

use std::io::IoSlice;
use std::sync::Arc;

use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::Role;
use tokio_tungstenite::WebSocketStream;

use crate::ack::Ack;
use crate::frame::{
    write_upsert_change_ws, ws_header, OutFrame, SubscriptionWireIdentity, WsChunk, BODY_REF_16K,
    BODY_REF_4K, BODY_REF_64K, OPCODE_CLOSE, OPCODE_PONG, OPCODE_TEXT,
};
use crate::server::AppState;

pub(crate) type WsStream = WebSocketStream<hyper_util::rt::TokioIo<hyper::upgrade::Upgraded>>;

/// Max IO slices handed to one `writev` (well under `IOV_MAX`).
const MAX_IOVECS: usize = 64;

/// How a session encodes bodies and issues socket writes (D6).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EgressWritePlan {
    /// Bodies at least this large may be referenced for a separate write after the header.
    pub body_reference_bytes: usize,
    /// Whether the writer should batch multiple parts into one `write_vectored` call.
    pub socket_vectored: bool,
}

/// Bounds for coalescing contiguous already-ready frames before one socket write (D3).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ReadyPrefixBudget {
    pub max_frames: usize,
    pub max_bytes: usize,
}

impl ReadyPrefixBudget {
    pub(crate) fn from_runtime() -> Self {
        Self {
            max_frames: crate::runtime_tuning::ws_ready_prefix_max_frames(),
            max_bytes: crate::runtime_tuning::ws_ready_prefix_max_bytes(),
        }
    }
}

/// Outcome of draining a ready-prefix batch into a [`WsOut`] buffer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ReadyPrefixCoalesce {
    pub frames: u64,
    pub trace_flush_keys: Vec<crate::stage_trace::TraceFlushKey>,
}

fn push_with_trace(
    out: &mut WsOut,
    frame: OutFrame,
    keys: &mut Vec<crate::stage_trace::TraceFlushKey>,
    collect: bool,
    topic_for: &mut impl FnMut(&OutFrame) -> Option<String>,
) {
    if collect {
        let offset = frame.offset();
        if offset > 0 {
            if let Some(topic) = topic_for(&frame) {
                keys.push(crate::stage_trace::TraceFlushKey { topic, offset });
            }
        }
    }
    out.push(frame);
}

/// Push `first` and, when `batch` is enabled, every contiguous ready frame up to `budget`.
pub(crate) fn coalesce_ready_prefix(
    out: &mut WsOut,
    first: OutFrame,
    budget: ReadyPrefixBudget,
    batch: bool,
    mut topic_for: impl FnMut(&OutFrame) -> Option<String>,
    mut recv_ready: impl FnMut() -> Option<OutFrame>,
) -> ReadyPrefixCoalesce {
    let collect = crate::stage_trace::recording_global().is_some();
    let mut trace_flush_keys = Vec::new();
    push_with_trace(out, first, &mut trace_flush_keys, collect, &mut topic_for);
    let mut frames = 1u64;
    if batch {
        while (frames as usize) < budget.max_frames && out.buffered_bytes() < budget.max_bytes {
            let Some(frame) = recv_ready() else {
                break;
            };
            push_with_trace(out, frame, &mut trace_flush_keys, collect, &mut topic_for);
            frames += 1;
        }
    }
    ReadyPrefixCoalesce {
        frames,
        trace_flush_keys,
    }
}

/// Drain up to `budget` ready frames when no leading frame was received asynchronously.
pub(crate) fn drain_ready_prefix(
    out: &mut WsOut,
    budget: ReadyPrefixBudget,
    batch: bool,
    mut topic_for: impl FnMut(&OutFrame) -> Option<String>,
    mut recv_ready: impl FnMut() -> Option<OutFrame>,
) -> ReadyPrefixCoalesce {
    let collect = crate::stage_trace::recording_global().is_some();
    let mut trace_flush_keys = Vec::new();
    let mut frames = 0u64;
    let frame_cap = if batch { budget.max_frames } else { 1 };
    while (frames as usize) < frame_cap && out.buffered_bytes() < budget.max_bytes {
        let Some(frame) = recv_ready() else {
            break;
        };
        push_with_trace(out, frame, &mut trace_flush_keys, collect, &mut topic_for);
        frames += 1;
    }
    ReadyPrefixCoalesce {
        frames,
        trace_flush_keys,
    }
}

impl EgressWritePlan {
    /// Select thresholds from transport class and the socket's vectored capability.
    pub fn for_session(tls: bool, write_vectored: bool) -> Self {
        match (tls, write_vectored) {
            (false, true) => Self {
                body_reference_bytes: BODY_REF_4K,
                socket_vectored: true,
            },
            (false, false) => Self {
                body_reference_bytes: usize::MAX,
                socket_vectored: false,
            },
            (true, true) => Self {
                body_reference_bytes: BODY_REF_16K,
                socket_vectored: false,
            },
            (true, false) => Self {
                body_reference_bytes: BODY_REF_64K,
                socket_vectored: false,
            },
        }
    }
}

/// Whether `stream` advertises efficient `write_vectored` support.
pub(crate) fn socket_write_vectored<S: tokio::io::AsyncWrite + ?Sized>(stream: &S) -> bool {
    stream.is_write_vectored()
}

/// After a write, a coalescing buffer that grew past this (a replay or snapshot burst)
/// is shrunk back to [`RETAINED_BUF_BYTES`], so idle sessions do not pin burst memory.
const SHRINK_ABOVE_BYTES: usize = 1024 * 1024;
const RETAINED_BUF_BYTES: usize = 64 * 1024;
const RETAINED_LARGE_SLOTS: usize = 256;
const RETAINED_CLASS_SLOTS: usize = 4_096;

fn coalescing_buf_retain_capacity(wrote: usize, capacity: usize) -> usize {
    if capacity <= SHRINK_ABOVE_BYTES {
        return capacity;
    }
    wrote
        .max(RETAINED_BUF_BYTES)
        .next_power_of_two()
        .clamp(RETAINED_BUF_BYTES, SHRINK_ABOVE_BYTES)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameClass {
    Control,
    Application,
    Close,
}

enum Large {
    Shared(Arc<str>),
    Owned(String),
    #[cfg(feature = "native-codecs")]
    Binary(Vec<u8>),
}

impl Large {
    fn bytes(&self) -> &[u8] {
        match self {
            Large::Shared(s) => s.as_bytes(),
            Large::Owned(s) => s.as_bytes(),
            #[cfg(feature = "native-codecs")]
            Large::Binary(b) => b,
        }
    }
}

/// Outbound frames waiting for the next socket write, strictly in the order pushed.
pub struct WsOut {
    plan: EgressWritePlan,
    buf: Vec<u8>,
    /// Bodies written after `buf[..pos]`, in order.
    large: Vec<(usize, Large)>,
    large_bytes: usize,
    /// The frames waiting, in order.
    classes: Vec<FrameClass>,
    close_queued: bool,
    /// Frames refused because a close was already queued, until the session counts them.
    pub refused_after_close: u64,
    /// One frame's text while its length is not known.
    scratch: Vec<u8>,
    /// Since the last [`WsOut::take_stats`].
    stats: EgressStats,
}

impl Default for WsOut {
    fn default() -> Self {
        Self::with_plan(EgressWritePlan::for_session(false, true))
    }
}

impl WsOut {
    pub(crate) fn with_plan(plan: EgressWritePlan) -> Self {
        Self {
            plan,
            buf: Vec::new(),
            large: Vec::new(),
            large_bytes: 0,
            classes: Vec::new(),
            close_queued: false,
            refused_after_close: 0,
            scratch: Vec::new(),
            stats: EgressStats::default(),
        }
    }
}

/// How frames reached the socket.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct EgressStats {
    /// Socket writes issued.
    pub writes: u64,
    /// Writes the socket took only part of.
    pub short_writes: u64,
    /// Bytes encoded or copied into the session buffer first.
    pub copied_bytes: u64,
    /// Bytes written straight from a body shared with other sessions or owned by its frame.
    pub referenced_bytes: u64,
}

impl WsOut {
    /// Whether a frame may still be queued: nothing follows a close.
    fn admit(&mut self, class: FrameClass) -> bool {
        if self.close_queued {
            self.refused_after_close += u64::from(class != FrameClass::Close);
            return false;
        }
        self.close_queued = class == FrameClass::Close;
        self.classes.push(class);
        true
    }

    pub fn push(&mut self, frame: OutFrame) {
        self.push_referencing(frame, self.plan.body_reference_bytes);
    }

    /// Push a frame, referencing its body if it has at least `threshold` bytes.
    fn push_referencing(&mut self, frame: OutFrame, threshold: usize) {
        if !self.admit(FrameClass::Application) {
            return;
        }
        let body = match frame.write_ws(&mut self.buf, threshold) {
            WsChunk::Copied => None,
            WsChunk::Shared(b) => Some(Large::Shared(b)),
            WsChunk::Owned(t) => Some(Large::Owned(t)),
        };
        if let Some(body) = body {
            self.large_bytes += body.bytes().len();
            self.large.push((self.buf.len(), body));
        }
    }

    #[cfg(feature = "native-codecs")]
    pub(crate) fn push_binary(&mut self, bytes: Vec<u8>) {
        if !self.admit(FrameClass::Application) {
            return;
        }
        ws_header(&mut self.buf, 2, bytes.len());
        if bytes.len() >= self.plan.body_reference_bytes {
            self.large_bytes += bytes.len();
            self.large.push((self.buf.len(), Large::Binary(bytes)));
        } else {
            self.buf.extend_from_slice(&bytes);
        }
    }

    pub fn push_text(&mut self, text: String) {
        self.push(OutFrame::from_text(text));
    }

    /// The replay encoder decides once whether to copy or reference the UPSERT tail.
    pub(crate) fn push_direct_replay_upsert(
        &mut self,
        wire: &Arc<SubscriptionWireIdentity>,
        dseq: u64,
        offset: u64,
        key_json: &[u8],
        payload: &[u8],
    ) {
        let threshold = self.plan.body_reference_bytes;
        if !self.admit(FrameClass::Application) {
            return;
        }
        match write_upsert_change_ws(
            &mut self.buf,
            threshold,
            wire,
            dseq,
            offset,
            key_json,
            payload,
        ) {
            WsChunk::Copied => {}
            WsChunk::Shared(b) => {
                self.large_bytes += b.len();
                self.large.push((self.buf.len(), Large::Shared(b)));
            }
            WsChunk::Owned(t) => {
                self.large_bytes += t.len();
                self.large.push((self.buf.len(), Large::Owned(t)));
            }
        }
    }

    /// WebSocket PONG.
    pub fn push_pong(&mut self, payload: &[u8]) {
        if self.admit(FrameClass::Control) {
            ws_header(&mut self.buf, OPCODE_PONG, payload.len());
            self.buf.extend_from_slice(payload);
        }
    }

    pub fn push_ack(&mut self, rid: &str, ack: Ack) {
        if !self.admit(FrameClass::Application) {
            return;
        }
        let mut digits = itoa::Buffer::new();
        let prepared = ack.prepare_json(rid, &mut digits);
        if let Some(body_len) = prepared.plain_len() {
            let hdr_len = if body_len < 126 {
                2
            } else if body_len <= u16::MAX as usize {
                4
            } else {
                10
            };
            self.buf.reserve(hdr_len + body_len);
            ws_header(&mut self.buf, OPCODE_TEXT, body_len);
            let start = self.buf.len();
            prepared.write_json(&mut self.buf);
            debug_assert_eq!(self.buf.len() - start, body_len);
            return;
        }
        self.scratch.clear();
        prepared.write_json(&mut self.scratch);
        ws_header(&mut self.buf, OPCODE_TEXT, self.scratch.len());
        self.buf.extend_from_slice(&self.scratch);
    }

    /// Close frame with status 1000 (normal) or 1008 (policy violation).
    pub fn push_close(&mut self, code: u16) {
        if !self.admit(FrameClass::Close) {
            return;
        }
        ws_header(&mut self.buf, OPCODE_CLOSE, 2);
        self.buf.extend_from_slice(&code.to_be_bytes());
    }

    pub fn is_empty(&self) -> bool {
        self.classes.is_empty()
    }

    pub fn frame_count(&self) -> usize {
        self.classes.len()
    }

    /// Serialized WebSocket bytes queued in `out` (tests only).
    #[cfg(test)]
    pub(crate) fn test_wire_bytes(&self) -> Vec<u8> {
        let mut v = self.buf.clone();
        for (_, body) in &self.large {
            v.extend_from_slice(body.bytes());
        }
        v
    }

    /// Bytes waiting for the next write (copied and referenced bodies).
    pub fn buffered_bytes(&self) -> usize {
        self.buf.len() + self.large_bytes
    }

    /// Allocated buffer capacity, in bytes.
    #[cfg(test)]
    pub fn capacity_bytes(&self) -> usize {
        self.buf.capacity()
    }

    pub fn frame_classes(&self) -> Vec<FrameClass> {
        self.classes.clone()
    }

    /// Write the batch and clear it on both success and I/O error. The
    /// caller flushes `w`. An error can follow a partial write, so continuing
    /// the session or retrying the entire batch risks corrupting framing.
    pub async fn write_to<W: AsyncWrite + Unpin>(&mut self, w: &mut W) -> std::io::Result<()> {
        let wrote = self.buf.len();
        let result = self.write_all(w).await;
        self.stats.copied_bytes += self.buf.len() as u64;
        self.stats.referenced_bytes += self.large_bytes as u64;
        self.buf.clear();
        self.large.clear();
        self.large_bytes = 0;
        self.classes.clear();
        let retain = coalescing_buf_retain_capacity(wrote, self.buf.capacity());
        if self.buf.capacity() > retain {
            self.buf.shrink_to(retain);
        }
        if self.large.capacity() > RETAINED_LARGE_SLOTS {
            self.large.shrink_to(RETAINED_LARGE_SLOTS);
        }
        if self.classes.capacity() > RETAINED_CLASS_SLOTS {
            self.classes.shrink_to(RETAINED_CLASS_SLOTS);
        }
        result
    }

    pub(crate) fn take_stats(&mut self) -> EgressStats {
        std::mem::take(&mut self.stats)
    }

    /// Part `i` of the output: buffered bytes and referenced bodies alternate.
    fn part(&self, i: usize) -> Option<&[u8]> {
        let start = |n: usize| n.checked_sub(1).map_or(0, |prev| self.large[prev].0);
        match (self.large.get(i / 2), i % 2) {
            (Some((_, body)), 1) => Some(body.bytes()),
            (Some((end, _)), _) => Some(&self.buf[start(i / 2)..*end]),
            (None, 0) if i / 2 == self.large.len() => Some(&self.buf[start(i / 2)..]),
            _ => None,
        }
    }

    async fn write_all<W: AsyncWrite + Unpin>(&mut self, w: &mut W) -> std::io::Result<()> {
        if self.large.is_empty() {
            let mut off = 0usize;
            while off < self.buf.len() {
                let n = w.write(&self.buf[off..]).await?;
                self.stats.writes += 1;
                if n == 0 {
                    return Err(std::io::ErrorKind::WriteZero.into());
                }
                self.stats.short_writes += u64::from(n < self.buf.len() - off);
                off += n;
            }
            return Ok(());
        }
        if self.plan.socket_vectored && w.is_write_vectored() {
            self.write_interleaved(w, true).await
        } else {
            self.write_interleaved(w, false).await
        }
    }

    /// Write buffered and referenced parts in order. With `vectored`, batch slices into one
    /// syscall when possible; otherwise each part uses contiguous `write` calls only.
    async fn write_interleaved<W: AsyncWrite + Unpin>(
        &mut self,
        w: &mut W,
        vectored: bool,
    ) -> std::io::Result<()> {
        let (mut at, mut off) = (0usize, 0usize);
        loop {
            if vectored {
                let mut slices = [IoSlice::new(&[]); MAX_IOVECS];
                let mut used = 0;
                let mut offered = 0;
                let mut i = at;
                while let Some(part) = self.part(i).filter(|_| used < MAX_IOVECS) {
                    let part = if i == at { &part[off..] } else { part };
                    if !part.is_empty() {
                        slices[used] = IoSlice::new(part);
                        used += 1;
                        offered += part.len();
                    }
                    i += 1;
                }
                if offered == 0 {
                    return Ok(());
                }
                let n = match &slices[..used] {
                    [one] => w.write(one).await?,
                    many => w.write_vectored(many).await?,
                };
                self.stats.writes += 1;
                self.stats.short_writes += u64::from(n < offered);
                if n == 0 {
                    return Err(std::io::ErrorKind::WriteZero.into());
                }
                self.advance_parts(n, &mut at, &mut off);
            } else {
                let (slice_len, n) = match self.part(at) {
                    None => return Ok(()),
                    Some(part) if off >= part.len() => {
                        at += 1;
                        off = 0;
                        continue;
                    }
                    Some(part) => {
                        let slice_len = part.len() - off;
                        let n = w.write(&part[off..]).await?;
                        (slice_len, n)
                    }
                };
                self.stats.writes += 1;
                if n == 0 {
                    return Err(std::io::ErrorKind::WriteZero.into());
                }
                self.stats.short_writes += u64::from(n < slice_len);
                self.advance_parts(n, &mut at, &mut off);
            }
        }
    }

    fn advance_parts(&self, mut n: usize, at: &mut usize, off: &mut usize) {
        while let Some(part) = self.part(*at) {
            let rest = part.len() - *off;
            if n < rest {
                *off += n;
                break;
            }
            n -= rest;
            *at += 1;
            *off = 0;
        }
    }
}

fn header_has_token(headers: &HeaderMap, name: header::HeaderName, token: &str) -> bool {
    headers.get_all(name).iter().any(|v| {
        v.to_str().is_ok_and(|s| {
            s.split(',')
                .any(|part| part.trim().eq_ignore_ascii_case(token))
        })
    })
}

/// RFC 6455 server handshake; the upgraded connection runs [`crate::server::handle_socket`].
pub(crate) async fn ws_upgrade(State(state): State<AppState>, mut req: Request) -> Response {
    let headers = req.headers();
    let key = headers.get(header::SEC_WEBSOCKET_KEY).cloned();
    let valid = req.method() == axum::http::Method::GET
        && header_has_token(headers, header::CONNECTION, "upgrade")
        && header_has_token(headers, header::UPGRADE, "websocket")
        && headers
            .get(header::SEC_WEBSOCKET_VERSION)
            .is_some_and(|v| v.as_bytes() == b"13");
    let (Some(key), true) = (key, valid) else {
        return (StatusCode::BAD_REQUEST, "websocket upgrade required").into_response();
    };
    let protocol = headers
        .get_all(header::SEC_WEBSOCKET_PROTOCOL)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|s| s.split(','))
        .map(str::trim)
        .find_map(|p| {
            if p.eq_ignore_ascii_case(volts_protocol::SUBPROTOCOL) {
                Some(volts_protocol::SUBPROTOCOL)
            } else {
                #[cfg(feature = "native-codecs")]
                {
                    state.topics.native.protocol(p)
                }
                #[cfg(not(feature = "native-codecs"))]
                {
                    None
                }
            }
        });
    let Some(on_upgrade) = req.extensions_mut().remove::<hyper::upgrade::OnUpgrade>() else {
        return (StatusCode::UPGRADE_REQUIRED, "connection is not upgradable").into_response();
    };
    tokio::spawn(async move {
        let Ok(upgraded) = on_upgrade.await else {
            return;
        };
        let io = hyper_util::rt::TokioIo::new(upgraded);
        let limit = state.limits.limits.max_frame_bytes;
        let config = protocol
            .filter(|p| *p != volts_protocol::SUBPROTOCOL)
            .map(
                |_| tokio_tungstenite::tungstenite::protocol::WebSocketConfig {
                    max_message_size: Some(limit),
                    max_frame_size: Some(limit),
                    ..Default::default()
                },
            );
        let ws = WebSocketStream::from_raw_socket(io, Role::Server, config).await;
        crate::server::handle_socket(ws, state, protocol).await;
    });
    let mut res = Response::new(Body::empty());
    *res.status_mut() = StatusCode::SWITCHING_PROTOCOLS;
    let h = res.headers_mut();
    h.insert(header::CONNECTION, HeaderValue::from_static("upgrade"));
    h.insert(header::UPGRADE, HeaderValue::from_static("websocket"));
    if let Ok(accept) = HeaderValue::from_str(&derive_accept_key(key.as_bytes())) {
        h.insert(header::SEC_WEBSOCKET_ACCEPT, accept);
    }
    if let Some(protocol) = protocol {
        h.insert(
            header::SEC_WEBSOCKET_PROTOCOL,
            HeaderValue::from_static(protocol),
        );
    }
    res
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A writer that accepts at most `max` bytes per call, to exercise partial writes.
    struct Trickle {
        out: Vec<u8>,
        max: usize,
    }

    impl AsyncWrite for Trickle {
        fn poll_write(
            mut self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
            buf: &[u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            let n = buf.len().min(self.max);
            self.out.extend_from_slice(&buf[..n]);
            std::task::Poll::Ready(Ok(n))
        }

        fn poll_write_vectored(
            mut self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
            bufs: &[IoSlice<'_>],
        ) -> std::task::Poll<std::io::Result<usize>> {
            let mut left = self.max;
            let mut n = 0;
            for b in bufs {
                let take = b.len().min(left);
                self.out.extend_from_slice(&b[..take]);
                n += take;
                left -= take;
                if left == 0 {
                    break;
                }
            }
            std::task::Poll::Ready(Ok(n))
        }

        fn is_write_vectored(&self) -> bool {
            true
        }

        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
    }

    /// Like [`Trickle`] but advertises no `write_vectored` support (plain contiguous sockets).
    struct TrickleContiguous {
        inner: Trickle,
    }

    impl AsyncWrite for TrickleContiguous {
        fn poll_write(
            self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &[u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            std::pin::Pin::new(&mut self.get_mut().inner).poll_write(cx, buf)
        }

        fn poll_write_vectored(
            self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            bufs: &[IoSlice<'_>],
        ) -> std::task::Poll<std::io::Result<usize>> {
            std::pin::Pin::new(&mut self.get_mut().inner).poll_write_vectored(cx, bufs)
        }

        fn is_write_vectored(&self) -> bool {
            false
        }

        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::pin::Pin::new(&mut self.get_mut().inner).poll_flush(cx)
        }

        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::pin::Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
        }
    }

    fn sized_text_frame(payload_kib: usize) -> OutFrame {
        let pad = "p".repeat(payload_kib * 1024);
        OutFrame::from_text(format!("{{\"pad\":\"{pad}\"}}"))
    }

    fn decode_ws_frames(data: &[u8]) -> Vec<Vec<u8>> {
        let mut frames = Vec::new();
        let mut off = 0;
        while off < data.len() {
            let opcode = data[off] & 0x0f;
            assert_eq!(opcode, OPCODE_TEXT, "expected text at {off}");
            let (len, at) = match data[off + 1] & 0x7f {
                126 => (
                    u16::from_be_bytes([data[off + 2], data[off + 3]]) as usize,
                    off + 4,
                ),
                127 => (
                    u64::from_be_bytes(data[off + 2..off + 10].try_into().unwrap()) as usize,
                    off + 10,
                ),
                n => (n as usize, off + 2),
            };
            let end = at + len;
            assert!(end <= data.len());
            frames.push(data[at..end].to_vec());
            off = end;
        }
        frames
    }

    #[test]
    fn no_topic_lookup_for_untraced_push() {
        let mut calls = 0u32;
        let mut topic_for = |_frame: &OutFrame| -> Option<String> {
            calls += 1;
            Some("should-not-run".into())
        };
        let mut out = WsOut::default();
        let frame = OutFrame::from_text(r#"{"x":1}"#.into()).at_offset(5, false);
        let mut keys = Vec::new();
        push_with_trace(&mut out, frame, &mut keys, false, &mut topic_for);
        assert_eq!(calls, 0);
        assert!(keys.is_empty());
        assert_eq!(out.frame_count(), 1);
    }

    #[test]
    fn trace_gate_changes_only_offset_collection() {
        let budget = ReadyPrefixBudget {
            max_frames: 8,
            max_bytes: 256 * 1024,
        };
        let frames: Vec<_> = (1..=4)
            .map(|i| OutFrame::from_text(format!(r#"{{"burst":{i}}}"#)).at_offset(i as u64, false))
            .collect();
        let encode_wire = |frames: &[OutFrame]| -> Vec<u8> {
            let mut buf = Vec::new();
            let reference = EgressWritePlan::for_session(false, true).body_reference_bytes;
            for f in frames {
                match f.clone().write_ws(&mut buf, reference) {
                    WsChunk::Copied => {}
                    WsChunk::Shared(b) => buf.extend_from_slice(b.as_bytes()),
                    WsChunk::Owned(t) => buf.extend_from_slice(t.as_bytes()),
                }
            }
            buf
        };
        let wire = encode_wire(&frames);

        let mut iter = frames.clone().into_iter();
        let mut out = WsOut::default();
        let coalesced = coalesce_ready_prefix(
            &mut out,
            iter.next().unwrap(),
            budget,
            true,
            |_| None,
            || iter.next(),
        );
        assert_eq!(coalesced.trace_flush_keys.capacity(), 0);
        assert!(coalesced.trace_flush_keys.is_empty());
        assert_eq!(wire, encode_wire(&frames));
    }

    #[test]
    fn ready_prefix_isolated_frame_does_not_drain_followers_when_disabled() {
        let budget = ReadyPrefixBudget {
            max_frames: 64,
            max_bytes: 64 * 1024,
        };
        let mut out = WsOut::default();
        let mut pending = (1..4).map(|i| OutFrame::from_text(format!("{{\"n\":{i}}}")));
        let coalesced = coalesce_ready_prefix(
            &mut out,
            pending.next().unwrap(),
            budget,
            false,
            |_| None,
            || pending.next(),
        );
        assert_eq!(coalesced.frames, 1);
        assert_eq!(out.frame_count(), 1);
        assert_eq!(pending.count(), 2);
    }

    #[test]
    fn ready_prefix_burst_coalesces_contiguous_ready_frames() {
        let budget = ReadyPrefixBudget {
            max_frames: 8,
            max_bytes: 256 * 1024,
        };
        let mut out = WsOut::default();
        let frames: Vec<_> = (0..6)
            .map(|i| OutFrame::from_text(format!("{{\"burst\":{i}}}")))
            .collect();
        let mut iter = frames.into_iter();
        let coalesced = coalesce_ready_prefix(
            &mut out,
            iter.next().unwrap(),
            budget,
            true,
            |_| None,
            || iter.next(),
        );
        assert_eq!(coalesced.frames, 6);
        assert_eq!(out.frame_count(), 6);
    }

    #[test]
    fn ready_prefix_stops_at_byte_budget() {
        let budget = ReadyPrefixBudget {
            max_frames: 1024,
            max_bytes: 2_004,
        };
        let mut out = WsOut::default();
        let body = "z".repeat(1_000);
        let frames: Vec<_> = (0..3).map(|_| OutFrame::from_text(body.clone())).collect();
        let mut iter = frames.into_iter();
        let coalesced = coalesce_ready_prefix(
            &mut out,
            iter.next().unwrap(),
            budget,
            true,
            |_| None,
            || iter.next(),
        );
        assert_eq!(coalesced.frames, 2);
        assert!(
            out.buffered_bytes() >= budget.max_bytes,
            "filled at least one full frame under the cap"
        );
        assert!(iter.next().is_some(), "remaining frame stays ready");
    }

    #[test]
    fn ready_prefix_control_barrier_after_application_batch() {
        let budget = ReadyPrefixBudget {
            max_frames: 4,
            max_bytes: 32 * 1024,
        };
        let mut out = WsOut::default();
        let mut iter = (0..3)
            .map(|i| OutFrame::from_text(format!("{{\"i\":{i}}}")))
            .collect::<Vec<_>>()
            .into_iter();
        coalesce_ready_prefix(
            &mut out,
            iter.next().unwrap(),
            budget,
            true,
            |_| None,
            || iter.next(),
        );
        out.push_pong(b"ping");
        assert_eq!(
            out.frame_classes(),
            vec![
                FrameClass::Application,
                FrameClass::Application,
                FrameClass::Application,
                FrameClass::Control,
            ]
        );
    }

    #[tokio::test]
    async fn ready_prefix_coalesced_burst_survives_partial_writes() {
        let budget = ReadyPrefixBudget {
            max_frames: 16,
            max_bytes: 256 * 1024,
        };
        let frames: Vec<_> = (0..8)
            .map(|i| OutFrame::from_text(format!("{{\"p\":{i}}}")))
            .collect();
        let mut expected = Vec::new();
        let reference = EgressWritePlan::for_session(false, true).body_reference_bytes;
        for f in &frames {
            match f.clone().write_ws(&mut expected, reference) {
                WsChunk::Copied => {}
                WsChunk::Shared(b) => expected.extend_from_slice(b.as_bytes()),
                WsChunk::Owned(t) => expected.extend_from_slice(t.as_bytes()),
            }
        }
        let mut out = WsOut::default();
        let mut iter = frames.into_iter();
        coalesce_ready_prefix(
            &mut out,
            iter.next().unwrap(),
            budget,
            true,
            |_| None,
            || iter.next(),
        );
        for max in [1usize, 3, 64] {
            let mut w = Trickle {
                out: Vec::new(),
                max,
            };
            out.write_to(&mut w).await.unwrap();
            assert_eq!(w.out, expected, "max {max}");
            // Rebuild `out` for next partial-write size.
            let mut iter2 = (0..8)
                .map(|i| OutFrame::from_text(format!("{{\"p\":{i}}}")))
                .collect::<Vec<_>>()
                .into_iter();
            out = WsOut::default();
            coalesce_ready_prefix(
                &mut out,
                iter2.next().unwrap(),
                budget,
                true,
                |_| None,
                || iter2.next(),
            );
        }
    }

    #[test]
    fn drain_ready_prefix_respects_slow_close_style_single_step_when_disabled() {
        let budget = ReadyPrefixBudget {
            max_frames: 256,
            max_bytes: 256 * 1024,
        };
        let mut out = WsOut::default();
        let mut pending = (0..4)
            .map(|i| OutFrame::from_text(format!("{{\"d\":{i}}}")))
            .collect::<Vec<_>>()
            .into_iter();
        let slice = drain_ready_prefix(&mut out, budget, false, |_| None, || pending.next());
        assert_eq!(slice.frames, 1);
        let slice2 = drain_ready_prefix(&mut out, budget, false, |_| None, || pending.next());
        assert_eq!(slice2.frames, 1);
        assert_eq!(out.frame_count(), 2);
    }

    #[test]
    fn egress_write_plan_matches_transport_and_capability() {
        assert_eq!(
            EgressWritePlan::for_session(false, true),
            EgressWritePlan {
                body_reference_bytes: BODY_REF_4K,
                socket_vectored: true,
            }
        );
        assert_eq!(
            EgressWritePlan::for_session(false, false),
            EgressWritePlan {
                body_reference_bytes: usize::MAX,
                socket_vectored: false,
            }
        );
        assert_eq!(
            EgressWritePlan::for_session(true, true),
            EgressWritePlan {
                body_reference_bytes: BODY_REF_16K,
                socket_vectored: false,
            }
        );
        assert_eq!(
            EgressWritePlan::for_session(true, false),
            EgressWritePlan {
                body_reference_bytes: BODY_REF_64K,
                socket_vectored: false,
            }
        );
    }

    #[cfg(feature = "native-codecs")]
    #[tokio::test]
    async fn native_short_writes_preserve_all_length_boundaries() {
        use volts_protocol::native::{decode_delivery, Change, Delivery};
        for vectored in [true, false] {
            for max in [1, 3, 127, 4096] {
                let mut out = WsOut::with_plan(EgressWritePlan::for_session(false, vectored));
                let mut expected = Vec::new();
                let mut ranges = Vec::new();
                for len in [0usize, 1, 125, 126, 127, 65535, 65536, 65537] {
                    expected.push(0x82);
                    match len {
                        0..=125 => expected.push(len as u8),
                        126..=65535 => {
                            expected.push(126);
                            expected.extend_from_slice(&(len as u16).to_be_bytes());
                        }
                        _ => {
                            expected.push(127);
                            expected.extend_from_slice(&(len as u64).to_be_bytes());
                        }
                    }
                    let body = if len < 72 {
                        vec![0; len]
                    } else {
                        let start = expected.len();
                        ranges.push(start..start + len);
                        let dseq = ranges.len() as u64;
                        let bytes: Vec<_> = (0..len - 72).map(|i| (i % 251) as u8).collect();
                        Delivery {
                            topic_handle: 11,
                            sub_handle: 12,
                            epoch: 12,
                            dseq,
                            offset: dseq,
                            version: dseq,
                            change: Change::Upsert,
                            key: "ACME",
                            payload: &bytes,
                        }
                        .encode(1 << 20)
                        .unwrap()
                    };
                    assert_eq!(body.len(), len);
                    expected.extend_from_slice(&body);
                    out.push_binary(body);
                }
                let mut w = Trickle {
                    out: Vec::new(),
                    max,
                };
                assert_eq!(out.buffered_bytes(), expected.len());
                // The caller has dropped every body. Only the socket queue
                // owns the buffers across partial writes and header splits.
                out.write_to(&mut w).await.unwrap();
                assert_eq!(out.buffered_bytes(), 0);
                assert!(out.large.is_empty());
                for (index, range) in ranges.into_iter().enumerate() {
                    let delivery = decode_delivery(&w.out[range], 1 << 20).unwrap();
                    assert_eq!(delivery.dseq, index as u64 + 1);
                }
                assert_eq!(w.out.len(), expected.len());
                assert!(w.out == expected, "vectored={vectored}, max={max}");
            }
        }
    }

    #[tokio::test]
    async fn non_vectored_socket_uses_contiguous_parts_without_corruption() {
        let big = sized_text_frame(20);
        let mut expected = Vec::new();
        let reference = EgressWritePlan::for_session(false, false).body_reference_bytes;
        match big.clone().write_ws(&mut expected, reference) {
            WsChunk::Copied => {}
            WsChunk::Shared(b) => expected.extend_from_slice(b.as_bytes()),
            WsChunk::Owned(t) => expected.extend_from_slice(t.as_bytes()),
        }
        for max in [1usize, 17, 4096] {
            let mut out = WsOut::with_plan(EgressWritePlan::for_session(false, false));
            out.push(big.clone());
            let mut w = TrickleContiguous {
                inner: Trickle {
                    out: Vec::new(),
                    max,
                },
            };
            out.write_to(&mut w).await.unwrap();
            assert_eq!(w.inner.out, expected, "max {max}");
            assert_eq!(out.take_stats().referenced_bytes, 0);
        }
    }

    #[derive(Clone)]
    struct LoopbackTls {
        acceptor: tokio_rustls::TlsAcceptor,
        connector: tokio_rustls::TlsConnector,
    }

    async fn loopback_write_all(
        tls: Option<LoopbackTls>,
        plan: EgressWritePlan,
        sizes_kib: &[usize],
    ) -> (Vec<u8>, EgressStats) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let sizes: Vec<usize> = sizes_kib.to_vec();
        let tls_server = tls.clone();

        let server = tokio::spawn(async move {
            let (mut tcp, _) = listener.accept().await.unwrap();
            let mut out = WsOut::with_plan(plan);
            for kib in sizes {
                out.push(sized_text_frame(kib));
            }
            if let Some(tls) = tls_server {
                let mut tls_stream = tls.acceptor.accept(tcp).await.unwrap();
                out.write_to(&mut tls_stream).await.unwrap();
                let _ = tls_stream.shutdown().await;
            } else {
                out.write_to(&mut tcp).await.unwrap();
                let _ = tcp.shutdown().await;
            }
            out.take_stats()
        });

        let mut buf = Vec::new();
        if let Some(tls) = tls {
            let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
            let name = tokio_rustls::rustls::pki_types::ServerName::try_from("localhost").unwrap();
            let mut tls_stream = tls.connector.connect(name, tcp).await.unwrap();
            let _ = tls_stream.read_to_end(&mut buf).await;
        } else {
            let mut tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
            tcp.read_to_end(&mut buf).await.unwrap();
        }
        let stats = server.await.unwrap();
        (buf, stats)
    }

    fn loopback_tls() -> LoopbackTls {
        use std::sync::Arc;

        use rustls_pki_types::pem::PemObject;
        use rustls_pki_types::{CertificateDer, PrivateKeyDer};
        use tokio_rustls::rustls::{ClientConfig, RootCertStore, ServerConfig};
        use tokio_rustls::{TlsAcceptor, TlsConnector};

        let ca_key = rcgen::KeyPair::generate().unwrap();
        let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let ca = ca_params.self_signed(&ca_key).unwrap();
        let leaf_key = rcgen::KeyPair::generate().unwrap();
        let leaf = rcgen::CertificateParams::new(vec!["localhost".to_string()])
            .unwrap()
            .signed_by(&leaf_key, &ca, &ca_key)
            .unwrap();
        let pem = leaf.pem();
        let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(pem.as_bytes())
            .collect::<Result<_, _>>()
            .unwrap();
        let key = PrivateKeyDer::from_pem_slice(leaf_key.serialize_pem().as_bytes()).unwrap();
        #[allow(deprecated)]
        let provider = Arc::new(tokio_rustls::rustls::crypto::ring::default_provider());
        let server = ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .unwrap();
        let mut roots = RootCertStore::empty();
        roots.add(ca.der().clone()).unwrap();
        let client = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        LoopbackTls {
            acceptor: TlsAcceptor::from(Arc::new(server)),
            connector: TlsConnector::from(Arc::new(client)),
        }
    }

    #[tokio::test]
    async fn plain_loopback_egress_frames_1k_4k_16k_64k() {
        let sizes = [1usize, 4, 16, 64];
        let plan = EgressWritePlan::for_session(false, true);
        let (wire, stats) = loopback_write_all(None, plan, &sizes).await;
        let payloads = decode_ws_frames(&wire);
        assert_eq!(payloads.len(), sizes.len());
        for (kib, body) in sizes.into_iter().zip(payloads) {
            assert_eq!(body.len(), sized_text_frame(kib).len());
        }
        assert!(stats.referenced_bytes >= (16 + 64) * 1024);
        assert!(stats.copied_bytes > 0);
    }

    #[tokio::test]
    async fn tls_loopback_egress_frames_1k_4k_16k_64k() {
        let sizes = [1usize, 4, 16, 64];
        let plan = EgressWritePlan::for_session(true, true);
        let (wire, stats) = loopback_write_all(Some(loopback_tls()), plan, &sizes).await;
        let payloads = decode_ws_frames(&wire);
        assert_eq!(payloads.len(), sizes.len());
        for (kib, body) in sizes.into_iter().zip(payloads) {
            assert_eq!(body.len(), sized_text_frame(kib).len());
        }
        assert!(stats.referenced_bytes >= 64 * 1024);
        assert!(stats.copied_bytes > 0);
        assert!(!plan.socket_vectored);
    }

    #[tokio::test]
    async fn coalesced_and_vectored_writes_preserve_frame_bytes() {
        let small = OutFrame::from_text("{\"op\":\"A\"}".into());
        let big = OutFrame::from_text(format!(
            "{{\"op\":\"ROWS\",\"pad\":\"{}\"}}",
            "z".repeat(40_000)
        ));
        let mut expected = Vec::new();
        let reference = EgressWritePlan::for_session(false, true).body_reference_bytes;
        for f in [&small, &big, &small, &big, &small] {
            match f.clone().write_ws(&mut expected, reference) {
                WsChunk::Copied => {}
                WsChunk::Shared(b) => expected.extend_from_slice(b.as_bytes()),
                WsChunk::Owned(t) => expected.extend_from_slice(t.as_bytes()),
            }
        }
        expected.extend_from_slice(&[0x88, 0x02, 0x03, 0xe8]);
        for max in [1usize, 7, 4096, usize::MAX] {
            let mut out = WsOut::default();
            for f in [&small, &big, &small, &big, &small] {
                out.push(f.clone());
            }
            out.push_close(1000);
            assert!(!out.is_empty());
            let mut w = Trickle {
                out: Vec::new(),
                max,
            };
            out.write_to(&mut w).await.unwrap();
            assert!(out.is_empty());
            assert_eq!(w.out, expected, "max {max}");
            let stats = out.take_stats();
            assert_eq!(
                stats.copied_bytes + stats.referenced_bytes,
                expected.len() as u64
            );
            assert_eq!(stats.referenced_bytes, 2 * big.len() as u64);
            assert_eq!(stats.writes, expected.len().div_ceil(max) as u64);
            assert_eq!(stats.short_writes, stats.writes - 1);
        }
    }

    #[tokio::test]
    async fn a_burst_does_not_pin_its_buffer_after_the_write() {
        let mut out = WsOut::default();
        let row = OutFrame::from_text(format!("{{\"pad\":\"{}\"}}", "r".repeat(1_000)));
        for _ in 0..4_000 {
            out.push(row.clone());
        }
        assert!(out.buffered_bytes() > 4_000_000);
        assert!(out.capacity_bytes() > SHRINK_ABOVE_BYTES);
        let mut w = Trickle {
            out: Vec::new(),
            max: usize::MAX,
        };
        out.write_to(&mut w).await.unwrap();
        assert_eq!(out.buffered_bytes(), 0);
        assert!(
            out.capacity_bytes() <= SHRINK_ABOVE_BYTES,
            "{}",
            out.capacity_bytes()
        );
        out.push(row.clone());
        out.write_to(&mut w).await.unwrap();
        assert!(out.capacity_bytes() <= SHRINK_ABOVE_BYTES);
    }

    #[tokio::test]
    async fn more_bodies_than_one_write_takes_are_all_written_in_order() {
        let body = |i: usize| OutFrame::from_text(format!("{i:05}{}", "b".repeat(20)));
        let (mut out, mut copied) = (WsOut::default(), WsOut::default());
        for i in 0..(3 * MAX_IOVECS + 1) {
            out.push_referencing(body(i), 1);
            copied.push(body(i));
        }
        for max in [13, usize::MAX] {
            let mut results = Vec::new();
            for from in [&mut out, &mut copied] {
                let mut w = Trickle {
                    out: Vec::new(),
                    max,
                };
                from.write_to(&mut w).await.unwrap();
                results.push((w.out, from.take_stats()));
                for i in 0..(3 * MAX_IOVECS + 1) {
                    from.push_referencing(body(i), if results.len() == 1 { 1 } else { 1_000 });
                }
            }
            assert_eq!(results[0].0, results[1].0);
            assert_eq!(results[1].1.referenced_bytes, 0);
            if max == usize::MAX {
                // Header and body are separate slices.
                assert_eq!(results[0].1.writes, 7);
                assert_eq!(results[1].1.writes, 1);
            }
        }
    }

    /// `cargo test --release -p volts-broker --lib copy_threshold -- --ignored --nocapture`
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore]
    async fn copy_threshold() {
        use tokio::io::AsyncReadExt;
        const TOTAL: usize = 256 * 1024 * 1024;
        for kib in [2, 4, 8, 16, 32, 64] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            tokio::spawn(async move {
                loop {
                    let (mut s, _) = listener.accept().await.unwrap();
                    tokio::spawn(async move {
                        let mut buf = vec![0u8; 1 << 20];
                        while s.read(&mut buf).await.is_ok_and(|n| n > 0) {}
                    });
                }
            });
            let body: Arc<str> = "d".repeat(kib * 1024).into();
            let sid: Arc<str> = Arc::from("\"s\"");
            let delivery_sid: Arc<str> = Arc::from("s");
            let mut row = format!("{kib:>3} KiB bodies:");
            for per_write in [1usize, 8] {
                for (name, threshold) in [("copied", usize::MAX), ("referenced", 1)] {
                    let mut tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
                    tcp.set_nodelay(true).unwrap();
                    let mut out = WsOut::default();
                    let frames = TOTAL / body.len();
                    let started = std::time::Instant::now();
                    for n in 0..frames {
                        let f = OutFrame::spliced(
                            "UPSERT",
                            &sid,
                            &delivery_sid,
                            1,
                            n as u64,
                            body.clone(),
                        );
                        out.push_referencing(f, threshold);
                        if (n + 1) % per_write == 0 {
                            out.write_to(&mut tcp).await.unwrap();
                        }
                    }
                    let us = started.elapsed().as_micros() as f64 / frames as f64;
                    row += &format!("  {per_write}/write {name} {us:.2} us");
                }
            }
            println!("{row}");
        }
    }

    #[tokio::test]
    async fn unescaped_ack_rid_encodes_without_scratch() {
        use crate::ack::{Ack, AckLevel};
        use volts_storage::ReceiptLevel;

        let mut out = WsOut::default();
        out.push_ack(
            "req-42",
            Ack::new(AckLevel::Applied, 99, ReceiptLevel::Written),
        );
        assert_eq!(out.scratch.len(), 0);
        let mut w = Trickle {
            out: Vec::new(),
            max: usize::MAX,
        };
        out.write_to(&mut w).await.unwrap();
        assert!(w.out.windows(6).any(|s| s == b"req-42"));
    }

    #[test]
    fn prepared_acks_match_serde_across_mixed_ids_and_offsets() {
        use crate::ack::AckLevel;
        use volts_storage::ReceiptLevel;

        let mut out = WsOut::default();
        let mut expected = Vec::new();
        for (rid, ack) in [
            (
                "a_B-42.9",
                Ack::duplicate_of(u64::MAX, ReceiptLevel::Durable),
            ),
            (
                "\"\\\n注",
                Ack::new(AckLevel::Rejected, 0, ReceiptLevel::Received),
            ),
            (
                "x",
                Ack::new(AckLevel::Unchanged, 10, ReceiptLevel::Applied),
            ),
            ("", Ack::new(AckLevel::Applied, 9, ReceiptLevel::Written)),
        ] {
            let body = serde_json::to_vec(&ack.to_value(rid)).unwrap();
            ws_header(&mut expected, OPCODE_TEXT, body.len());
            expected.extend_from_slice(&body);
            out.push_ack(rid, ack);
        }
        assert_eq!(out.buf, expected);
        assert_eq!(out.frame_count(), 4);
    }

    #[tokio::test]
    async fn direct_replay_matches_spliced_across_reference_cutoff_and_short_writes() {
        use crate::frame::{json_string, upsert_body_raw};

        let wire = SubscriptionWireIdentity::new(json_string("s").into(), "s".into(), 3);
        let key = json_string("x\"\\\n注");
        let offset = u64::MAX;
        let threshold = upsert_body_raw(offset, &key, r#"{"v":"xx"}"#, false).len();
        for socket_vectored in [false, true] {
            let plan = EgressWritePlan {
                body_reference_bytes: threshold,
                socket_vectored,
            };
            let mut out = WsOut::with_plan(plan);
            let mut expected = WsOut::with_plan(plan);
            for (dseq, payload) in [
                (9, r#"{"v":"x"}"#),
                (10, r#"{"v":"xx"}"#),
                (u64::MAX, r#"{"v":"xxx"}"#),
            ] {
                out.push_direct_replay_upsert(
                    &wire,
                    dseq,
                    offset,
                    key.as_bytes(),
                    payload.as_bytes(),
                );
                let body = upsert_body_raw(offset, &key, payload, false);
                expected.push(OutFrame::spliced_wire("UPSERT", wire.clone(), dseq, body));
            }
            assert_eq!(out.large.len(), 2);
            assert_eq!(out.large_bytes, threshold * 2 + 1);
            out.push_close(1000);
            expected.push_close(1000);
            out.push_direct_replay_upsert(&wire, 1, 1, key.as_bytes(), b"{}");
            assert_eq!(out.refused_after_close, 1);
            assert_eq!(out.frame_classes(), expected.frame_classes());
            let mut actual = Trickle {
                out: Vec::new(),
                max: 7,
            };
            let mut reference = Trickle {
                out: Vec::new(),
                max: 7,
            };
            out.write_to(&mut actual).await.unwrap();
            expected.write_to(&mut reference).await.unwrap();
            assert_eq!(actual.out, reference.out);
            assert_eq!(out.take_stats(), expected.take_stats());
        }
    }

    #[test]
    fn application_after_close_is_refused() {
        let mut out = WsOut::default();
        out.push_close(1000);
        out.push_text("{\"op\":\"LATE\"}".into());
        assert_eq!(out.refused_after_close, 1);
        assert_eq!(out.frame_count(), 1);
    }

    #[test]
    fn ack_frames_match_serde_at_ws_length_boundaries() {
        use crate::ack::{Ack, AckLevel};
        use volts_storage::ReceiptLevel;

        fn rid_sized_for_payload(ack: Ack, target_body: usize) -> String {
            let unit = serde_json::to_vec(&ack.to_value("a")).unwrap().len();
            let rid_len = target_body + 1 - unit;
            assert!(
                rid_len >= 1,
                "target {target_body} too small for ack {ack:?}"
            );
            let rid: String = "a".repeat(rid_len);
            assert!(Ack::rid_fits_unescaped(&rid));
            assert_eq!(
                ack.prepare_json(&rid, &mut itoa::Buffer::new()).plain_len(),
                Some(target_body),
                "rid_len {rid_len}"
            );
            rid
        }

        fn ws_header_len(payload: usize) -> usize {
            let mut h = Vec::new();
            ws_header(&mut h, OPCODE_TEXT, payload);
            h.len()
        }

        fn payload_from_frame(frame: &[u8]) -> &[u8] {
            let hlen = ws_header_len(if frame[1] < 126 {
                usize::from(frame[1])
            } else if frame[1] == 126 {
                u16::from_be_bytes([frame[2], frame[3]]) as usize
            } else {
                u64::from_be_bytes([
                    frame[2], frame[3], frame[4], frame[5], frame[6], frame[7], frame[8], frame[9],
                ]) as usize
            });
            assert_eq!(
                frame.len(),
                hlen + if frame[1] < 126 {
                    usize::from(frame[1])
                } else if frame[1] == 126 {
                    u16::from_be_bytes([frame[2], frame[3]]) as usize
                } else {
                    u64::from_be_bytes([
                        frame[2], frame[3], frame[4], frame[5], frame[6], frame[7], frame[8],
                        frame[9],
                    ]) as usize
                }
            );
            &frame[hlen..]
        }

        const BOUNDARIES: [usize; 4] = [125, 126, 65535, 65536];
        let levels = [AckLevel::Applied, AckLevel::Rejected, AckLevel::Unchanged];
        let achieved = [
            ReceiptLevel::Received,
            ReceiptLevel::Applied,
            ReceiptLevel::Written,
            ReceiptLevel::Durable,
        ];

        for &target in &BOUNDARIES {
            for &level in &levels {
                for &ach in &achieved {
                    for duplicate in [false, true] {
                        let ack = if duplicate {
                            Ack::duplicate_of(42, ach)
                        } else {
                            Ack::new(level, 42, ach)
                        };
                        let rid = rid_sized_for_payload(ack, target);
                        let mut out = WsOut::default();
                        out.push_ack(&rid, ack);
                        assert_eq!(out.scratch.len(), 0);
                        let mut frame = Vec::new();
                        ws_header(&mut frame, OPCODE_TEXT, target);
                        let expect = serde_json::to_vec(&ack.to_value(&rid)).unwrap();
                        frame.extend_from_slice(&expect);
                        assert_eq!(out.buf, frame, "target {target} ack {ack:?}");
                        let body = payload_from_frame(&out.buf);
                        assert_eq!(body, expect.as_slice(), "target {target} ack {ack:?}");
                        assert_eq!(ws_header_len(target) + target, out.buf.len());
                    }
                }
            }
        }
    }

    #[test]
    fn escaped_ack_rid_uses_scratch_not_splice() {
        use crate::ack::{Ack, AckLevel};
        use volts_storage::ReceiptLevel;

        let rid = "needs\"quote";
        assert!(!Ack::rid_fits_unescaped(rid));
        let ack = Ack::new(AckLevel::Applied, 7, ReceiptLevel::Written);
        let mut out = WsOut::default();
        out.push_ack(rid, ack);
        let mut expect = Vec::new();
        let body_len = {
            let body = serde_json::to_vec(&ack.to_value(rid)).unwrap();
            ws_header(&mut expect, OPCODE_TEXT, body.len());
            expect.extend_from_slice(&body);
            body.len()
        };
        assert_eq!(out.buf, expect);
        assert_eq!(out.scratch.len(), body_len);
    }
}
