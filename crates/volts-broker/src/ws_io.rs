//! Server-side WebSocket egress: frames are encoded straight into one coalescing buffer per
//! session and written with as few syscalls as possible. Large bodies (SOW `ROWS` chunks,
//! big documents) are written from their shared buffers with vectored writes instead of
//! being copied. Inbound frames are still parsed by tungstenite.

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
    ws_header, OutFrame, WsChunk, OPCODE_CLOSE, OPCODE_PONG, OPCODE_TEXT, VECTORED_BODY_BYTES,
};
use crate::server::AppState;

pub(crate) type WsStream = WebSocketStream<hyper_util::rt::TokioIo<hyper::upgrade::Upgraded>>;

/// Max IO slices handed to one `writev` (well under `IOV_MAX`).
const MAX_IOVECS: usize = 64;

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
}

impl Large {
    fn bytes(&self) -> &[u8] {
        match self {
            Large::Shared(s) => s.as_bytes(),
            Large::Owned(s) => s.as_bytes(),
        }
    }
}

/// Outbound frames waiting for the next socket write, strictly in the order pushed.
#[derive(Default)]
pub struct WsOut {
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
        self.push_referencing(frame, VECTORED_BODY_BYTES);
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

    pub fn push_text(&mut self, text: String) {
        self.push(OutFrame::from_text(text));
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
        if Ack::rid_fits_unescaped(rid) {
            let body_len = ack.plain_json_len(rid);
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
            ack.write_json(rid, &mut self.buf);
            debug_assert_eq!(self.buf.len() - start, body_len);
            return;
        }
        self.scratch.clear();
        ack.write_json(rid, &mut self.scratch);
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
        // A short vectored write may stop inside a header or a shared body.
        // Track the part and the byte within it so rebuilding the slice list
        // never resends a prefix that the socket already accepted.
        let (mut at, mut off) = (0usize, 0usize);
        loop {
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
            let mut n = match &slices[..used] {
                [one] => w.write(one).await?,
                many => w.write_vectored(many).await?,
            };
            self.stats.writes += 1;
            self.stats.short_writes += u64::from(n < offered);
            if n == 0 {
                return Err(std::io::ErrorKind::WriteZero.into());
            }
            while let Some(part) = self.part(at) {
                let rest = part.len() - off;
                if n < rest {
                    off += n;
                    break;
                }
                n -= rest;
                at += 1;
                off = 0;
            }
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
    let protocol = header_has_token(
        headers,
        header::SEC_WEBSOCKET_PROTOCOL,
        volts_protocol::SUBPROTOCOL,
    );
    let Some(on_upgrade) = req.extensions_mut().remove::<hyper::upgrade::OnUpgrade>() else {
        return (StatusCode::UPGRADE_REQUIRED, "connection is not upgradable").into_response();
    };
    tokio::spawn(async move {
        let Ok(upgraded) = on_upgrade.await else {
            return;
        };
        let io = hyper_util::rt::TokioIo::new(upgraded);
        let ws = WebSocketStream::from_raw_socket(io, Role::Server, None).await;
        crate::server::handle_socket(ws, state).await;
    });
    let mut res = Response::new(Body::empty());
    *res.status_mut() = StatusCode::SWITCHING_PROTOCOLS;
    let h = res.headers_mut();
    h.insert(header::CONNECTION, HeaderValue::from_static("upgrade"));
    h.insert(header::UPGRADE, HeaderValue::from_static("websocket"));
    if let Ok(accept) = HeaderValue::from_str(&derive_accept_key(key.as_bytes())) {
        h.insert(header::SEC_WEBSOCKET_ACCEPT, accept);
    }
    if protocol {
        h.insert(
            header::SEC_WEBSOCKET_PROTOCOL,
            HeaderValue::from_static(volts_protocol::SUBPROTOCOL),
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

    #[tokio::test]
    async fn coalesced_and_vectored_writes_preserve_frame_bytes() {
        let small = OutFrame::from_text("{\"op\":\"A\"}".into());
        let big = OutFrame::from_text(format!(
            "{{\"op\":\"ROWS\",\"pad\":\"{}\"}}",
            "z".repeat(40_000)
        ));
        let mut expected = Vec::new();
        for f in [&small, &big, &small, &big, &small] {
            match f.clone().write_ws(&mut expected, VECTORED_BODY_BYTES) {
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
            let unit = ack.plain_json_len("a");
            let rid_len = target_body + 1 - unit;
            assert!(
                rid_len >= 1,
                "target {target_body} too small for ack {ack:?}"
            );
            let rid: String = "a".repeat(rid_len);
            assert!(Ack::rid_fits_unescaped(&rid));
            assert_eq!(ack.plain_json_len(&rid), target_body, "rid_len {rid_len}");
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
                        ack.write_json(&rid, &mut frame);
                        assert_eq!(out.buf, frame, "target {target} ack {ack:?}");
                        let body = payload_from_frame(&out.buf);
                        let expect = serde_json::to_vec(&ack.to_value(&rid)).unwrap();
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
            let mut body = Vec::new();
            ack.write_json(rid, &mut body);
            ws_header(&mut expect, OPCODE_TEXT, body.len());
            expect.extend_from_slice(&body);
            body.len()
        };
        assert_eq!(out.buf, expect);
        assert_eq!(out.scratch.len(), body_len);
    }
}
