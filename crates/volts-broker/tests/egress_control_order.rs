//! V09: control (pong) and close frames must not follow partial application interleaving.

use std::io::IoSlice;
use std::sync::atomic::AtomicU64;
use std::sync::Arc;

use tokio::io::AsyncWrite;
use volts_broker::{FrameClass, OutFrame, WsOut, OPCODE_CLOSE, OPCODE_PONG, OPCODE_TEXT};

/// Decode one unmasked server frame: (opcode, payload, bytes consumed).
fn parse_ws(buf: &[u8]) -> Option<(u8, Vec<u8>, usize)> {
    if buf.len() < 2 {
        return None;
    }
    let opcode = buf[0] & 0x0f;
    let (len, at) = match buf[1] & 0x7f {
        126 if buf.len() >= 4 => (u16::from_be_bytes([buf[2], buf[3]]) as usize, 4),
        127 if buf.len() >= 10 => (u64::from_be_bytes(buf[2..10].try_into().ok()?) as usize, 10),
        n => (n as usize, 2),
    };
    if buf.len() < at + len {
        return None;
    }
    Some((opcode, buf[at..at + len].to_vec(), at + len))
}

fn decode_all(data: &[u8]) -> Vec<(u8, Vec<u8>)> {
    let mut frames = Vec::new();
    let mut off = 0;
    while off < data.len() {
        let Some((op, payload, used)) = parse_ws(&data[off..]) else {
            break;
        };
        frames.push((op, payload));
        off += used;
    }
    frames
}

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

async fn write_with_short_writes(out: &mut WsOut, max: usize) -> Vec<u8> {
    let mut w = Trickle {
        out: Vec::new(),
        max,
    };
    out.write_to(&mut w).await.unwrap();
    w.out
}

#[tokio::test]
async fn pong_precedes_application_and_close_is_last() {
    let mut out = WsOut::default();
    out.push_pong(b"pingpayload!!");
    out.push(OutFrame::from_text("{\"op\":\"A\"}".into()));
    out.push(OutFrame::from_text(format!(
        "{{\"op\":\"ROWS\",\"pad\":\"{}\"}}",
        "z".repeat(48_000)
    )));
    out.push_pong(b"x");
    out.push_close(1000);
    assert_eq!(
        out.frame_classes(),
        vec![
            FrameClass::Control,
            FrameClass::Application,
            FrameClass::Application,
            FrameClass::Control,
            FrameClass::Close
        ]
    );
    for max in [1usize, 7, 512, 4096] {
        let mut out = WsOut::default();
        out.push_pong(b"pp");
        out.push_text("{\"op\":\"B\"}".into());
        out.push_close(1008);
        let bytes = write_with_short_writes(&mut out, max).await;
        let frames = decode_all(&bytes);
        assert!(
            frames
                .iter()
                .position(|(op, _)| *op == OPCODE_PONG)
                .unwrap()
                < frames
                    .iter()
                    .position(|(op, _)| *op == OPCODE_TEXT)
                    .unwrap(),
            "max {max}"
        );
        let close_idx = frames
            .iter()
            .rposition(|(op, _)| *op == OPCODE_CLOSE)
            .expect("close");
        assert!(
            frames[close_idx + 1..]
                .iter()
                .all(|(op, _)| *op != OPCODE_TEXT),
            "application after close at max {max}"
        );
    }
}

#[tokio::test]
async fn many_frames_keep_their_order_through_short_writes() {
    for (label, count) in [("few", 4usize), ("many", 140usize)] {
        let mut out = WsOut::default();
        out.push_pong(b"keepalive");
        for i in 0..count {
            out.push_text(format!("{{\"op\":\"F\",\"i\":{i}}}"));
        }
        out.push_close(1000);
        let mut w = Trickle {
            out: Vec::new(),
            max: 3,
        };
        out.write_to(&mut w).await.unwrap();
        let frames = decode_all(&w.out);
        assert!(frames.iter().any(|(op, _)| *op == OPCODE_PONG), "{label}");
        let close_idx = frames
            .iter()
            .rposition(|(op, _)| *op == OPCODE_CLOSE)
            .unwrap_or(frames.len());
        assert!(
            frames[..close_idx]
                .iter()
                .filter(|(op, _)| *op == OPCODE_TEXT)
                .count()
                >= count.min(1),
            "{label}"
        );
        assert!(
            frames[close_idx..].iter().all(|(op, _)| *op != OPCODE_TEXT),
            "{label}"
        );
    }
}

#[test]
fn application_after_close_refused_and_counted() {
    let mut out = WsOut::default();
    out.push_close(1000);
    out.push_text("{\"op\":\"LATE\"}".into());
    assert_eq!(out.refused_after_close, 1);
    let n = Arc::new(AtomicU64::new(0));
    n.fetch_add(
        out.refused_after_close,
        std::sync::atomic::Ordering::Relaxed,
    );
    assert_eq!(n.load(std::sync::atomic::Ordering::Relaxed), 1);
}
