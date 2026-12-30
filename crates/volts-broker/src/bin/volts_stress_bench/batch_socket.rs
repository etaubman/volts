//! Optional receiver for the local benchmark broker's unfragmented JSON frames.
//! Tungstenite owns the upgrade and masked client writes. Choose the reader
//! before HELLO and never switch it mid-session (both codecs buffer ahead).
use std::pin::Pin;
use std::task::{ready, Context, Poll};

use futures_util::{Sink, Stream, StreamExt};
use tokio::io::{AsyncRead, ReadBuf};
use tokio_tungstenite::tungstenite::{Error, Message};

use super::{LatSink, Ws};

const INITIAL: usize = 128 * 1024;
const MAX_PAYLOAD: usize = 512 << 20;

struct TextFrames {
    buf: Vec<u8>,
    start: usize,
    end: usize,
}

fn invalid(reason: &'static str) -> Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, reason).into()
}

// Only the server's unmasked final text frames are valid for this workload.
// Never skip unsupported frames or treat a partial final frame as a clean EOF.
fn header(b: &[u8]) -> Result<Option<(usize, usize)>, Error> {
    if b.len() < 2 {
        return Ok(None);
    }
    if b[0] != 0x81 || b[1] >= 128 {
        return Err(invalid("expected unmasked, unfragmented server text"));
    }
    let (size, len) = match b[1] {
        126 if b.len() < 4 => return Ok(None),
        126 => (4, u16::from_be_bytes([b[2], b[3]]) as u64),
        127 if b.len() < 10 => return Ok(None),
        127 => (10, u64::from_be_bytes(b[2..10].try_into().unwrap())),
        n => (2, n as u64),
    };
    if (size == 4 && len < 126) || (size == 10 && len <= 65535) || len > MAX_PAYLOAD as u64 {
        return Err(invalid("invalid server frame length"));
    }
    Ok(Some((size, len as usize)))
}

impl TextFrames {
    fn new() -> Self {
        Self {
            buf: vec![0; INITIAL],
            start: 0,
            end: 0,
        }
    }

    fn poll_text<R: AsyncRead + Unpin>(
        &mut self,
        mut io: R,
        cx: &mut Context<'_>,
    ) -> Poll<Result<&str, Error>> {
        loop {
            if let Some((size, len)) = header(&self.buf[self.start..self.end])? {
                let first = self.start + size;
                let last = first + len;
                if last <= self.end {
                    self.start = last;
                    return Poll::Ready(
                        std::str::from_utf8(&self.buf[first..last])
                            .map_err(|_| invalid("invalid UTF-8 in server frame")),
                    );
                }
            }
            if self.start == self.end {
                self.start = 0;
                self.end = 0;
            } else if self.end == self.buf.len() {
                if self.start != 0 {
                    self.buf.copy_within(self.start..self.end, 0);
                    self.end -= self.start;
                    self.start = 0;
                } else {
                    // Grow only as bytes arrive, never from an advertised length alone.
                    self.buf
                        .resize((self.buf.len() * 2).min(MAX_PAYLOAD + 10), 0);
                }
            }
            let mut read = ReadBuf::new(&mut self.buf[self.end..]);
            ready!(Pin::new(&mut io).poll_read(cx, &mut read))?;
            if read.filled().is_empty() {
                return Poll::Ready(Err(invalid("unexpected EOF from benchmark broker")));
            }
            self.end += read.filled().len();
        }
    }
}

pub(crate) struct Socket {
    ws: Ws,
    frames: Option<TextFrames>,
}

impl Socket {
    pub(super) fn new(ws: Ws, url: &str, client: &str) -> Self {
        let batch = matches!(client, "stress-bench-replay" | "stress-bench-sub")
            && url.starts_with("ws://127.0.0.1:")
            && std::env::var("VOLTS_BENCH_BATCH_RX").as_deref() == Ok("1");
        if batch {
            eprintln!("[batch-rx] {client}");
        }
        Self {
            ws,
            frames: batch.then(TextFrames::new),
        }
    }

    pub(super) async fn drain(mut self, sink: &LatSink) -> Result<(), Error> {
        if let Some(frames) = &mut self.frames {
            loop {
                std::future::poll_fn(|cx| {
                    frames
                        .poll_text(self.ws.get_mut(), cx)
                        .map(|result| result.map(|text| sink.record(text)))
                })
                .await?;
            }
        }
        while let Some(msg) = self.ws.next().await {
            if let Message::Text(text) = msg? {
                sink.record(&text);
            }
        }
        Err(Error::ConnectionClosed)
    }
}

impl Stream for Socket {
    type Item = Result<Message, Error>;
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        match &mut this.frames {
            Some(frames) => frames
                .poll_text(this.ws.get_mut(), cx)
                .map(|r| Some(r.map(|t| Message::Text(t.to_owned())))),
            None => Pin::new(&mut this.ws).poll_next(cx),
        }
    }
}

impl Sink<Message> for Socket {
    type Error = Error;
    fn poll_ready(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Error>> {
        Pin::new(&mut self.ws).poll_ready(cx)
    }
    fn start_send(mut self: Pin<&mut Self>, msg: Message) -> Result<(), Error> {
        Pin::new(&mut self.ws).start_send(msg)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Error>> {
        Pin::new(&mut self.ws).poll_flush(cx)
    }
    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Error>> {
        Pin::new(&mut self.ws).poll_close(cx)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt;

    async fn one(rx: &mut TextFrames, mut read: impl AsyncRead + Unpin) -> Result<String, Error> {
        std::future::poll_fn(|cx| rx.poll_text(&mut read, cx).map(|r| r.map(str::to_owned))).await
    }

    #[tokio::test]
    async fn handles_split_headers_coalesced_frames_and_partial_reads() {
        let (mut writer, mut reader) = tokio::io::duplex(197);
        let sizes = [0usize, 1, 125, 126, 65535, 65536, INITIAL + 1, 777];
        let sending = tokio::spawn(async move {
            for len in sizes {
                let mut b = vec![0x81];
                if len < 126 {
                    b.push(len as u8);
                } else if len <= 65535 {
                    b.push(126);
                    b.extend_from_slice(&(len as u16).to_be_bytes());
                } else {
                    b.push(127);
                    b.extend_from_slice(&(len as u64).to_be_bytes());
                }
                for byte in b {
                    writer.write_all(&[byte]).await.unwrap();
                    tokio::task::yield_now().await;
                }
                writer.write_all(&vec![b'x'; len]).await.unwrap();
            }
            writer
                .write_all(b"\x81\x03\xe6\xb3\xa8\x81\x01z")
                .await
                .unwrap();
        });
        let mut frames = TextFrames::new();
        for len in sizes {
            assert_eq!(
                one(&mut frames, &mut reader).await.unwrap(),
                "x".repeat(len)
            );
        }
        assert_eq!(one(&mut frames, &mut reader).await.unwrap(), "注");
        assert_eq!(one(&mut frames, &mut reader).await.unwrap(), "z");
        sending.await.unwrap();
        assert!(one(&mut frames, &mut reader).await.is_err());
    }

    #[tokio::test]
    async fn rejects_invalid_or_incomplete_frames() {
        for bytes in [
            &b"\x81"[..],
            b"\x81\x02x",
            b"\x81\x01\xff",
            b"\x81\x80",
            b"\x01\x00",
            b"\xc1\x00",
            b"\x82\x00",
            b"\x81\x7e\x00\x01z",
            b"\x81\x7f\x00\x00\x00\x00\x00\x00\x00\x01z",
            b"\x81\x7f\x00\x00\x00\x00\x20\x00\x00\x01",
        ] {
            assert!(
                one(&mut TextFrames::new(), bytes).await.is_err(),
                "{bytes:?}"
            );
        }
    }
}
