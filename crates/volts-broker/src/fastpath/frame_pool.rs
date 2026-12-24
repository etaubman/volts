//! Reusable JSON publish buffers for the WebSocket hot path (Wave 9).

use std::fmt::Write;

/// Scratch buffer for small wire descriptors (op/sid/epoch/dseq prefix).
#[derive(Debug, Default)]
pub struct WirePrefixScratch {
    buf: String,
}

impl WirePrefixScratch {
    pub fn reset_spliced_header(
        &mut self,
        op: &str,
        sid_json: &str,
        epoch: u32,
        dseq: u64,
    ) -> &str {
        self.buf.clear();
        let _ = write!(
            self.buf,
            "{{\"op\":\"{op}\",\"sid\":{sid_json},\"epoch\":{epoch},\"dseq\":\"{dseq}\","
        );
        &self.buf
    }
}

/// Pool of reusable `String` bodies sized for typical order rows.
#[derive(Debug)]
pub struct BodyBufferPool {
    free: Vec<String>,
    capacity: usize,
}

impl BodyBufferPool {
    pub fn new(initial: usize, body_capacity: usize) -> Self {
        let mut free = Vec::with_capacity(initial);
        for _ in 0..initial {
            free.push(String::with_capacity(body_capacity));
        }
        Self {
            free,
            capacity: initial.max(1),
        }
    }

    pub fn acquire(&mut self) -> String {
        self.free
            .pop()
            .unwrap_or_else(|| String::with_capacity(512))
    }

    pub fn release(&mut self, mut s: String) {
        if self.free.len() < self.capacity {
            s.clear();
            self.free.push(s);
        }
    }
}
