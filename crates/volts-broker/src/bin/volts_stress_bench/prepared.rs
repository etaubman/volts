//! Precomputed document spans and reusable buffers for the load generator (R20).

use std::sync::Arc;

use itoa::Buffer as ItoaBuf;

use crate::manifest::{BodyFn, Manifest};

pub(crate) const VENUES: [&str; 4] = ["XNAS", "XNYS", "BATS", "ARCA"];

/// Write decimal `n` into `out` without allocating.
fn write_u64(out: &mut String, n: u64) {
    let mut buf = ItoaBuf::new();
    out.push_str(buf.format(n));
}

/// Ramp-style JSON document with static spans and in-buffer formatting for ids and timestamps.
pub(crate) fn ramp_body(publisher: usize, key_slice: u64, m: Manifest) -> BodyFn {
    let member_prefix = format!(",\"_m\":\"{}:", m.epoch);
    Arc::new(move |n, ts, key, data| {
        let k = publisher as u64 * key_slice + n % key_slice;
        key.clear();
        key.push('K');
        write_u64(key, k);
        data.clear();
        data.push_str("{\"symbol\":\"SYM");
        write_u64(data, k % 500);
        data.push_str("\",\"account\":\"ACC");
        write_u64(data, k % 50);
        data.push_str(
            "\",\"status\":\"WORKING\",\"venue\":\"XNAS\",\"bid\":100.25,\"ask\":100.27,\"qty\":",
        );
        write_u64(data, n % 1000);
        data.push_str(&member_prefix);
        write_u64(data, m.first_id + n);
        data.push('"');
        data.push_str(",\"_ts\":");
        write_u64(data, ts);
        data.push('}');
    })
}

pub(crate) fn stream_body(p: usize, keys_per_pub: u64, pad: Arc<str>, m: Manifest) -> BodyFn {
    let member_fn = move |n: u64| m.member(n);
    Arc::new(move |n, ts, key, data| {
        let k = p as u64 * keys_per_pub + n % keys_per_pub;
        key.clear();
        key.push('K');
        write_u64(key, k);
        data.clear();
        data.push_str("{\"symbol\":\"SYM");
        write_u64(data, k % 500);
        data.push_str("\",\"venue\":\"");
        data.push_str(VENUES[(k % 4) as usize]);
        data.push_str("\",\"qty\":");
        write_u64(data, n % 1000);
        data.push_str(",\"pad\":\"");
        data.push_str(&pad);
        data.push_str("\",");
        data.push_str(&member_fn(n));
        data.push_str(",\"_ts\":");
        write_u64(data, ts);
        data.push('}');
    })
}

pub(crate) fn sow_body(
    publisher: usize,
    slice: u64,
    status: &'static str,
    qty_base: u64,
    m: Manifest,
) -> BodyFn {
    let member_fn = move |n: u64| m.member(n);
    Arc::new(move |n, ts, key, data| {
        let i = publisher as u64 * slice + n;
        key.clear();
        key.push('O');
        write_u64(key, i);
        data.clear();
        data.push_str("{\"symbol\":\"SYM");
        write_u64(data, i % 1000);
        data.push_str("\",\"account\":\"ACC");
        write_u64(data, i % 100);
        data.push_str("\",\"client_slang\":\"desk-");
        write_u64(data, i % 20);
        data.push_str("\",\"status\":\"");
        data.push_str(status);
        data.push_str("\",\"venue\":\"");
        data.push_str(VENUES[(i % 4) as usize]);
        data.push_str("\",\"side\":\"BUY\",\"px\":101.5,\"qty\":");
        write_u64(data, qty_base + i % 1000);
        data.push(',');
        data.push_str(&member_fn(n));
        data.push_str(",\"_ts\":");
        write_u64(data, ts);
        data.push('}');
    })
}

pub(crate) fn replay_body(first: u64, m: Manifest) -> BodyFn {
    let member_fn = move |n: u64| m.member(n);
    Arc::new(move |i, ts, key, data| {
        let n = first + i;
        key.clear();
        key.push('R');
        write_u64(key, n);
        data.clear();
        data.push_str("{\"symbol\":\"SYM");
        write_u64(data, n % 500);
        data.push_str("\",\"seq\":");
        write_u64(data, n);
        data.push_str(",\"status\":\"WORKING\",");
        data.push_str(&member_fn(i));
        data.push_str(",\"_ts\":");
        write_u64(data, ts);
        data.push('}');
    })
}

/// Reusable WebSocket PUBLISH frame buffer.
pub(crate) struct PubFrameBuf {
    frame: String,
}

impl Default for PubFrameBuf {
    fn default() -> Self {
        Self {
            frame: String::with_capacity(512),
        }
    }
}

impl PubFrameBuf {
    pub fn publish_json(
        &mut self,
        n: u64,
        topic: &str,
        key: &str,
        data: &str,
        strict: bool,
    ) -> &str {
        self.frame.clear();
        self.frame.push_str("{\"op\":\"PUBLISH\",\"rid\":\"");
        write_u64(&mut self.frame, n);
        self.frame.push_str("\",\"topic\":\"");
        self.frame.push_str(topic);
        self.frame.push_str("\",\"key\":\"");
        self.frame.push_str(key);
        self.frame.push_str("\",\"data\":");
        self.frame.push_str(data);
        if strict {
            self.frame.push_str(",\"receipt\":\"DURABLE\"");
        }
        self.frame.push('}');
        &self.frame
    }
}

#[test]
fn ramp_ids_match_the_announced_stream() {
    let m = Manifest::new("t", 123, 5000, 100);
    let body = ramp_body(2, 2500, m.clone());
    let (mut key, mut data) = (String::new(), String::new());
    for i in [0, 9, 10, 99] {
        body(i, 123456, &mut key, &mut data);
        assert!(data.contains(&m.member(i)));
        assert_eq!(key, format!("K{}", 5000 + i));
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&data).unwrap()["_ts"],
            123456
        );
    }
}
