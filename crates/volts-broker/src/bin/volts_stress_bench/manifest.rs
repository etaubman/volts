//! The loss gate. Every load is announced before it starts as one [`Manifest`] per publisher
//! connection; each subscriber checks what it receives against those manifests, by unique
//! message id and by value. Counting alone passes a stream that lost one message and repeated
//! another (`0,1,2,0` for `0,1,2,3`).
//!
//! This file uses only `std`, so that `tests/gate_negative_controls.rs` can compile the same
//! gate and prove that it fails.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};

/// `(n, stamp)` into reusable `(key, document)` buffers for the `n`th message of one connection.
pub(crate) type BodyFn = Arc<dyn Fn(u64, u64, &mut String, &mut String) + Send + Sync>;

pub(crate) fn body_pair(body: &BodyFn, n: u64, ts: u64) -> (String, String) {
    let mut key = String::new();
    let mut data = String::new();
    body(n, ts, &mut key, &mut data);
    (key, data)
}

/// Distinguish successive loads in this process. A clock-based starting
/// value reduces accidental reuse across runs, but separate processes do
/// not coordinate their counters.
fn fresh_epoch() -> u64 {
    static NEXT: LazyLock<AtomicU64> = LazyLock::new(|| {
        let since = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
        AtomicU64::new(since.map_or(1, |d| d.as_micros() as u64))
    });
    NEXT.fetch_add(1, Ordering::Relaxed)
}

/// What one publisher connection is about to send.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Manifest {
    pub topic: String,
    pub epoch: u64,
    pub first_id: u64,
    pub last_id: u64,
    pub count: u64,
}

impl Manifest {
    pub fn new(topic: &str, epoch: u64, first_id: u64, count: u64) -> Self {
        assert!(count > 0, "a manifest announces at least one message");
        Self {
            topic: topic.into(),
            epoch,
            first_id,
            last_id: first_id + count - 1,
            count,
        }
    }

    /// The document member that identifies the `n`th message.
    pub fn member(&self, n: u64) -> String {
        format!("\"_m\":\"{}:{}\"", self.epoch, self.first_id + n)
    }

    fn position(&self, tag: Tag) -> Option<u64> {
        (tag.epoch == self.epoch && (self.first_id..=self.last_id).contains(&tag.id))
            .then(|| tag.id - self.first_id)
    }
}

/// A message's identity as it appears in its document.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Tag {
    pub epoch: u64,
    pub id: u64,
}

impl Tag {
    fn parse(value: &str) -> Option<Self> {
        let (epoch, id) = value.trim_matches('"').split_once(':')?;
        Some(Self {
            epoch: epoch.parse().ok()?,
            id: id.parse().ok()?,
        })
    }
}

/// How one publisher connection's announced messages were submitted.
#[derive(Debug, Default, Clone)]
pub(crate) struct Submitted {
    /// The first `sent` messages were handed to the connection, the rest never were.
    pub sent: u64,
    /// Positions the broker answered with something other than `APPLIED`.
    pub refused: Vec<u64>,
}

/// A load with its manifests and the documents they announce.
#[derive(Clone)]
pub(crate) struct Plan {
    pub manifests: Vec<Manifest>,
    bodies: Vec<BodyFn>,
}

impl Plan {
    /// `streams` connections sending `per_stream` messages each, with contiguous ids.
    pub fn new(
        topic: &str,
        streams: usize,
        per_stream: u64,
        body: impl Fn(usize, Manifest) -> BodyFn,
    ) -> Self {
        let epoch = fresh_epoch();
        let manifests: Vec<Manifest> = (0..streams)
            .map(|p| Manifest::new(topic, epoch, p as u64 * per_stream, per_stream))
            .collect();
        let bodies = manifests.iter().cloned().enumerate();
        Self {
            bodies: bodies.map(|(p, m)| body(p, m)).collect(),
            manifests,
        }
    }

    pub fn body(&self, stream: usize) -> BodyFn {
        self.bodies[stream].clone()
    }

    /// The key and value digest of the message `tag` names, if this plan announced it.
    fn announced(&self, tag: Tag) -> Option<(String, u32)> {
        let mut streams = self.manifests.iter().zip(&self.bodies);
        let (n, body) = streams.find_map(|(m, b)| Some((m.position(tag)?, b)))?;
        let (key, data) = body_pair(body, n, 0);
        let digest = read_doc(&key, &data)?.digest;
        Some((key, digest))
    }

    /// What a subscriber must have received once `submitted` is delivered. `in_view` says
    /// whether the subscription covers a message.
    pub fn expect(
        &self,
        submitted: &[Submitted],
        in_view: impl Fn(&str, &str) -> bool,
    ) -> Expected {
        let mut out = Expected::default();
        for (body, sub) in self.bodies.iter().zip(submitted) {
            let digests: Vec<u32> = (0..sub.sent)
                .map(|n| {
                    let (key, data) = body_pair(body, n, 0);
                    if in_view(&key, &data) {
                        read_doc(&key, &data).map_or(MALFORMED, |d| d.digest)
                    } else {
                        ABSENT
                    }
                })
                .collect();
            let refused: HashSet<u64> = sub.refused.iter().copied().collect();
            out.required += digests.iter().filter(|d| **d != ABSENT).count() as u64;
            out.required -= refused
                .iter()
                .filter(|n| digests.get(**n as usize).is_some_and(|d| *d != ABSENT))
                .count() as u64;
            out.streams.push((digests, refused));
        }
        out
    }

    /// Leave in `sow` what the topic holds after this whole load was applied to it. Keys must
    /// not be shared between connections.
    pub fn apply(&self, sow: &mut Sow) {
        for (m, body) in self.manifests.iter().zip(&self.bodies) {
            for n in 0..m.count {
                let (key, data) = body_pair(body, n, 0);
                let digest = read_doc(&key, &data).map_or(MALFORMED, |d| d.digest);
                sow.insert(key, digest);
            }
        }
    }

    /// Append the value of every message to `log`, the topic's history by offset. Only a load
    /// from one connection has a known order.
    pub fn append_to(&self, log: &mut Vec<u32>) {
        assert_eq!(self.manifests.len(), 1, "one connection has one order");
        log.extend((0..self.manifests[0].count).map(|n| {
            let (key, data) = body_pair(&self.bodies[0], n, 0);
            read_doc(&key, &data).map_or(MALFORMED, |d| d.digest)
        }));
    }
}

/// Value digest by key.
pub(crate) type Sow = HashMap<String, u32>;

/// Value digests of the submitted messages per connection, and the refused positions. A
/// refused message may still have been applied: it is not required, but must be intact.
#[derive(Debug, Default)]
pub(crate) struct Expected {
    pub required: u64,
    streams: Vec<(Vec<u32>, HashSet<u64>)>,
}

// Digests never take these values.
const ABSENT: u32 = 0;
const MALFORMED: u32 = 1;

/// One subscription's record of a load it holds the manifests for.
#[derive(Debug, Clone)]
pub(crate) struct Ledger {
    manifests: Vec<Manifest>,
    check_values: bool,
    /// Digest of the first delivery of each announced message.
    seen: Vec<Vec<u32>>,
    newest: Vec<Option<u64>>,
    received: u64,
    found: Verdict,
}

impl Ledger {
    /// A subscription to `topic`, told what is about to be sent there.
    pub fn new(topic: &str, manifests: &[Manifest]) -> Self {
        assert!(
            manifests.iter().all(|m| m.topic == topic),
            "manifests are for another topic than {topic}"
        );
        Self {
            seen: manifests
                .iter()
                .map(|m| vec![ABSENT; m.count as usize])
                .collect(),
            newest: vec![None; manifests.len()],
            manifests: manifests.to_vec(),
            check_values: true,
            received: 0,
            found: Verdict::default(),
        }
    }

    /// For subscriptions whose frames do not carry the whole published document.
    pub fn ids_only(mut self) -> Self {
        self.check_values = false;
        self
    }

    /// Account for one `UPSERT` frame. Returns whether it is the first delivery of an
    /// announced message; nothing else counts as received.
    pub fn observe(&mut self, frame: &str) -> bool {
        self.record_doc(frame, upsert(frame)).is_some()
    }

    /// Called after the sink has checked the opcode. Keep digest and sequence
    /// checks on the same path; avoid a second frame scan for the timestamp.
    pub fn observe_upsert(&mut self, frame: &str) -> Option<Doc> {
        self.record_doc(frame, keyed_doc(frame))
    }

    fn record_doc(&mut self, frame: &str, parts: Option<(&str, &str)>) -> Option<Doc> {
        let doc = parts.and_then(|(key, data)| read_doc(key, data));
        let Some((tag, doc)) = doc.and_then(|d| Some((d.tag?, d))) else {
            self.found.unexpected += 1;
            self.found.example(|| format!("unidentified frame {frame}"));
            return None;
        };
        if self.manifests.iter().all(|m| m.epoch != tag.epoch) {
            self.found.foreign += 1;
            self.found
                .example(|| format!("id {} from epoch {}", tag.id, tag.epoch));
            return None;
        }
        let mut streams = self.manifests.iter().enumerate();
        let Some((s, n)) = streams.find_map(|(s, m)| Some((s, m.position(tag)?))) else {
            self.found.unexpected += 1;
            self.found
                .example(|| format!("id {} was not announced", tag.id));
            return None;
        };
        let seen = &mut self.seen[s][n as usize];
        if *seen != ABSENT {
            self.found.duplicates += 1;
            self.found
                .example(|| format!("id {} delivered again", tag.id));
            return None;
        }
        *seen = doc.digest;
        self.received += 1;
        if self.newest[s].is_some_and(|newest| n < newest) {
            self.found.out_of_order += 1;
            self.found
                .example(|| format!("id {} delivered after a later one", tag.id));
        } else {
            self.newest[s] = Some(n);
        }
        Some(doc)
    }

    /// Unique announced messages received so far.
    pub fn received(&self) -> u64 {
        self.received
    }

    /// Compare what was received with what was submitted.
    pub fn settle(&self, expected: &Expected) -> Verdict {
        let mut v = self.found.clone();
        v.expected = expected.required;
        v.received = self.received;
        assert_eq!(self.seen.len(), expected.streams.len(), "one plan");
        for ((m, seen), (want, refused)) in
            self.manifests.iter().zip(&self.seen).zip(&expected.streams)
        {
            let mut in_gap = false;
            for (n, got) in seen.iter().copied().enumerate() {
                let want = want.get(n).copied().unwrap_or(ABSENT);
                let id = m.first_id + n as u64;
                let lost = got == ABSENT && want != ABSENT && !refused.contains(&(n as u64));
                if lost {
                    v.missing += 1;
                    v.gaps += u64::from(!in_gap);
                    v.example(|| format!("id {id} missing"));
                } else if got != ABSENT && want == ABSENT {
                    v.unexpected += 1;
                    v.example(|| format!("id {id} is outside the subscription"));
                } else if got != ABSENT && self.check_values && got != want {
                    v.corrupted += 1;
                    v.example(|| format!("id {id} arrived with another value"));
                }
                // Messages outside the view neither open nor close a gap.
                in_gap = lost || (in_gap && got == ABSENT && want == ABSENT);
            }
        }
        v
    }
}

/// The rows of a snapshot (its `ROWS` frames) against `sow`, by key and value. A row may
/// instead hold a value that `newer`, a load still running, writes to that key.
pub(crate) fn audit_rows<S: AsRef<str>>(frames: &[S], sow: &Sow, newer: Option<&Plan>) -> Verdict {
    let mut v = Verdict {
        expected: sow.len() as u64,
        ..Default::default()
    };
    let mut seen: HashSet<&str> = HashSet::with_capacity(sow.len());
    for frame in frames {
        let mut rest = frame.as_ref();
        while let Some((key, data)) = keyed_doc(rest) {
            let Some(doc) = read_doc(key, data) else {
                v.unexpected += 1;
                v.example(|| format!("unreadable row {key}"));
                break;
            };
            rest = &data[doc.len..];
            let Some(want) = sow.get(key) else {
                v.unexpected += 1;
                v.example(|| format!("unexpected row {key}"));
                continue;
            };
            if !seen.insert(key) {
                v.duplicates += 1;
                v.example(|| format!("row {key} sent again"));
                continue;
            }
            v.received += 1;
            let rewritten = || {
                let (k, digest) = newer?.announced(doc.tag?)?;
                Some(k == key && digest == doc.digest)
            };
            if doc.digest != *want && rewritten() != Some(true) {
                v.corrupted += 1;
                v.example(|| format!("row {key} holds another value"));
            }
        }
    }
    for key in sow.keys().filter(|k| !seen.contains(k.as_str())) {
        v.missing += 1;
        v.example(|| format!("row {key} missing"));
    }
    v
}

/// What a check found. Everything but `expected`, `received` and `gaps` counts messages (or
/// rows) that fail it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Verdict {
    pub expected: u64,
    pub received: u64,
    pub missing: u64,
    /// Runs of consecutive missing ids.
    pub gaps: u64,
    pub duplicates: u64,
    pub out_of_order: u64,
    /// Identified as another load's.
    pub foreign: u64,
    /// Not announced, outside the subscription, or without an identity.
    pub unexpected: u64,
    pub corrupted: u64,
    pub examples: Vec<String>,
}

impl Verdict {
    const EXAMPLES: usize = 5;

    fn example(&mut self, what: impl FnOnce() -> String) {
        if self.examples.len() < Self::EXAMPLES {
            self.examples.push(what());
        }
    }

    /// Failures that are neither a lost nor a repeated message.
    pub fn mismatched(&self) -> u64 {
        self.out_of_order + self.foreign + self.unexpected + self.corrupted
    }

    /// Add another subscriber's result.
    pub fn absorb(&mut self, o: Verdict) {
        self.expected += o.expected;
        self.received += o.received;
        self.missing += o.missing;
        self.gaps += o.gaps;
        self.duplicates += o.duplicates;
        self.out_of_order += o.out_of_order;
        self.foreign += o.foreign;
        self.unexpected += o.unexpected;
        self.corrupted += o.corrupted;
        self.examples.extend(o.examples);
        self.examples.truncate(Self::EXAMPLES);
    }

    /// `None` when the check passed.
    pub fn failure(&self) -> Option<String> {
        let parts = [
            (self.missing, "missing"),
            (self.duplicates, "duplicate"),
            (self.out_of_order, "out of order"),
            (self.foreign, "from another run"),
            (self.unexpected, "unexpected"),
            (self.corrupted, "corrupted"),
        ];
        let parts: Vec<String> = parts
            .iter()
            .filter(|(n, _)| *n > 0)
            .map(|(n, what)| format!("{n} {what}"))
            .collect();
        (!parts.is_empty()).then(|| {
            format!(
                "received {} of {}: {} ({})",
                self.received,
                self.expected,
                parts.join(", "),
                self.examples.join("; ")
            )
        })
    }
}

/// A document's identity and the digest of its value.
pub(crate) struct Doc {
    pub stamp: Option<u64>,
    /// Covers the key and every member except the send stamps `_ts` and `_submit_ts`, in any order.
    pub digest: u32,
    pub tag: Option<Tag>,
    /// Bytes of the document in the text it was read from.
    pub len: usize,
}

/// The value digest of an `UPSERT` frame.
pub(crate) fn frame_digest(frame: &str) -> Option<u32> {
    let (key, data) = upsert(frame)?;
    Some(read_doc(key, data)?.digest)
}

fn upsert(frame: &str) -> Option<(&str, &str)> {
    frame
        .contains("\"op\":\"UPSERT\"")
        .then(|| keyed_doc(frame))
        .flatten()
}

/// The next `key` and the text from its `data` on.
fn keyed_doc(text: &str) -> Option<(&str, &str)> {
    let after = |text: &'_ str, pat: &str| text.find(pat).map(|i| i + pat.len());
    let text = &text[after(text, "\"key\":\"")?..];
    let key = &text[..text.as_bytes().iter().position(|&b| b == b'"')?];
    Some((key, &text[after(text, "\"data\":")?..]))
}

/// The broker fills in these members when a publisher leaves them out.
fn is_default(key: &str, name: &str, value: &str) -> bool {
    match name {
        "orderId" => value.trim_matches('"') == key,
        "filled" => value == "\"0\"",
        "region" => value == "\"EMEA\"",
        "status" => value == "\"WORKING\"",
        _ => false,
    }
}

/// Read the compact JSON object at the start of `text`.
fn read_doc(key: &str, text: &str) -> Option<Doc> {
    let mut stamp = None;
    let mut sum = hash(key.as_bytes());
    let mut tag = None;
    let mut at = text.strip_prefix('{').map(|_| 1)?;
    while !text[at..].starts_with('}') {
        let start = at;
        let name = text[at..].strip_prefix('"')?;
        let name = &name[..name.as_bytes().iter().position(|&b| b == b'"')?];
        at += name.len() + 2;
        let value = text[at..].strip_prefix(':')?;
        let value = &value[..value_len(value)?];
        at += 1 + value.len();
        if name == "_m" {
            tag = Tag::parse(value);
        }
        if name == "_ts" {
            stamp = value.trim_matches('"').parse().ok();
        } else if name == "_submit_ts" {
            // Submit stamps are diagnostic only and stay outside the digest.
        } else if !is_default(key, name, value) {
            sum = sum.wrapping_add(hash(&text.as_bytes()[start..at]));
        }
        if text[at..].starts_with(',') {
            at += 1;
        } else if !text[at..].starts_with('}') {
            return None;
        }
    }
    Some(Doc {
        stamp,
        digest: ((sum ^ (sum >> 32)) as u32).max(MALFORMED + 1),
        tag,
        len: at + 1,
    })
}

fn value_len(text: &str) -> Option<usize> {
    let string_len = |text: &str| {
        let mut end = 1;
        loop {
            end += text.as_bytes()[end..].iter().position(|&b| b == b'"')? + 1;
            let body = &text.as_bytes()[1..end - 1];
            let slashes = body.iter().rev().take_while(|b| **b == b'\\').count();
            if slashes % 2 == 0 {
                return Some(end);
            }
        }
    };
    match text.as_bytes().first()? {
        b'"' => string_len(text),
        b'{' | b'[' => {
            let (mut at, mut depth) = (0, 0);
            loop {
                match text.as_bytes().get(at)? {
                    b'"' => at += string_len(&text[at..])? - 1,
                    b'{' | b'[' => depth += 1,
                    b'}' | b']' => depth -= 1,
                    _ => {}
                }
                at += 1;
                if depth == 0 {
                    return Some(at);
                }
            }
        }
        // Both delimiters are ASCII and cannot occur inside a UTF-8 code point.
        _ => text
            .as_bytes()
            .iter()
            .position(|b| matches!(b, b',' | b'}'))
            .filter(|n| *n > 0),
    }
}

/// Not cryptographic: it only has to make an altered value collide with probability 2^-32.
fn hash(bytes: &[u8]) -> u64 {
    const K: u64 = 0x9e37_79b9_7f4a_7c15;
    let mix = |h: u64, word: u64| (h.rotate_left(23) ^ word).wrapping_mul(K);
    let mut words = bytes.chunks_exact(8);
    let mut h = bytes.len() as u64;
    for w in &mut words {
        h = mix(h, u64::from_le_bytes(w.try_into().unwrap_or_default()));
    }
    let mut last = [0; 8];
    last[..words.remainder().len()].copy_from_slice(words.remainder());
    h = mix(h, u64::from_le_bytes(last));
    h = (h ^ (h >> 33)).wrapping_mul(0xff51_afd7_ed55_8ccd);
    h ^ (h >> 33)
}

#[cfg(test)]
mod timestamp_tests {
    use super::*;

    #[test]
    fn schedule_stamp_is_top_level_and_outside_the_digest() {
        let a = read_doc("k", r#"{"v":{"_ts":11},"_ts":123}"#).unwrap();
        let b = read_doc("k", r#"{"v":{"_ts":11},"_ts":"456"}"#).unwrap();
        let c = read_doc("k", r#"{"v":{"_ts":11}}"#).unwrap();
        assert_eq!((a.stamp, b.stamp, c.stamp), (Some(123), Some(456), None));
        assert_eq!((a.digest, b.digest), (c.digest, c.digest));
    }

    #[test]
    fn byte_scans_preserve_utf8_and_escaped_quotes() {
        let text = r#"{"a":"λ\"x","b":42,"_ts":17}"#;
        let doc = read_doc("k", text).unwrap();
        assert_eq!(doc.stamp, Some(17));
        assert_eq!(doc.len, text.len());
        assert!(read_doc("k", r#"{"a":"λ\"x"#).is_none());
    }
}
