//! Server-side named bookmarks (`MOST_RECENT`) and `TIMESTAMP` bookmarks.
//!
//! A subscriber acknowledges what it has processed with `BOOKMARK_ACK`; the broker keeps the
//! highest acknowledged offset per topic and bookmark name, on disk when the broker has a
//! data directory, so a `MOST_RECENT` subscription resumes after it across client and
//! broker restarts. Timestamp bookmarks resolve to the first offset committed at or after
//! the time.

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::engine::Bookmark;

/// A bookmark as a subscriber asked for it, before resolution to an offset.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BookmarkSpec {
    Offset(Bookmark),
    /// The subscription's stored bookmark, or `EPOCH` when none is stored.
    MostRecent,
    /// Unix time in nanoseconds.
    Timestamp(u64),
}

impl BookmarkSpec {
    /// Accepts everything [`Bookmark::parse`] does, plus `"MOST_RECENT"` / `"RECENT"`,
    /// `"TS:<time>"`, `{"timestamp": "<time>"}` and `{"timestampNs": <ns>}`, where `<time>`
    /// is RFC 3339 (`2026-12-21T20:00:00.5Z`) or compact ISO 8601 (`20261221T200000.5Z`).
    pub fn parse(v: &Value) -> Result<Self, String> {
        if let Value::String(s) = v {
            let s = s.trim();
            if s.eq_ignore_ascii_case("MOST_RECENT") || s.eq_ignore_ascii_case("RECENT") {
                return Ok(Self::MostRecent);
            }
            if let Some(t) = s.strip_prefix("TS:").or_else(|| s.strip_prefix("ts:")) {
                return parse_timestamp(t).map(Self::Timestamp);
            }
            if s.len() >= 15 && s.as_bytes().get(8) == Some(&b'T') {
                return parse_timestamp(s).map(Self::Timestamp);
            }
        }
        if let Value::Object(m) = v {
            if let Some(ns) = m.get("timestampNs").and_then(Value::as_u64) {
                return Ok(Self::Timestamp(ns));
            }
            if let Some(t) = m.get("timestamp").and_then(Value::as_str) {
                return parse_timestamp(t).map(Self::Timestamp);
            }
        }
        Bookmark::parse(v)
            .map(Self::Offset)
            .ok_or_else(|| format!("unsupported bookmark {v}"))
    }
}

/// Parse a UTC time (`Z` or a `±HH:MM` offset; no zone means UTC) to Unix nanoseconds.
pub fn parse_timestamp(s: &str) -> Result<u64, String> {
    let bad = || format!("unsupported timestamp {s:?}");
    let s = s.trim();
    let (date, rest) = s.split_once(['T', 't']).ok_or_else(bad)?;
    let digits = |t: &str| -> Option<u64> {
        (!t.is_empty() && t.bytes().all(|b| b.is_ascii_digit())).then(|| t.parse().ok())?
    };
    let date = date.replace('-', "");
    if date.len() != 8 {
        return Err(bad());
    }
    let (y, mo, d) = (
        digits(&date[..4]).ok_or_else(bad)? as i64,
        digits(&date[4..6]).ok_or_else(bad)?,
        digits(&date[6..]).ok_or_else(bad)?,
    );
    let (clock, offset_secs) = match rest.find(['Z', 'z', '+', '-']) {
        Some(i) => {
            let zone = &rest[i..];
            let secs = if zone.eq_ignore_ascii_case("z") {
                0
            } else {
                let sign = if zone.starts_with('-') { -1 } else { 1 };
                let hm = zone[1..].replace(':', "");
                if hm.len() != 4 {
                    return Err(bad());
                }
                let h = digits(&hm[..2]).ok_or_else(bad)? as i64;
                let m = digits(&hm[2..]).ok_or_else(bad)? as i64;
                sign * (h * 3600 + m * 60)
            };
            (&rest[..i], secs)
        }
        None => (rest, 0),
    };
    let (hms, frac) = clock.split_once('.').unwrap_or((clock, ""));
    let hms = hms.replace(':', "");
    if hms.len() != 6 || frac.len() > 9 {
        return Err(bad());
    }
    let (h, mi, sec) = (
        digits(&hms[..2]).ok_or_else(bad)?,
        digits(&hms[2..4]).ok_or_else(bad)?,
        digits(&hms[4..]).ok_or_else(bad)?,
    );
    let nanos = if frac.is_empty() {
        0
    } else {
        digits(frac).ok_or_else(bad)? * 10u64.pow(9 - frac.len() as u32)
    };
    if !(1..=12).contains(&mo) || !(1..=31).contains(&d) || h > 23 || mi > 59 || sec > 60 {
        return Err(bad());
    }
    let days = days_from_civil(y, mo as i64, d as i64);
    let secs = days * 86_400 + (h * 3600 + mi * 60 + sec) as i64 - offset_secs;
    u64::try_from(secs)
        .ok()
        .and_then(|s| s.checked_mul(1_000_000_000)?.checked_add(nanos))
        .ok_or_else(bad)
}

/// Days since 1970-01-01 of a proleptic Gregorian date (Howard Hinnant's algorithm).
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// Minimum spacing between [`CommitTimes`] samples.
pub const COMMIT_TIME_RESOLUTION_NS: u64 = 1_000_000;
const MAX_COMMIT_TIME_SAMPLES: usize = 1 << 20;

/// Sparse commit-time index over the volatile replay window: `(time, offset)` at most once
/// per [`COMMIT_TIME_RESOLUTION_NS`], so timestamp lookups cost no per-entry storage.
#[derive(Debug, Default)]
pub struct CommitTimes {
    samples: VecDeque<(u64, u64)>,
}

impl CommitTimes {
    pub fn record(&mut self, now_ns: u64, offset: u64, earliest_retained: u64) {
        if self
            .samples
            .back()
            .is_some_and(|(t, _)| now_ns < t.saturating_add(COMMIT_TIME_RESOLUTION_NS))
        {
            return;
        }
        self.samples.push_back((now_ns, offset));
        // Keep the newest sample at or below the window's start: it bounds the times of
        // the entries after it.
        while self.samples.len() > MAX_COMMIT_TIME_SAMPLES
            || self
                .samples
                .get(1)
                .is_some_and(|(_, o)| *o <= earliest_retained)
        {
            self.samples.pop_front();
        }
    }

    pub fn clear(&mut self) {
        self.samples.clear();
    }

    /// Bookmark that replays every entry committed at or after `ts_ns` (and possibly some
    /// from less than one resolution step before it), or `None` when `ts_ns` precedes the
    /// index.
    pub fn bookmark_at(&self, ts_ns: u64) -> Option<Bookmark> {
        let &(first_ns, _) = self.samples.front()?;
        if ts_ns < first_ns {
            return None;
        }
        // Entries before sample `i - 1` were committed before `ts_ns`; the entries from it up
        // to the next sample were committed less than one resolution step after it.
        let i = self.samples.partition_point(|(t, _)| *t <= ts_ns);
        let (t, offset) = self.samples[i - 1];
        let offset = if ts_ns < t.saturating_add(COMMIT_TIME_RESOLUTION_NS) {
            offset
        } else {
            match self.samples.get(i) {
                Some((_, next)) => *next,
                None => return Some(Bookmark::Now),
            }
        };
        Some(match offset.saturating_sub(1) {
            0 => Bookmark::Epoch,
            n => Bookmark::After(n),
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct StoredBookmark {
    pub generation: String,
    pub offset: u64,
    pub updated_ns: u64,
}

/// topic → bookmark name → bookmark.
pub type BookmarkTopics = BTreeMap<String, BTreeMap<String, StoredBookmark>>;

#[derive(Debug, Default, Serialize, Deserialize)]
struct BookmarkFile {
    topics: BookmarkTopics,
}

/// Changes kept for replicas that already hold an earlier version. A replica that is
/// further behind gets the whole set.
const MAX_RECENT_CHANGES: usize = 4_096;
const BOOKMARK_DELTA_FILE: &str = "bookmarks.delta.jsonl";
/// Compact deltas are compacted into the base after this many bytes (S13).
const MAX_DELTA_BYTES: usize = 256 * 1024;
const _MAX_DELTA_LINES: usize = 64;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BookmarkDeltaEntry {
    topic: String,
    name: String,
    bookmark: StoredBookmark,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BookmarkDeltaBatch {
    from_version: u64,
    to_version: u64,
    changes: Vec<BookmarkDeltaEntry>,
    checksum: String,
}

#[derive(Debug, Default)]
struct Inner {
    file: BookmarkFile,
    version: u64,
    written: u64,
    /// Bytes appended since the last base compaction.
    delta_bytes: usize,
    /// Next persist must rewrite the base file (leader replace / merge).
    force_base: bool,
    /// `(version, topic, name)` of every change after `recent_from`, oldest first.
    recent: VecDeque<(u64, String, String)>,
    recent_from: u64,
    #[cfg(test)]
    writes: u64,
    #[cfg(test)]
    delta_writes: u64,
}

/// What a replica needs to reach `version`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BookmarkUpdate {
    pub version: u64,
    /// The version `topics` adds to; `None` when `topics` is the whole set.
    pub since: Option<u64>,
    pub topics: BookmarkTopics,
}

/// Named bookmarks, persisted to `bookmarks.json` in the data directory (atomic replace).
#[derive(Debug, Default)]
pub struct BookmarkStore {
    path: Option<PathBuf>,
    inner: Mutex<Inner>,
    write: Mutex<()>,
    /// Tasks waiting for their turn to write.
    turn: tokio::sync::Mutex<()>,
}

fn delta_path(data_dir: &Path) -> PathBuf {
    data_dir.join(BOOKMARK_DELTA_FILE)
}

fn apply_delta_batch(file: &mut BookmarkFile, batch: &BookmarkDeltaBatch) -> std::io::Result<()> {
    if batch.checksum != delta_checksum(&batch.changes) {
        return Err(std::io::Error::other("bookmark delta checksum mismatch"));
    }
    for change in &batch.changes {
        file.topics
            .entry(change.topic.clone())
            .or_default()
            .insert(change.name.clone(), change.bookmark.clone());
    }
    Ok(())
}

fn load_bookmarks(path: &Path) -> std::io::Result<BookmarkFile> {
    if path.exists() {
        serde_json::from_slice(&std::fs::read(path)?)
            .map_err(|e| std::io::Error::other(format!("{}: {e}", path.display())))
    } else {
        Ok(BookmarkFile::default())
    }
}

fn delta_checksum(changes: &[BookmarkDeltaEntry]) -> String {
    let body = serde_json::to_vec(changes).unwrap_or_default();
    hex::encode(Sha256::digest(body))
}

impl BookmarkStore {
    pub fn open(data_dir: Option<&Path>) -> std::io::Result<Self> {
        let path = data_dir.map(|d| d.join("bookmarks.json"));
        let mut file = match &path {
            Some(p) => load_bookmarks(p)?,
            None => BookmarkFile::default(),
        };
        let mut written = 0u64;
        let mut version = 0u64;
        let mut delta_bytes = 0usize;
        if let (Some(dir), Some(_)) = (data_dir, path.as_ref()) {
            let deltas = delta_path(dir);
            if deltas.exists() {
                for line in std::fs::read_to_string(&deltas)?.lines() {
                    if line.trim().is_empty() {
                        continue;
                    }
                    let batch: BookmarkDeltaBatch = serde_json::from_str(line)
                        .map_err(|e| std::io::Error::other(format!("{}: {e}", deltas.display())))?;
                    apply_delta_batch(&mut file, &batch)?;
                    written = written.max(batch.to_version);
                    version = version.max(batch.to_version);
                    delta_bytes += line.len();
                }
            }
        }
        Ok(Self {
            path,
            inner: Mutex::new(Inner {
                file,
                version,
                written,
                delta_bytes,
                ..Inner::default()
            }),
            write: Mutex::new(()),
            turn: tokio::sync::Mutex::new(()),
        })
    }

    /// The stored offset of `name` on `topic`, if it was recorded in `generation`.
    pub fn get(&self, topic: &str, name: &str, generation: &str) -> Option<u64> {
        let inner = self.inner.lock().ok()?;
        let b = inner.file.topics.get(topic)?.get(name)?;
        (b.generation == generation).then_some(b.offset)
    }

    /// Advance `name` to `offset` (never backwards within a generation). Returns the
    /// stored offset.
    pub fn record(
        &self,
        topic: &str,
        name: &str,
        generation: &str,
        offset: u64,
        now_ns: u64,
    ) -> u64 {
        let Ok(mut inner) = self.inner.lock() else {
            return offset;
        };
        let slot = inner
            .file
            .topics
            .entry(topic.to_string())
            .or_default()
            .entry(name.to_string())
            .or_insert_with(|| StoredBookmark {
                generation: generation.to_string(),
                offset: 0,
                updated_ns: 0,
            });
        if slot.generation != generation {
            slot.generation = generation.to_string();
            slot.offset = 0;
        }
        if offset <= slot.offset && slot.updated_ns != 0 {
            return slot.offset;
        }
        slot.offset = offset;
        slot.updated_ns = now_ns;
        let stored = slot.offset;
        inner.version += 1;
        let change = (inner.version, topic.to_string(), name.to_string());
        inner.recent.push_back(change);
        if inner.recent.len() > MAX_RECENT_CHANGES {
            inner.recent_from = inner.recent.pop_front().map_or(0, |(v, ..)| v);
        }
        stored
    }

    /// Changes recorded so far (advances with every changed bookmark).
    pub fn version(&self) -> u64 {
        self.inner.lock().map(|i| i.version).unwrap_or(0)
    }

    /// What changed after version `since`, or every bookmark when `since` is `None` or older
    /// than the changes kept.
    pub fn export(&self, since: Option<u64>) -> BookmarkUpdate {
        let inner = crate::sync::lock_unpoisoned(&self.inner);
        let since = since.filter(|v| (inner.recent_from..=inner.version).contains(v));
        let mut topics = BookmarkTopics::new();
        match since {
            None => topics = inner.file.topics.clone(),
            Some(since) => {
                let known = inner.recent.partition_point(|(v, ..)| *v <= since);
                for (_, topic, name) in inner.recent.range(known..) {
                    let names = topics.entry(topic.clone()).or_default();
                    if !names.contains_key(name) {
                        let stored = &inner.file.topics[topic][name];
                        names.insert(name.clone(), stored.clone());
                    }
                }
            }
        }
        BookmarkUpdate {
            version: inner.version,
            since,
            topics,
        }
    }

    /// Mirror a replication leader's bookmarks. The leader is the only broker that
    /// accepts `BOOKMARK_ACK`, so its set replaces this one (including bookmarks a
    /// diverged former leader recorded past the new leader's history). Returns whether
    /// anything changed.
    pub fn replace_all(&self, topics: BookmarkTopics) -> bool {
        let Ok(mut inner) = self.inner.lock() else {
            return false;
        };
        if inner.file.topics == topics {
            return false;
        }
        inner.file.topics = topics;
        inner.version += 1;
        inner.recent.clear();
        inner.recent_from = inner.version;
        inner.force_base = true;
        true
    }

    /// Take over the bookmarks a replication leader changed since the last update.
    pub fn merge(&self, topics: BookmarkTopics) {
        let mut inner = crate::sync::lock_unpoisoned(&self.inner);
        for (topic, names) in topics {
            inner.file.topics.entry(topic).or_default().extend(names);
        }
        inner.version += 1;
        inner.recent.clear();
        inner.recent_from = inner.version;
        inner.force_base = true;
    }

    fn pending_delta_entries(inner: &Inner) -> Vec<BookmarkDeltaEntry> {
        let mut seen = HashSet::new();
        let mut changes = Vec::new();
        for (v, topic, name) in inner.recent.iter().rev() {
            if *v <= inner.written {
                break;
            }
            if !seen.insert((topic.clone(), name.clone())) {
                continue;
            }
            if let Some(bookmark) = inner.file.topics.get(topic).and_then(|m| m.get(name)) {
                changes.push(BookmarkDeltaEntry {
                    topic: topic.clone(),
                    name: name.clone(),
                    bookmark: bookmark.clone(),
                });
            }
        }
        changes.reverse();
        changes
    }

    /// Wait until change `version` is on disk. One write covers everyone who waited for it,
    /// and only the task writing occupies a blocking thread.
    pub async fn persisted(self: &Arc<Self>, version: u64) -> std::io::Result<()> {
        if self.path.is_none() {
            return Ok(());
        }
        let written = || crate::sync::lock_unpoisoned(&self.inner).written;
        if written() >= version {
            return Ok(());
        }
        let _turn = self.turn.lock().await;
        if written() >= version {
            return Ok(());
        }
        let store = self.clone();
        tokio::task::spawn_blocking(move || store.persist())
            .await
            .map_err(std::io::Error::other)?
    }

    pub fn list(&self) -> Value {
        self.inner
            .lock()
            .map(|i| serde_json::to_value(&i.file.topics).unwrap_or(Value::Null))
            .unwrap_or(Value::Null)
    }

    /// Write pending changes (blocking; fsyncs before the rename). Concurrent callers
    /// coalesce: whoever writes covers every change recorded before its snapshot.
    pub fn persist(&self) -> std::io::Result<()> {
        let Some(path) = &self.path else {
            return Ok(());
        };
        let _writer = self
            .write
            .lock()
            .map_err(|e| std::io::Error::other(e.to_string()))?;
        let (data_dir, from_version, to_version, compact, batch_line, full_base) = {
            let inner = self
                .inner
                .lock()
                .map_err(|e| std::io::Error::other(e.to_string()))?;
            if inner.written == inner.version {
                return Ok(());
            }
            let changes = Self::pending_delta_entries(&inner);
            let compact = inner.force_base
                || inner.delta_bytes > MAX_DELTA_BYTES
                || inner.written == 0 && changes.len() > 256
                || changes.is_empty();
            let full_base = compact
                .then(|| serde_json::to_vec_pretty(&inner.file).map_err(std::io::Error::other));
            let batch_line = if compact {
                None
            } else {
                let batch = BookmarkDeltaBatch {
                    from_version: inner.written,
                    to_version: inner.version,
                    changes,
                    checksum: String::new(),
                };
                let checksum = delta_checksum(&batch.changes);
                let batch = BookmarkDeltaBatch { checksum, ..batch };
                let line = serde_json::to_string(&batch).map_err(std::io::Error::other)?;
                Some(line)
            };
            let data_dir = path.parent().map(Path::to_path_buf);
            (
                data_dir,
                inner.written,
                inner.version,
                compact,
                batch_line,
                full_base,
            )
        };
        let Some(data_dir) = data_dir else {
            return Ok(());
        };
        if compact {
            let bytes = full_base.transpose()?.expect("compact implies base bytes");
            let tmp = path.with_extension("json.tmp");
            {
                use std::io::Write;
                let mut f = std::fs::File::create(&tmp)?;
                f.write_all(&bytes)?;
                f.sync_all()?;
            }
            std::fs::rename(&tmp, path)?;
            let delta = delta_path(&data_dir);
            if delta.exists() {
                std::fs::remove_file(&delta)?;
            }
        } else if let Some(line) = &batch_line {
            use std::io::Write;
            let delta = delta_path(&data_dir);
            let mut f = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&delta)?;
            f.write_all(line.as_bytes())?;
            f.write_all(b"\n")?;
            f.sync_all()?;
        }
        let appended = batch_line.as_ref().map(|l| l.len() + 1).unwrap_or(0);
        if let Some(dir) = data_dir.parent() {
            if let Ok(d) = std::fs::File::open(dir) {
                let _ = d.sync_all();
            }
        }
        if let Ok(mut inner) = self.inner.lock() {
            if compact {
                inner.delta_bytes = 0;
                inner.force_base = false;
            } else {
                inner.delta_bytes += appended;
                if inner.delta_bytes > MAX_DELTA_BYTES {
                    inner.force_base = true;
                }
            }
            inner.written = inner.written.max(to_version);
            #[cfg(test)]
            {
                inner.writes += 1;
                if !compact {
                    inner.delta_writes += 1;
                }
            }
            let _ = from_version;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::FutureExt;
    use serde_json::json;

    #[test]
    fn parses_rfc3339_and_compact_iso8601() {
        let want = 1_798_101_600_500_000_000; // 2026-12-24T08:40:00.5Z
        assert_eq!(parse_timestamp("2026-12-24T08:40:00.5Z"), Ok(want));
        assert_eq!(parse_timestamp("20261224T084000.500000Z"), Ok(want));
        assert_eq!(parse_timestamp("20261224T084000.5"), Ok(want));
        assert_eq!(parse_timestamp("2026-12-24T10:40:00.5+02:00"), Ok(want));
        assert_eq!(parse_timestamp("1970-01-01T00:00:00Z"), Ok(0));
        assert!(parse_timestamp("2026-13-01T00:00:00Z").is_err());
        assert!(parse_timestamp("yesterday").is_err());
    }

    #[test]
    fn replicas_mirror_the_leader_set_and_persist_it() {
        let dir = tempfile::TempDir::new().unwrap();
        let leader = BookmarkStore::open(None).unwrap();
        leader.record("orders", "risk", "g1", 12, 1);
        leader.record("orders", "pnl", "g1", 7, 2);
        leader.record("orders", "risk", "g1", 3, 3);
        let BookmarkUpdate {
            version, topics, ..
        } = leader.export(None);
        assert_eq!(version, leader.version());

        let replica = BookmarkStore::open(Some(dir.path())).unwrap();
        replica.record("orders", "stale", "g1", 99, 1);
        assert!(replica.replace_all(topics.clone()));
        assert!(!replica.replace_all(topics), "unchanged set is a no-op");
        replica.persist().unwrap();

        let reopened = BookmarkStore::open(Some(dir.path())).unwrap();
        assert_eq!(reopened.get("orders", "risk", "g1"), Some(12));
        assert_eq!(reopened.get("orders", "pnl", "g1"), Some(7));
        assert_eq!(
            reopened.get("orders", "stale", "g1"),
            None,
            "a diverged node's own bookmarks are dropped"
        );
        assert_eq!(reopened.get("orders", "risk", "g2"), None);
    }

    #[test]
    fn a_replica_that_merges_changes_holds_what_one_sent_the_whole_set_does() {
        let leader = BookmarkStore::default();
        let replica = BookmarkStore::default();
        let mut held = None;
        let mut offset = 0;
        for changes in [3, 0, 1, 700, MAX_RECENT_CHANGES, MAX_RECENT_CHANGES + 1, 2] {
            for _ in 0..changes {
                offset += 1;
                let topic = ["orders", "quotes"][offset as usize % 2];
                let name = format!("n{}", offset % 311);
                leader.record(topic, &name, "g", offset, offset);
            }
            let update = leader.export(held);
            let whole = held.is_none() || changes > MAX_RECENT_CHANGES;
            assert_eq!(update.since, held.filter(|_| !whole), "{changes}");
            let sent: usize = update.topics.values().map(BTreeMap::len).sum();
            if whole {
                replica.replace_all(update.topics);
            } else {
                assert!(sent <= changes, "{sent} sent for {changes}");
                replica.merge(update.topics);
            }
            held = Some(update.version);
            assert_eq!(replica.export(None).topics, leader.export(None).topics);
        }
        // A store that took over someone else's set does not know what changed in it.
        let before = replica.version();
        replica.merge(leader.export(None).topics);
        assert_eq!(replica.export(Some(before)).since, None);
    }

    #[tokio::test]
    async fn one_write_covers_every_acknowledgement_waiting_for_the_disk() {
        let dir = tempfile::TempDir::new().unwrap();
        let store = Arc::new(BookmarkStore::open(Some(dir.path())).unwrap());
        let ack = |n: u64| {
            store.record("orders", &format!("n{n}"), "g", n, n);
            let (store, version) = (store.clone(), store.version());
            async move { store.persisted(version).await }
        };
        // The disk is busy with the first write while the others arrive.
        let turn = store.turn.lock().await;
        let waiting = futures_util::future::join_all((1..=200).map(ack));
        tokio::pin!(waiting);
        assert!(waiting.as_mut().now_or_never().is_none());
        let blocked = store.write.lock().unwrap();
        drop(turn);
        assert!(waiting.as_mut().now_or_never().is_none());
        let late = ack(201);
        drop(blocked);
        assert!(waiting.await.iter().all(Result::is_ok));
        late.await.unwrap();
        assert_eq!(store.inner.lock().unwrap().writes, 1);
        let reopened = BookmarkStore::open(Some(dir.path())).unwrap();
        assert_eq!(reopened.export(None).topics, store.export(None).topics);
    }

    #[tokio::test]
    async fn a_failed_write_is_reported_and_the_next_one_covers_it() {
        let dir = tempfile::TempDir::new().unwrap();
        let store = Arc::new(BookmarkStore::open(Some(dir.path())).unwrap());
        let in_the_way = dir.path().join(BOOKMARK_DELTA_FILE);
        std::fs::create_dir(&in_the_way).unwrap();
        store.record("orders", "risk", "g", 5, 1);
        let version = store.version();
        assert!(store.persisted(version).await.is_err());
        std::fs::remove_dir(&in_the_way).unwrap();
        store.persisted(version).await.unwrap();
        let reopened = BookmarkStore::open(Some(dir.path())).unwrap();
        assert_eq!(reopened.get("orders", "risk", "g"), Some(5));
    }

    #[test]
    fn bookmark_specs_parse() {
        assert_eq!(
            BookmarkSpec::parse(&json!("MOST_RECENT")),
            Ok(BookmarkSpec::MostRecent)
        );
        assert_eq!(
            BookmarkSpec::parse(&json!("TS:1970-01-01T00:00:01Z")),
            Ok(BookmarkSpec::Timestamp(1_000_000_000))
        );
        assert_eq!(
            BookmarkSpec::parse(&json!("19700101T000001")),
            Ok(BookmarkSpec::Timestamp(1_000_000_000))
        );
        assert_eq!(
            BookmarkSpec::parse(&json!({"timestampNs": 7})),
            Ok(BookmarkSpec::Timestamp(7))
        );
        assert_eq!(
            BookmarkSpec::parse(&json!("42")),
            Ok(BookmarkSpec::Offset(Bookmark::After(42)))
        );
        assert_eq!(
            BookmarkSpec::parse(&json!("EPOCH")),
            Ok(BookmarkSpec::Offset(Bookmark::Epoch))
        );
        assert!(BookmarkSpec::parse(&json!("soon")).is_err());
    }

    #[test]
    fn wave8_bookmark_parse_fuzz_smoke() {
        let seeds = [
            json!(null),
            json!(""),
            json!("TS:not-a-time"),
            json!({"timestampNs": u64::MAX}),
            json!("12345678901234567890"),
            json!({"0": "1", "1": "2"}),
        ];
        for v in seeds {
            let _ = std::panic::catch_unwind(|| BookmarkSpec::parse(&v));
            let _ = BookmarkSpec::parse(&v);
        }
    }

    #[test]
    fn commit_times_never_skip_entries_at_or_after_the_timestamp() {
        let ms = COMMIT_TIME_RESOLUTION_NS;
        let mut t = CommitTimes::default();
        // Offsets 1..=100 committed 0.1 ms apart starting at 10 ms.
        let time_of = |o: u64| 10 * ms + (o - 1) * ms / 10;
        for o in 1..=100 {
            t.record(time_of(o), o, 1);
        }
        assert_eq!(t.bookmark_at(ms), None, "before the index");
        for ts in [10 * ms, 10 * ms + 1, 13 * ms + 50, 19 * ms, 30 * ms] {
            let after = t.bookmark_at(ts).unwrap().after_offset(100);
            let first = (1..=100).find(|o| time_of(*o) >= ts).unwrap_or(101);
            assert!(
                after < first,
                "ts {ts}: replay starts after {after}, first {first}"
            );
            assert!(first - after <= 11, "at most one resolution step early");
        }
    }

    #[test]
    fn commit_times_are_exact_across_quiet_gaps() {
        let ms = COMMIT_TIME_RESOLUTION_NS;
        let mut t = CommitTimes::default();
        // A burst of 1..=5 inside one millisecond, quiet, then 6..=9.
        for o in 1..=5 {
            t.record(10 * ms + o * 1000, o, 1);
        }
        for o in 6..=9 {
            t.record(40 * ms + o * 1000, o, 1);
        }
        assert_eq!(t.bookmark_at(25 * ms), Some(Bookmark::After(5)));
        assert_eq!(t.bookmark_at(10 * ms + 1000), Some(Bookmark::Epoch));
        assert_eq!(t.bookmark_at(10 * ms), None);
        assert_eq!(t.bookmark_at(60 * ms), Some(Bookmark::Now));
    }

    #[test]
    fn commit_times_prune_to_the_retained_window() {
        let ms = COMMIT_TIME_RESOLUTION_NS;
        let mut t = CommitTimes::default();
        for o in 1..=50 {
            t.record(o * ms, o, o.saturating_sub(9));
        }
        assert_eq!(t.samples.len(), 10);
        assert_eq!(t.samples.front(), Some(&(41 * ms, 41)));
    }

    #[test]
    fn delta_persist_appends_instead_of_rewriting_the_whole_file() {
        let dir = tempfile::TempDir::new().unwrap();
        let store = BookmarkStore::open(Some(dir.path())).unwrap();
        // Establish a base on disk (large first batch compacts to bookmarks.json).
        for i in 1..=300 {
            store.record("orders", &format!("b{i}"), "g", i, i);
        }
        store.persist().unwrap();
        let base_path = dir.path().join("bookmarks.json");
        assert!(base_path.exists());
        let base_bytes = std::fs::metadata(&base_path).map(|m| m.len()).unwrap_or(0);
        store.record("orders", "hot", "g", 99, 99);
        store.persist().unwrap();
        let inner = store.inner.lock().unwrap();
        assert!(inner.delta_writes >= 1, "expected a delta append");
        drop(inner);
        let delta_path = dir.path().join(BOOKMARK_DELTA_FILE);
        assert!(delta_path.exists());
        assert!(
            std::fs::metadata(&delta_path).unwrap().len() < base_bytes.max(1),
            "delta should be smaller than a full rewrite for one bookmark"
        );
        let reopened = BookmarkStore::open(Some(dir.path())).unwrap();
        assert_eq!(reopened.get("orders", "hot", "g"), Some(99));
    }

    #[test]
    fn store_survives_reopen_and_ignores_other_generations() {
        let dir = tempfile::TempDir::new().unwrap();
        let store = BookmarkStore::open(Some(dir.path())).unwrap();
        assert_eq!(store.record("orders", "risk", "g1", 10, 1), 10);
        assert_eq!(
            store.record("orders", "risk", "g1", 7, 2),
            10,
            "never backwards"
        );
        store.record("quotes", "risk", "g1", 3, 3);
        store.persist().unwrap();
        drop(store);
        let store = BookmarkStore::open(Some(dir.path())).unwrap();
        assert_eq!(store.get("orders", "risk", "g1"), Some(10));
        assert_eq!(store.get("quotes", "risk", "g1"), Some(3));
        assert_eq!(store.get("orders", "risk", "g2"), None);
        assert_eq!(store.get("orders", "ops", "g1"), None);
        assert_eq!(
            store.record("orders", "risk", "g2", 2, 4),
            2,
            "new generation restarts"
        );
    }
}
