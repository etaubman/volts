//! Right side of the live join: rows of the securities topic, recorded in that
//! topic's commit order and pulled by every topic that maintains live views.

use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

use serde_json::Value;
use volts_views::SecurityRef;

pub const DEFAULT_JOIN_RIGHT_TOPIC: &str = "securities";
const DEFAULT_LOG_CAP: usize = 65_536;

/// Position of a consumer in the feed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FeedCursor {
    pub generation: u64,
    pub seq: u64,
}

/// What a consumer must apply to catch up.
#[derive(Debug)]
pub enum FeedDelta {
    /// Newest version of each instrument changed since the cursor.
    Changes(Vec<(u64, SecurityRef)>),
    /// The cursor fell behind the retained log or the right side was replaced:
    /// rebuild from every row (tombstones included).
    Resync(Vec<(u64, SecurityRef)>),
}

#[derive(Debug, Default)]
struct FeedState {
    generation: u64,
    rows: BTreeMap<String, (u64, SecurityRef)>,
    log: VecDeque<(u64, String)>,
}

#[derive(Debug)]
pub struct JoinFeed {
    seq: AtomicU64,
    log_cap: usize,
    inner: Mutex<FeedState>,
}

impl Default for JoinFeed {
    fn default() -> Self {
        Self::with_log_cap(DEFAULT_LOG_CAP)
    }
}

impl JoinFeed {
    pub fn with_log_cap(log_cap: usize) -> Self {
        Self {
            seq: AtomicU64::new(0),
            log_cap: log_cap.max(1),
            inner: Mutex::new(FeedState::default()),
        }
    }

    pub fn seq(&self) -> u64 {
        self.seq.load(Ordering::Acquire)
    }

    /// Record the right-topic row for `key` at `version` (its commit offset);
    /// `doc` is `None` for a delete. Versions older than the recorded one are ignored.
    pub fn record(&self, version: u64, key: &str, doc: Option<&Value>) {
        let sec = security_from_doc(key, doc);
        let mut st = crate::sync::lock_unpoisoned(&self.inner);
        if st.rows.get(key).is_some_and(|(v, _)| version < *v) {
            return;
        }
        st.rows.insert(key.to_string(), (version, sec));
        let seq = self.seq.fetch_add(1, Ordering::AcqRel) + 1;
        st.log.push_back((seq, key.to_string()));
        while st.log.len() > self.log_cap {
            st.log.pop_front();
        }
    }

    /// Replace the whole right side (snapshot install); consumers resync.
    pub fn replace_all<'a>(
        &self,
        rows: impl IntoIterator<Item = (u64, &'a str, Option<&'a Value>)>,
    ) {
        let mut st = crate::sync::lock_unpoisoned(&self.inner);
        let mut next: BTreeMap<String, (u64, SecurityRef)> = BTreeMap::new();
        for (version, key, doc) in rows {
            next.insert(key.to_string(), (version, security_from_doc(key, doc)));
        }
        for (key, (version, _)) in &st.rows {
            next.entry(key.clone())
                .or_insert_with(|| (*version, security_from_doc(key, None)));
        }
        st.rows = next;
        st.generation += 1;
        st.log.clear();
        self.seq.fetch_add(1, Ordering::AcqRel);
    }

    /// Every row (tombstones included), and the cursor that follows them.
    pub fn rows(&self) -> (FeedCursor, Vec<(u64, SecurityRef)>) {
        let st = crate::sync::lock_unpoisoned(&self.inner);
        let now = FeedCursor {
            generation: st.generation,
            seq: self.seq(),
        };
        (now, st.rows.values().cloned().collect())
    }

    /// Up to `max` changes after `cursor`, and the cursor to resume from.
    pub fn since(&self, cursor: FeedCursor, max: usize) -> (FeedCursor, FeedDelta) {
        let (now, covered, mut by_key, through) = {
            let st = crate::sync::lock_unpoisoned(&self.inner);
            let now = FeedCursor {
                generation: st.generation,
                seq: self.seq(),
            };
            if cursor.generation != st.generation {
                let all = st.rows.values().cloned().collect::<Vec<_>>();
                return (now, FeedDelta::Resync(all));
            }
            let covered = match st.log.front() {
                Some((first, _)) => *first <= cursor.seq + 1,
                None => cursor.seq == now.seq,
            };
            if !covered {
                let all = st.rows.values().cloned().collect::<Vec<_>>();
                return (now, FeedDelta::Resync(all));
            }
            // Log sequences are contiguous, so the first change to read is found by position.
            let start = match st.log.front() {
                Some((first, _)) => (cursor.seq + 1 - first) as usize,
                None => 0,
            };
            let taken = st.log.range(start.min(st.log.len())..).take(max.max(1));
            let mut through = cursor.seq;
            let mut by_key: std::collections::HashMap<String, (u64, SecurityRef)> =
                std::collections::HashMap::new();
            for (seq, key) in taken {
                through = *seq;
                if let Some(row) = st.rows.get(key) {
                    by_key.insert(key.clone(), row.clone());
                }
            }
            (now, true, by_key, through)
        };
        let _ = covered;
        let mut keys: Vec<String> = by_key.keys().cloned().collect();
        keys.sort_unstable();
        let changes = keys.into_iter().filter_map(|k| by_key.remove(&k)).collect();
        let next = FeedCursor {
            seq: through,
            ..now
        };
        (next, FeedDelta::Changes(changes))
    }
}

fn security_from_doc(key: &str, doc: Option<&Value>) -> SecurityRef {
    match doc {
        Some(doc) => SecurityRef {
            instrument_id: key.to_string(),
            symbol: doc
                .get("symbol")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .to_string(),
            price: doc
                .get("price")
                .and_then(|v| v.as_i64().or_else(|| v.as_f64().map(|f| f.round() as i64)))
                .unwrap_or(0),
            deleted: false,
        },
        None => SecurityRef {
            instrument_id: key.to_string(),
            symbol: String::new(),
            price: 0,
            deleted: true,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn consumers_get_the_newest_version_per_instrument_and_ignore_stale_writes() {
        let feed = JoinFeed::default();
        feed.record(1, "I1", Some(&json!({"symbol": "AAA", "price": 10})));
        feed.record(2, "I1", Some(&json!({"symbol": "AAA", "price": 11})));
        feed.record(1, "I1", Some(&json!({"symbol": "OLD", "price": 1})));
        feed.record(3, "I2", None);
        let (cursor, delta) = feed.since(FeedCursor::default(), usize::MAX);
        let FeedDelta::Changes(rows) = delta else {
            panic!("expected changes");
        };
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].1.price, 11);
        assert!(rows[1].1.deleted);
        let (_, delta) = feed.since(cursor, usize::MAX);
        assert!(matches!(delta, FeedDelta::Changes(ref r) if r.is_empty()));
    }

    #[test]
    fn a_consumer_reads_only_what_follows_its_cursor_a_batch_at_a_time() {
        let feed = JoinFeed::with_log_cap(100);
        for v in 1..=150 {
            feed.record(v, &format!("I{:03}", v % 60), None);
        }
        let mut cursor = FeedCursor {
            generation: 0,
            seq: 90,
        };
        let mut sizes = Vec::new();
        while cursor.seq < feed.seq() {
            let (next, delta) = feed.since(cursor, 25);
            let FeedDelta::Changes(rows) = delta else {
                panic!("the cursor is covered");
            };
            sizes.push((next.seq, rows.len()));
            cursor = next;
        }
        assert_eq!(sizes, [(115, 25), (140, 25), (150, 10)]);
    }

    #[test]
    fn a_lagging_cursor_or_replaced_feed_resyncs() {
        let feed = JoinFeed::with_log_cap(2);
        for v in 1..=5 {
            feed.record(v, &format!("I{v}"), Some(&json!({"price": v})));
        }
        let (cursor, delta) = feed.since(FeedCursor::default(), usize::MAX);
        assert!(matches!(delta, FeedDelta::Resync(ref r) if r.len() == 5));
        feed.replace_all([(9, "I9", Some(&json!({"price": 9})))]);
        let (_, delta) = feed.since(cursor, usize::MAX);
        let FeedDelta::Resync(rows) = delta else {
            panic!("expected resync");
        };
        assert_eq!(rows.iter().filter(|(_, s)| !s.deleted).count(), 1);
        assert_eq!(rows.len(), 6);
    }
}
