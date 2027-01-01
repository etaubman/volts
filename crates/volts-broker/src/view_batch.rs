//! Latest-state conflation and QUERY_DIFF_BATCH encoding.
//!
//! P11 attaches this sink to opted-in live queries. Protected events stay
//! fences. Quote replacements collapse to the newest eligible version at a
//! complete cut.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{json, Value};

use crate::desk_performance::{
    VIEW_BATCH_MAX_CHANGED_KEYS, VIEW_BATCH_MAX_GROUP_BYTES, VIEW_BATCH_MAX_PARTS,
};
use crate::wire_conflation::body_indicates_critical;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ViewRow {
    pub key: String,
    pub version: u64,
    pub data: Value,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ViewEventKind {
    Upsert,
    Delete,
    FilterExit,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ViewEvent {
    pub offset: u64,
    pub key: String,
    pub version: u64,
    pub kind: ViewEventKind,
    pub data: Option<Value>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SinkStats {
    pub observations: u64,
    pub projections: u64,
    pub fences: u64,
    pub dirty_overflows: u64,
    pub size_estimates: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WindowDiff {
    pub base_offset: u64,
    pub cut: u64,
    pub removes: Vec<(String, String, u64)>,
    pub upserts: Vec<(String, usize, u64, Value)>,
    pub moves: Vec<(String, usize)>,
}

#[derive(Clone, Debug)]
pub struct LatestState {
    pub processed_cut: u64,
    pub emitted_cut: u64,
    pub delivered: Vec<ViewRow>,
    images: BTreeMap<String, ViewRow>,
    dirty: BTreeSet<String>,
    rank_dirty: bool,
    first_dirty_ms: Option<u64>,
    deadline_ms: Option<u64>,
    period_ms: u64,
    phase_ms: u64,
    limit: usize,
    max_dirty: usize,
    pending_fence: Option<ViewEvent>,
    pub stats: SinkStats,
}

impl LatestState {
    pub fn new(period_ms: u64, phase_ms: u64, limit: usize, snapshot: Vec<ViewRow>) -> Self {
        let images = snapshot
            .iter()
            .map(|row| (row.key.clone(), row.clone()))
            .collect();
        let delivered = ranked_window(&images, limit);
        Self {
            processed_cut: snapshot.iter().map(|row| row.version).max().unwrap_or(0),
            emitted_cut: snapshot.iter().map(|row| row.version).max().unwrap_or(0),
            delivered,
            images,
            dirty: BTreeSet::new(),
            rank_dirty: false,
            first_dirty_ms: None,
            deadline_ms: None,
            period_ms,
            phase_ms,
            limit,
            max_dirty: VIEW_BATCH_MAX_CHANGED_KEYS as usize,
            pending_fence: None,
            stats: SinkStats::default(),
        }
    }

    pub fn deadline_ms(&self) -> Option<u64> {
        self.deadline_ms
    }

    pub fn observe(&mut self, event: ViewEvent, now_ms: u64) -> Result<Vec<WindowDiff>, String> {
        if event.offset != self.processed_cut + 1 {
            return Err(format!(
                "cut gap: expected {}, got {}",
                self.processed_cut + 1,
                event.offset
            ));
        }
        self.stats.observations += 1;
        if is_fence(&event) {
            self.stats.fences += 1;
            let mut out = Vec::new();
            if !self.dirty.is_empty() || self.rank_dirty {
                let saved = self.processed_cut;
                self.processed_cut = event.offset.saturating_sub(1);
                out.push(self.flush_now()?);
                self.processed_cut = saved;
            }
            self.apply_event(&event)?;
            self.processed_cut = event.offset;
            out.push(self.flush_now()?);
            self.pending_fence = Some(event);
            return Ok(out);
        }
        self.apply_event(&event)?;
        self.processed_cut = event.offset;
        self.mark_dirty(&event.key, now_ms);
        Ok(Vec::new())
    }

    pub fn maybe_flush(&mut self, now_ms: u64) -> Result<Option<WindowDiff>, String> {
        match self.deadline_ms {
            Some(deadline) if now_ms >= deadline && (self.rank_dirty || !self.dirty.is_empty()) => {
                Ok(Some(self.flush_now()?))
            }
            _ => Ok(None),
        }
    }

    fn apply_event(&mut self, event: &ViewEvent) -> Result<(), String> {
        match event.kind {
            ViewEventKind::Delete | ViewEventKind::FilterExit => {
                self.images.remove(&event.key);
                self.rank_dirty = true;
            }
            ViewEventKind::Upsert => {
                let data = event.data.clone().ok_or("upsert missing data")?;
                let previous = self.images.get(&event.key);
                if previous.is_some_and(|row| row.version >= event.version) {
                    return Err("prior-image version did not advance".into());
                }
                let rank_changed = previous
                    .map(|row| sort_key(row) != sort_key_value(&event.key, &data))
                    .unwrap_or(true);
                self.images.insert(
                    event.key.clone(),
                    ViewRow {
                        key: event.key.clone(),
                        version: event.version,
                        data,
                    },
                );
                if rank_changed {
                    self.rank_dirty = true;
                }
            }
        }
        Ok(())
    }

    fn mark_dirty(&mut self, key: &str, now_ms: u64) {
        if self.dirty.len() >= self.max_dirty && !self.dirty.contains(key) {
            self.stats.dirty_overflows += 1;
            self.rank_dirty = true;
        }
        self.dirty.insert(key.to_string());
        if self.first_dirty_ms.is_none() {
            self.first_dirty_ms = Some(now_ms);
            self.deadline_ms = Some(next_deadline(now_ms, self.period_ms, self.phase_ms));
        }
    }

    fn flush_now(&mut self) -> Result<WindowDiff, String> {
        let next = ranked_window(&self.images, self.limit);
        self.stats.projections += next.len() as u64;
        let diff = diff_windows(&self.delivered, &next, self.emitted_cut, self.processed_cut);
        self.delivered = next;
        self.emitted_cut = self.processed_cut;
        self.dirty.clear();
        self.rank_dirty = false;
        self.first_dirty_ms = None;
        self.deadline_ms = None;
        Ok(diff)
    }
}

pub fn is_fence(event: &ViewEvent) -> bool {
    match event.kind {
        ViewEventKind::Delete | ViewEventKind::FilterExit => true,
        ViewEventKind::Upsert => event
            .data
            .as_ref()
            .is_some_and(|data| body_indicates_critical(&data.to_string())),
    }
}

/// Per-stream latest-state clock. The authorized window is supplied by the
/// live query planner; this clock only decides when a dirty cut may flush.
#[derive(Clone, Debug)]
pub struct LiveLatest {
    pub period_ms: u64,
    pub phase_ms: u64,
    deadline_ms: Option<u64>,
    dirty: bool,
    pub stats: SinkStats,
}

impl LiveLatest {
    pub fn new(period_ms: u64, phase_ms: u64) -> Self {
        Self {
            period_ms,
            phase_ms,
            deadline_ms: None,
            dirty: false,
            stats: SinkStats::default(),
        }
    }

    pub fn deadline_ms(&self) -> Option<u64> {
        self.deadline_ms
    }

    pub fn dirty(&self) -> bool {
        self.dirty
    }

    pub fn observe_quote(&mut self, now_ms: u64) {
        self.stats.observations += 1;
        self.dirty = true;
        if self.deadline_ms.is_none() {
            self.deadline_ms = Some(next_deadline(now_ms, self.period_ms, self.phase_ms));
        }
    }

    pub fn observe_fence(&mut self) {
        self.stats.observations += 1;
        self.stats.fences += 1;
    }

    pub fn due(&self, now_ms: u64) -> bool {
        self.dirty && self.deadline_ms.is_some_and(|deadline| now_ms >= deadline)
    }

    pub fn mark_flushed(&mut self, rows: usize) {
        self.stats.projections += rows as u64;
        self.dirty = false;
        self.deadline_ms = None;
    }
}

pub fn phase_for(sid: &str, period_ms: u64) -> u64 {
    let period = period_ms.max(1);
    let mut hash = 0u64;
    for byte in sid.as_bytes() {
        hash = hash.wrapping_mul(16777619).wrapping_add(u64::from(*byte));
    }
    hash % period
}

pub fn requested_period(req: &Value) -> u64 {
    req.get("periodMs")
        .and_then(Value::as_u64)
        .filter(|ms| crate::desk_performance::VIEW_BATCH_PERIODS_MS.contains(ms))
        .unwrap_or(crate::desk_performance::VIEW_BATCH_DEFAULT_PERIOD_MS)
}

pub fn next_deadline(now_ms: u64, period_ms: u64, phase_ms: u64) -> u64 {
    let period = period_ms.max(1);
    let phase = phase_ms % period;
    let cycle = now_ms / period;
    let candidate = cycle * period + phase;
    if candidate > now_ms {
        candidate
    } else {
        candidate + period
    }
}

fn sort_key(row: &ViewRow) -> (i64, String) {
    sort_key_value(&row.key, &row.data)
}

fn sort_key_value(key: &str, data: &Value) -> (i64, String) {
    let bid = data
        .get("bid")
        .and_then(Value::as_str)
        .and_then(|text| text.replace('.', "").parse::<i64>().ok())
        .or_else(|| data.get("qty").and_then(Value::as_i64))
        .unwrap_or(0);
    (-bid, key.to_string())
}

fn ranked_window(images: &BTreeMap<String, ViewRow>, limit: usize) -> Vec<ViewRow> {
    let mut rows: Vec<_> = images.values().cloned().collect();
    rows.sort_by_key(sort_key);
    rows.truncate(limit);
    rows
}

pub fn diff_windows(old: &[ViewRow], new: &[ViewRow], base: u64, cut: u64) -> WindowDiff {
    let old_rank: BTreeMap<_, _> = old
        .iter()
        .enumerate()
        .map(|(rank, row)| (row.key.clone(), (rank, row)))
        .collect();
    let new_keys: BTreeSet<_> = new.iter().map(|row| row.key.clone()).collect();
    let mut removes = Vec::new();
    for row in old {
        if !new_keys.contains(&row.key) {
            removes.push((row.key.clone(), "WINDOW_EXIT".into(), cut));
        }
    }
    let mut upserts = Vec::new();
    let mut moves = Vec::new();
    for (rank, row) in new.iter().enumerate() {
        match old_rank.get(&row.key) {
            None => upserts.push((row.key.clone(), rank, row.version, row.data.clone())),
            Some((_, previous)) if previous.version != row.version || previous.data != row.data => {
                upserts.push((row.key.clone(), rank, row.version, row.data.clone()));
            }
            Some((old_rank, _)) if *old_rank != rank => moves.push((row.key.clone(), rank)),
            _ => {}
        }
    }
    WindowDiff {
        base_offset: base,
        cut,
        removes,
        upserts,
        moves,
    }
}

pub struct EncodeRequest<'a> {
    pub sid: &'a str,
    pub epoch: u32,
    pub revision: u32,
    pub topic: &'a str,
    pub generation: &'a str,
    pub first_dseq: u64,
    pub frame_limit: usize,
}

pub fn encode_group(req: &EncodeRequest<'_>, diff: &WindowDiff) -> Result<Vec<Value>, String> {
    let EncodeRequest {
        sid,
        epoch,
        revision,
        topic,
        generation,
        first_dseq,
        frame_limit,
    } = *req;
    let mut parts = vec![empty_part()];
    let push_item = |parts: &mut Vec<PartBuf>,
                     kind: ItemKind,
                     value: Value|
     -> Result<(), String> {
        let encoded = value.to_string();
        if encoded.len() > frame_limit {
            return Err("row exceeds frame limit".into());
        }
        let current = parts.last_mut().unwrap();
        if current.bytes + encoded.len() > frame_limit.saturating_sub(512) && !current.is_empty() {
            parts.push(empty_part());
        }
        let current = parts.last_mut().unwrap();
        current.bytes += encoded.len();
        match kind {
            ItemKind::Remove => current.removes.push(value),
            ItemKind::Upsert => current.upserts.push(value),
            ItemKind::Move => current.moves.push(value),
        }
        Ok(())
    };
    for (key, reason, version) in &diff.removes {
        push_item(
            &mut parts,
            ItemKind::Remove,
            json!({"key": key, "reason": reason, "version": version.to_string()}),
        )?;
    }
    for (key, rank, version, data) in &diff.upserts {
        push_item(
            &mut parts,
            ItemKind::Upsert,
            json!({"key": key, "rank": rank, "version": version.to_string(), "data": data}),
        )?;
    }
    for (key, rank) in &diff.moves {
        push_item(&mut parts, ItemKind::Move, json!([key, rank]))?;
    }
    if parts.len() as u64 > VIEW_BATCH_MAX_PARTS {
        return Err("QUERY_BUDGET_EXCEEDED".into());
    }
    let changed = diff.removes.len() + diff.upserts.len() + diff.moves.len();
    if changed as u64 > VIEW_BATCH_MAX_CHANGED_KEYS {
        return Err("QUERY_BUDGET_EXCEEDED".into());
    }
    let count = diff_count(diff);
    let parts_len = parts.len();
    let mut frames = Vec::new();
    let mut total = 0usize;
    for (index, part) in parts.into_iter().enumerate() {
        let dseq = first_dseq + index as u64;
        let frame = json!({
            "op": "QUERY_DIFF_BATCH",
            "sid": sid,
            "epoch": epoch,
            "dseq": dseq.to_string(),
            "queryRevision": revision,
            "fromRevision": revision,
            "toRevision": revision,
            "baseOffset": diff.base_offset.to_string(),
            "cut": {"topic": topic, "partition": "0", "generation": generation, "offset": diff.cut.to_string()},
            "sourceCut": [{"topic": topic, "partition": "0", "generation": generation, "offset": diff.cut.to_string()}],
            "group": first_dseq.to_string(),
            "part": index,
            "parts": parts_len,
            "count": count,
            "removes": part.removes,
            "upserts": part.upserts,
            "moves": part.moves,
        });
        let encoded = frame.to_string();
        total += encoded.len();
        if encoded.len() > frame_limit || total as u64 > VIEW_BATCH_MAX_GROUP_BYTES {
            return Err("QUERY_BUDGET_EXCEEDED".into());
        }
        frames.push(frame);
    }
    Ok(frames)
}

fn diff_count(diff: &WindowDiff) -> usize {
    // Count is the final window size: retained old keys minus removes plus upserts
    // that were not already present. Callers pass a complete next window through
    // encode after flush, so reconstruct from removes/upserts/moves is unsafe.
    // The encoder stores count separately via the delivered window length.
    let _ = diff;
    0
}

#[derive(Default)]
struct PartBuf {
    removes: Vec<Value>,
    upserts: Vec<Value>,
    moves: Vec<Value>,
    bytes: usize,
}

impl PartBuf {
    fn is_empty(&self) -> bool {
        self.removes.is_empty() && self.upserts.is_empty() && self.moves.is_empty()
    }
}

enum ItemKind {
    Remove,
    Upsert,
    Move,
}

fn empty_part() -> PartBuf {
    PartBuf::default()
}

/// Encode using the flushed window length as the authoritative count.
pub fn encode_window_group(
    req: &EncodeRequest<'_>,
    diff: &WindowDiff,
    count: usize,
) -> Result<Vec<Value>, String> {
    let mut frames = encode_group(req, diff)?;
    for frame in &mut frames {
        frame["count"] = json!(count);
    }
    Ok(frames)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(key: &str, version: u64, bid: &str) -> ViewRow {
        ViewRow {
            key: key.into(),
            version,
            data: json!({"symbol": key, "bid": bid}),
        }
    }

    fn upsert(offset: u64, key: &str, bid: &str) -> ViewEvent {
        ViewEvent {
            offset,
            key: key.into(),
            version: offset,
            kind: ViewEventKind::Upsert,
            data: Some(json!({"symbol": key, "bid": bid})),
        }
    }

    #[test]
    fn repeated_quote_emits_only_the_final_version() {
        let mut state =
            LatestState::new(250, 0, 2, vec![row("A", 1, "10.00"), row("B", 2, "9.00")]);
        state.processed_cut = 2;
        state.emitted_cut = 2;
        assert!(state
            .observe(upsert(3, "A", "10.10"), 0)
            .unwrap()
            .is_empty());
        assert!(state
            .observe(upsert(4, "A", "10.20"), 10)
            .unwrap()
            .is_empty());
        assert!(state
            .observe(upsert(5, "A", "10.30"), 20)
            .unwrap()
            .is_empty());
        assert!(state.maybe_flush(100).unwrap().is_none());
        let diff = state.maybe_flush(250).unwrap().unwrap();
        assert_eq!(diff.upserts.len(), 1);
        assert_eq!(diff.upserts[0].0, "A");
        assert_eq!(diff.upserts[0].2, 5);
        assert!(diff.upserts.iter().all(|item| item.0 != "B"));
        assert_eq!(state.delivered[1].key, "B");
        assert_eq!(state.delivered[1].version, 2);
        assert_eq!(state.stats.observations, 3);
        assert!(state.stats.projections >= 2);
    }

    #[test]
    fn fences_are_observable_and_do_not_resurrect_stale_quotes() {
        let mut state =
            LatestState::new(250, 0, 2, vec![row("A", 1, "10.00"), row("B", 2, "9.00")]);
        state.processed_cut = 2;
        state.emitted_cut = 2;
        state.observe(upsert(3, "A", "10.50"), 0).unwrap();
        let delete = ViewEvent {
            offset: 4,
            key: "A".into(),
            version: 4,
            kind: ViewEventKind::Delete,
            data: None,
        };
        let first = state.observe(delete, 5).unwrap();
        assert!(first.iter().any(|diff| {
            diff.upserts.iter().any(|item| item.0 == "A")
                || diff.removes.iter().any(|item| item.0 == "A")
        }));
        assert!(state.delivered.iter().all(|row| row.key != "A"));
        state.observe(upsert(5, "A", "10.60"), 6).unwrap();
        let terminal = ViewEvent {
            offset: 6,
            key: "A".into(),
            version: 6,
            kind: ViewEventKind::Upsert,
            data: Some(json!({"symbol": "A", "bid": "10.60", "status": "FILLED"})),
        };
        let fence = state.observe(terminal, 7).unwrap();
        assert!(fence
            .iter()
            .any(|diff| diff.upserts.iter().any(|item| item.0 == "A" && item.2 == 6)));
        assert_eq!(state.stats.fences, 2);
    }

    #[test]
    fn invisible_row_crossing_rank_backfills_the_window() {
        let mut state = LatestState::new(
            250,
            0,
            2,
            vec![
                row("A", 1, "30.00"),
                row("B", 2, "20.00"),
                row("C", 3, "10.00"),
            ],
        );
        state.processed_cut = 3;
        state.emitted_cut = 3;
        assert_eq!(
            state
                .delivered
                .iter()
                .map(|row| row.key.as_str())
                .collect::<Vec<_>>(),
            vec!["A", "B"]
        );
        state.observe(upsert(4, "C", "40.00"), 0).unwrap();
        let diff = state.maybe_flush(250).unwrap().unwrap();
        assert!(diff.upserts.iter().any(|item| item.0 == "C" && item.1 == 0));
        assert!(diff.removes.iter().any(|item| item.0 == "B"));
        assert_eq!(
            state
                .delivered
                .iter()
                .map(|row| row.key.as_str())
                .collect::<Vec<_>>(),
            vec!["C", "A"]
        );
    }

    #[test]
    fn encoder_splits_whole_rows_and_keeps_count() {
        let diff = WindowDiff {
            base_offset: 100,
            cut: 103,
            removes: vec![("A".into(), "WINDOW_EXIT".into(), 103)],
            upserts: vec![(
                "C".into(),
                1,
                103,
                json!({"symbol":"C","bid":"101.50","pad": "x".repeat(240)}),
            )],
            moves: vec![("B".into(), 0)],
        };
        let frames = encode_window_group(
            &EncodeRequest {
                sid: "market",
                epoch: 3,
                revision: 4,
                topic: "book0",
                generation: "g1",
                first_dseq: 9,
                frame_limit: 700,
            },
            &diff,
            2,
        )
        .unwrap();
        assert!(frames.len() >= 2);
        assert_eq!(frames[0]["part"], 0);
        assert_eq!(frames[0]["group"], "9");
        assert_eq!(frames.last().unwrap()["count"], 2);
        let mut dseq = 9;
        for frame in &frames {
            assert_eq!(frame["dseq"], dseq.to_string());
            dseq += 1;
        }
    }

    #[test]
    fn deadline_does_not_slide_with_later_ticks() {
        let first = next_deadline(10, 250, 0);
        let later = next_deadline(10, 250, 0);
        assert_eq!(first, later);
        assert_eq!(first, 250);
        let mut state = LatestState::new(250, 0, 2, vec![row("A", 1, "10.00")]);
        state.processed_cut = 1;
        state.emitted_cut = 1;
        state.observe(upsert(2, "A", "10.10"), 10).unwrap();
        let deadline = state.deadline_ms().unwrap();
        state.observe(upsert(3, "A", "10.20"), 40).unwrap();
        assert_eq!(state.deadline_ms(), Some(deadline));
    }
}
