use std::collections::BTreeMap;

use serde_json::{json, Value};
use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Row {
    pub key: String,
    pub version: u64,
    pub data: Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Removal {
    FilterExit,
    WindowExit,
    Delete,
    Expire,
    Evict,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Progress {
    pub seen_dseq: u64,
    pub delivered_dseq: u64,
    pub applied_offset: Option<u64>,
    pub confirmed_cut: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResumePlan {
    pub generation: String,
    pub bookmark: Value,
}

#[derive(Debug, Clone, Error, PartialEq, Eq)]
pub enum ReaderError {
    #[error("unsupported partition profile {0:?}")]
    UnsupportedPartitions(Vec<u64>),
    #[error("snapshot is incomplete")]
    IncompleteSnapshot,
    #[error("snapshot cut does not match")]
    CutMismatch,
    #[error("snapshot count does not match staged rows")]
    CountMismatch,
    #[error("delivery sequence gap")]
    DseqGap,
    #[error("topic generation changed")]
    GenerationChanged,
    #[error("cursor expired")]
    ExpiredCursor,
    #[error("leader history is shorter than the saved cut")]
    DivergentLeader,
    #[error("resume must not fall back to NOW")]
    ImplicitNow,
    #[error("unknown removal reason {0}")]
    UnknownRemoval(String),
    #[error("reader credits exhausted")]
    CreditExhausted,
    #[error("subscription revoked")]
    Revoked,
    #[error("frame is not valid for the current reader state")]
    BadFrame,
}

#[derive(Debug, Clone)]
struct Staging {
    revision: u64,
    cut: u64,
    rows: BTreeMap<String, Row>,
}

#[derive(Debug, Clone)]
pub struct Reader {
    sid: String,
    epoch: Option<u64>,
    generation: Option<String>,
    expected_generation: Option<String>,
    active_revision: Option<u64>,
    next_revision: u64,
    active: BTreeMap<String, Row>,
    view: BTreeMap<String, Row>,
    staging: Option<Staging>,
    replaying: bool,
    replay_from: Option<u64>,
    progress: Progress,
    credits: u32,
    blocked: Option<ReaderError>,
}

impl Reader {
    pub fn new(sid: impl Into<String>) -> Self {
        Self {
            sid: sid.into(),
            epoch: None,
            generation: None,
            expected_generation: None,
            active_revision: None,
            next_revision: 1,
            active: BTreeMap::new(),
            view: BTreeMap::new(),
            staging: None,
            replaying: false,
            replay_from: None,
            progress: Progress {
                seen_dseq: 0,
                delivered_dseq: 0,
                applied_offset: None,
                confirmed_cut: None,
            },
            credits: 64,
            blocked: None,
        }
    }

    pub fn expect_generation(&mut self, generation: impl Into<String>) {
        self.expected_generation = Some(generation.into());
    }

    pub fn restore_revision(&mut self, revision: u64, cut: u64, rows: BTreeMap<String, Row>) {
        self.active = rows.clone();
        self.view = rows;
        self.active_revision = Some(revision);
        self.next_revision = revision + 1;
        self.progress.applied_offset = Some(cut);
        self.progress.confirmed_cut = Some(cut);
    }

    pub fn grant_credits(&mut self, credits: u32) {
        self.credits = self.credits.saturating_add(credits);
    }

    pub fn progress(&self) -> &Progress {
        &self.progress
    }

    pub fn active_revision(&self) -> Option<u64> {
        self.active_revision
    }

    pub fn visible(&self) -> &BTreeMap<String, Row> {
        &self.active
    }

    pub fn view(&self) -> &BTreeMap<String, Row> {
        &self.view
    }

    pub fn staging_len(&self) -> usize {
        self.staging
            .as_ref()
            .map(|stage| stage.rows.len())
            .unwrap_or(0)
    }

    pub fn interrupt(&mut self) {
        self.staging = None;
        self.replaying = false;
    }

    pub fn confirm_sink(&mut self, cut: u64) -> Result<(), ReaderError> {
        if self.active_revision.is_none() {
            return Err(ReaderError::IncompleteSnapshot);
        }
        if self.blocked.is_some()
            || self.staging.is_some()
            || self
                .progress
                .applied_offset
                .is_none_or(|applied| cut > applied)
        {
            return Err(ReaderError::IncompleteSnapshot);
        }
        match self.progress.confirmed_cut {
            Some(previous) if cut < previous => Err(ReaderError::BadFrame),
            _ => {
                self.progress.confirmed_cut = Some(cut);
                Ok(())
            }
        }
    }

    pub fn reconnect_cut(&self) -> Result<u64, ReaderError> {
        self.progress
            .confirmed_cut
            .ok_or(ReaderError::IncompleteSnapshot)
    }

    pub fn apply(&mut self, frame: &Value) -> Result<(), ReaderError> {
        if let Some(error) = self.blocked.clone() {
            return Err(error);
        }
        if self.credits == 0 {
            return Err(ReaderError::CreditExhausted);
        }
        self.credits -= 1;
        self.progress.delivered_dseq = self.progress.delivered_dseq.saturating_add(1);
        let result = self.apply_inner(frame);
        if let Err(error) = &result {
            if matches!(
                error,
                ReaderError::GenerationChanged
                    | ReaderError::ExpiredCursor
                    | ReaderError::DivergentLeader
                    | ReaderError::Revoked
                    | ReaderError::UnknownRemoval(_)
                    | ReaderError::UnsupportedPartitions(_)
            ) {
                self.blocked = Some(error.clone());
            }
        }
        result
    }

    fn apply_inner(&mut self, frame: &Value) -> Result<(), ReaderError> {
        let op = frame.get("op").and_then(Value::as_str).unwrap_or("");
        match op {
            "ACCEPTED" => self.on_accepted(frame),
            "SNAPSHOT_BEGIN" => self.on_snapshot_begin(frame),
            "ROWS" => self.on_rows(frame),
            "SNAPSHOT_END" => self.on_snapshot_end(frame),
            "REPLAY_BEGIN" => self.on_replay_begin(frame),
            "REPLAY_END" => self.on_replay_end(frame),
            "UPSERT" => self.on_upsert(frame),
            "REMOVE" => self.on_remove(frame),
            "ERROR" => self.on_error(frame),
            "END" => {
                self.blocked = Some(ReaderError::Revoked);
                Err(ReaderError::Revoked)
            }
            _ => Err(ReaderError::BadFrame),
        }
    }

    fn on_accepted(&mut self, frame: &Value) -> Result<(), ReaderError> {
        let partitions = partition_list(frame.get("partitions"))?;
        if partitions != [0] {
            return Err(ReaderError::UnsupportedPartitions(partitions));
        }
        let generation = frame
            .get("generation")
            .and_then(Value::as_str)
            .ok_or(ReaderError::BadFrame)?
            .to_string();
        self.interrupt();
        if self
            .generation
            .as_ref()
            .is_some_and(|previous| previous != &generation)
        {
            return Err(ReaderError::GenerationChanged);
        }
        if let Some(expected) = &self.expected_generation {
            if expected != &generation {
                return Err(ReaderError::GenerationChanged);
            }
        }
        self.sid = frame
            .get("sid")
            .and_then(Value::as_str)
            .unwrap_or(&self.sid)
            .to_string();
        self.epoch = frame.get("epoch").and_then(Value::as_u64);
        self.generation = Some(generation);
        Ok(())
    }

    fn on_snapshot_begin(&mut self, frame: &Value) -> Result<(), ReaderError> {
        self.check_sid_epoch(frame)?;
        self.note_dseq(frame)?;
        let cut = cut_offset(frame.get("cut"))?;
        self.staging = Some(Staging {
            revision: self.next_revision,
            cut,
            rows: BTreeMap::new(),
        });
        Ok(())
    }

    fn on_rows(&mut self, frame: &Value) -> Result<(), ReaderError> {
        self.check_sid_epoch(frame)?;
        self.note_dseq(frame)?;
        let staging = self
            .staging
            .as_mut()
            .ok_or(ReaderError::IncompleteSnapshot)?;
        let rows = frame
            .get("rows")
            .and_then(Value::as_array)
            .ok_or(ReaderError::BadFrame)?;
        for row in rows {
            let parsed = parse_row(row)?;
            staging.rows.insert(parsed.key.clone(), parsed);
        }
        Ok(())
    }

    fn on_snapshot_end(&mut self, frame: &Value) -> Result<(), ReaderError> {
        self.check_sid_epoch(frame)?;
        self.note_dseq(frame)?;
        let staging = self.staging.take().ok_or(ReaderError::IncompleteSnapshot)?;
        let cut = cut_offset(frame.get("cut"))?;
        if cut != staging.cut {
            return Err(ReaderError::CutMismatch);
        }
        let count = decimal_field(frame, "count")?;
        if count != staging.rows.len() as u64 {
            return Err(ReaderError::CountMismatch);
        }
        self.active = staging.rows.clone();
        self.view = staging.rows;
        self.active_revision = Some(staging.revision);
        self.next_revision = staging.revision + 1;
        self.progress.applied_offset = Some(cut);
        Ok(())
    }

    fn on_replay_begin(&mut self, frame: &Value) -> Result<(), ReaderError> {
        self.check_sid_epoch(frame)?;
        self.note_dseq(frame)?;
        let from = cut_offset(frame.get("from"))?;
        if let Some(saved) = self.progress.confirmed_cut {
            if from != saved {
                return Err(ReaderError::DivergentLeader);
            }
        }
        self.replaying = true;
        self.replay_from = Some(from);
        Ok(())
    }

    fn on_replay_end(&mut self, frame: &Value) -> Result<(), ReaderError> {
        self.check_sid_epoch(frame)?;
        self.note_dseq(frame)?;
        if !self.replaying {
            return Err(ReaderError::BadFrame);
        }
        let through = cut_offset(frame.get("through"))?;
        self.replaying = false;
        self.progress.applied_offset = Some(through);
        Ok(())
    }

    fn on_upsert(&mut self, frame: &Value) -> Result<(), ReaderError> {
        self.check_sid_epoch(frame)?;
        self.note_dseq(frame)?;
        if self.staging.is_some() {
            return Err(ReaderError::IncompleteSnapshot);
        }
        if self.active_revision.is_none() && !self.replaying {
            return Err(ReaderError::IncompleteSnapshot);
        }
        let row = parse_row(frame)?;
        let offset = decimal_field(frame, "offset")?;
        self.active.insert(row.key.clone(), row.clone());
        self.view.insert(row.key.clone(), row);
        self.progress.applied_offset = Some(offset);
        Ok(())
    }

    fn on_remove(&mut self, frame: &Value) -> Result<(), ReaderError> {
        self.check_sid_epoch(frame)?;
        self.note_dseq(frame)?;
        if self.active_revision.is_none() && !self.replaying {
            return Err(ReaderError::IncompleteSnapshot);
        }
        let key = frame
            .get("key")
            .and_then(Value::as_str)
            .ok_or(ReaderError::BadFrame)?;
        let reason = classify_removal(frame.get("reason").and_then(Value::as_str).unwrap_or(""))?;
        let offset = decimal_field(frame, "offset")?;
        self.view.remove(key);
        match reason {
            Removal::FilterExit | Removal::WindowExit => {}
            Removal::Delete | Removal::Expire | Removal::Evict => {
                self.active.remove(key);
            }
        }
        self.progress.applied_offset = Some(offset);
        Ok(())
    }

    fn on_error(&mut self, frame: &Value) -> Result<(), ReaderError> {
        match frame.get("code").and_then(Value::as_str) {
            Some("CURSOR_EXPIRED") => Err(ReaderError::ExpiredCursor),
            Some("GENERATION_CHANGED") => Err(ReaderError::GenerationChanged),
            Some("NOT_SERVING") => Err(ReaderError::DivergentLeader),
            _ => Err(ReaderError::BadFrame),
        }
    }

    fn check_sid_epoch(&self, frame: &Value) -> Result<(), ReaderError> {
        if let Some(sid) = frame.get("sid").and_then(Value::as_str) {
            if sid != self.sid {
                return Err(ReaderError::BadFrame);
            }
        }
        if let (Some(expected), Some(epoch)) =
            (self.epoch, frame.get("epoch").and_then(Value::as_u64))
        {
            if epoch != expected {
                return Err(ReaderError::BadFrame);
            }
        }
        Ok(())
    }

    fn note_dseq(&mut self, frame: &Value) -> Result<(), ReaderError> {
        let dseq = decimal_field(frame, "dseq")?;
        if dseq != self.progress.seen_dseq + 1 {
            return Err(ReaderError::DseqGap);
        }
        self.progress.seen_dseq = dseq;
        Ok(())
    }
}

pub fn subscribe_snapshot(rid: &str, sid: &str, topic: &str) -> Value {
    json!({
        "op": "SUBSCRIBE",
        "rid": rid,
        "sid": sid,
        "topic": topic,
        "mode": "snapshot_live",
        "slowClient": "disconnect"
    })
}

pub fn plan_resume(
    saved_generation: &str,
    saved_cut: u64,
    welcome_generation: &str,
    leader_head: Option<u64>,
    cursor_expired: bool,
    requested_bookmark: Option<&str>,
) -> Result<ResumePlan, ReaderError> {
    if requested_bookmark == Some("NOW") {
        return Err(ReaderError::ImplicitNow);
    }
    if cursor_expired {
        return Err(ReaderError::ExpiredCursor);
    }
    if saved_generation != welcome_generation {
        return Err(ReaderError::GenerationChanged);
    }
    if let Some(head) = leader_head {
        if head < saved_cut {
            return Err(ReaderError::DivergentLeader);
        }
    }
    Ok(ResumePlan {
        generation: saved_generation.to_string(),
        bookmark: json!({ "0": saved_cut.to_string() }),
    })
}

pub fn classify_removal(reason: &str) -> Result<Removal, ReaderError> {
    match reason {
        "FILTER_EXIT" => Ok(Removal::FilterExit),
        "WINDOW_EXIT" => Ok(Removal::WindowExit),
        "DELETE" => Ok(Removal::Delete),
        "EXPIRE" => Ok(Removal::Expire),
        "EVICT" => Ok(Removal::Evict),
        other => Err(ReaderError::UnknownRemoval(other.to_string())),
    }
}

fn partition_list(value: Option<&Value>) -> Result<Vec<u64>, ReaderError> {
    let items = value
        .and_then(Value::as_array)
        .ok_or(ReaderError::BadFrame)?;
    items
        .iter()
        .map(|item| item.as_u64().ok_or(ReaderError::BadFrame))
        .collect()
}

fn cut_offset(value: Option<&Value>) -> Result<u64, ReaderError> {
    let cut = value.ok_or(ReaderError::BadFrame)?;
    if let Some(map) = cut.as_object() {
        if map.len() != 1 || !map.contains_key("0") {
            return Err(ReaderError::UnsupportedPartitions(
                map.keys().filter_map(|key| key.parse().ok()).collect(),
            ));
        }
        return decimal_value(map.get("0").unwrap());
    }
    decimal_value(cut)
}

fn parse_row(value: &Value) -> Result<Row, ReaderError> {
    Ok(Row {
        key: value
            .get("key")
            .and_then(Value::as_str)
            .ok_or(ReaderError::BadFrame)?
            .to_string(),
        version: decimal_field(value, "version")?,
        data: value.get("data").cloned().unwrap_or(Value::Null),
    })
}

fn decimal_field(frame: &Value, name: &str) -> Result<u64, ReaderError> {
    decimal_value(frame.get(name).ok_or(ReaderError::BadFrame)?)
}

fn decimal_value(value: &Value) -> Result<u64, ReaderError> {
    if let Some(text) = value.as_str() {
        return text.parse().map_err(|_| ReaderError::BadFrame);
    }
    value.as_u64().ok_or(ReaderError::BadFrame)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn accepted() -> Value {
        json!({
            "op": "ACCEPTED",
            "sid": "orders",
            "epoch": 1,
            "generation": "g1",
            "partitions": [0]
        })
    }

    fn begin(cut: &str) -> Value {
        json!({"op":"SNAPSHOT_BEGIN","sid":"orders","epoch":1,"dseq":"1","cut":{"0": cut}})
    }

    fn rows(dseq: &str, keys: &[(&str, &str)]) -> Value {
        let rows: Vec<Value> = keys
            .iter()
            .map(|(key, version)| json!({"key": key, "version": version, "data": {"id": key}}))
            .collect();
        json!({"op":"ROWS","sid":"orders","epoch":1,"dseq": dseq, "rows": rows})
    }

    fn end(dseq: &str, cut: &str, count: &str) -> Value {
        json!({"op":"SNAPSHOT_END","sid":"orders","epoch":1,"dseq": dseq, "cut":{"0": cut}, "count": count})
    }

    fn feed(reader: &mut Reader, frames: &[Value]) {
        for frame in frames {
            reader.apply(frame).unwrap();
        }
    }

    #[test]
    fn interrupt_every_snapshot_boundary_keeps_prior_revision() {
        let complete = [
            accepted(),
            begin("2"),
            rows("2", &[("a", "1")]),
            rows("3", &[("b", "2")]),
            end("4", "2", "2"),
        ];
        for stop in 0..complete.len() {
            let mut reader = Reader::new("orders");
            reader.grant_credits(16);
            for frame in complete.iter().take(stop) {
                reader.apply(frame).unwrap();
            }
            reader.interrupt();
            assert!(
                reader.visible().is_empty(),
                "partial snapshot became visible at boundary {stop}"
            );
            assert!(reader.active_revision().is_none());
        }

        let mut reader = Reader::new("orders");
        reader.grant_credits(16);
        feed(&mut reader, &complete);
        assert_eq!(reader.visible().len(), 2);
        assert_eq!(reader.active_revision(), Some(1));
    }

    #[test]
    fn zero_row_snapshot_activates_only_at_end() {
        let mut reader = Reader::new("orders");
        reader.grant_credits(8);
        feed(&mut reader, &[accepted(), begin("0")]);
        assert!(reader.visible().is_empty());
        reader.apply(&end("2", "0", "0")).unwrap();
        assert!(reader.visible().is_empty());
        assert_eq!(reader.active_revision(), Some(1));
        reader.confirm_sink(0).unwrap();
        assert_eq!(reader.reconnect_cut().unwrap(), 0);
    }

    #[test]
    fn tail_and_replay_match_full_reconstruction() {
        let snapshot = [
            accepted(),
            begin("1"),
            rows("2", &[("a", "1")]),
            end("3", "1", "1"),
        ];
        let tail = json!({
            "op":"UPSERT","sid":"orders","epoch":1,"dseq":"4","p":0,
            "offset":"2","key":"a","version":"2","data":{"id":"a","qty":2}
        });

        let mut live = Reader::new("orders");
        live.grant_credits(16);
        feed(&mut live, &snapshot);
        live.apply(&tail).unwrap();

        let mut replay = Reader::new("orders");
        replay.grant_credits(16);
        let mut saved = BTreeMap::new();
        saved.insert(
            "a".into(),
            Row {
                key: "a".into(),
                version: 1,
                data: json!({"id":"a"}),
            },
        );
        replay.restore_revision(1, 1, saved);
        feed(
            &mut replay,
            &[
                accepted(),
                json!({"op":"REPLAY_BEGIN","sid":"orders","epoch":1,"dseq":"1","from":{"0":"1"},"through":{"0":"2"}}),
                json!({
                    "op":"UPSERT","sid":"orders","epoch":1,"dseq":"2","p":0,
                    "offset":"2","key":"a","version":"2","data":{"id":"a","qty":2}
                }),
                json!({"op":"REPLAY_END","sid":"orders","epoch":1,"dseq":"3","through":{"0":"2"}}),
            ],
        );

        assert_eq!(live.visible()["a"].data["qty"], 2);
        assert_eq!(replay.visible(), live.visible());
    }

    #[test]
    fn filter_exit_keeps_global_row() {
        let mut reader = Reader::new("orders");
        reader.grant_credits(16);
        feed(
            &mut reader,
            &[
                accepted(),
                begin("1"),
                rows("2", &[("a", "1")]),
                end("3", "1", "1"),
            ],
        );
        reader
            .apply(&json!({
                "op":"REMOVE","sid":"orders","epoch":1,"dseq":"4","p":0,
                "offset":"2","key":"a","reason":"FILTER_EXIT"
            }))
            .unwrap();
        assert!(reader.view().is_empty());
        assert!(reader.visible().contains_key("a"));
    }

    #[test]
    fn expired_generation_and_short_history_never_resume_at_now() {
        assert_eq!(
            plan_resume("g1", 4, "g1", Some(4), true, None),
            Err(ReaderError::ExpiredCursor)
        );
        assert_eq!(
            plan_resume("g1", 4, "g2", Some(9), false, None),
            Err(ReaderError::GenerationChanged)
        );
        assert_eq!(
            plan_resume("g1", 4, "g1", Some(2), false, None),
            Err(ReaderError::DivergentLeader)
        );
        assert_eq!(
            plan_resume("g1", 4, "g1", Some(4), false, Some("NOW")),
            Err(ReaderError::ImplicitNow)
        );
        let plan = plan_resume("g1", 4, "g1", Some(9), false, None).unwrap();
        assert_eq!(plan.bookmark, json!({"0": "4"}));
    }

    #[test]
    fn unsupported_partitions_fail_before_serving() {
        let mut reader = Reader::new("orders");
        reader.grant_credits(4);
        let err = reader
            .apply(&json!({
                "op":"ACCEPTED","sid":"orders","epoch":1,"generation":"g1","partitions":[0,1]
            }))
            .unwrap_err();
        assert_eq!(err, ReaderError::UnsupportedPartitions(vec![0, 1]));
        assert!(reader.visible().is_empty());
    }

    #[test]
    fn unknown_removal_blocks_destructive_action() {
        let mut reader = Reader::new("orders");
        reader.grant_credits(16);
        feed(
            &mut reader,
            &[
                accepted(),
                begin("1"),
                rows("2", &[("a", "1")]),
                end("3", "1", "1"),
            ],
        );
        let err = reader
            .apply(&json!({
                "op":"REMOVE","sid":"orders","epoch":1,"dseq":"4","p":0,
                "offset":"2","key":"a","reason":"MYSTERY"
            }))
            .unwrap_err();
        assert_eq!(err, ReaderError::UnknownRemoval("MYSTERY".into()));
        assert!(reader.visible().contains_key("a"));
    }

    #[test]
    fn seen_delivered_and_confirmed_are_distinct() {
        let mut reader = Reader::new("orders");
        reader.grant_credits(8);
        feed(
            &mut reader,
            &[
                accepted(),
                begin("1"),
                rows("2", &[("a", "1")]),
                end("3", "1", "1"),
            ],
        );
        assert_eq!(reader.progress().seen_dseq, 3);
        assert!(reader.progress().delivered_dseq >= 3);
        assert_eq!(reader.progress().applied_offset, Some(1));
        assert!(reader.progress().confirmed_cut.is_none());
        reader.confirm_sink(1).unwrap();
        assert_eq!(reader.reconnect_cut().unwrap(), 1);
    }
}
