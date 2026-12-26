//! Opt-in end-to-end stage timestamps for sampled publishes that match a subscription.
//!
//! Disabled by default (single atomic load on the hot path). Enable with `VOLTS_STAGE_TRACE=on`
//! or `VOLTS_STAGE_TRACE_SAMPLE_EVERY=<N>`.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::Instant;

use serde::Serialize;
use serde_json::{json, Value};
use volts_instrument::LatencyHistogram;

/// Milestones along one matched message (monotonic once enforced in [`TraceRecord::touch`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MatchedStage {
    PublisherIngress,
    CommitLaneQueueWait,
    TopicLockAcquisition,
    WalAppendSync,
    FanOutEnqueue,
    SessionWsFlush,
}

impl MatchedStage {
    pub const ALL: [Self; 6] = [
        Self::PublisherIngress,
        Self::CommitLaneQueueWait,
        Self::TopicLockAcquisition,
        Self::WalAppendSync,
        Self::FanOutEnqueue,
        Self::SessionWsFlush,
    ];
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mark {
    PublisherIngress = 0,
    CommitLaneEnqueued,
    CommitLaneDequeued,
    TopicLockHeld,
    WalComplete,
    FanOutEnqueued,
    SessionWsFlush,
}

impl Mark {
    const fn index(self) -> usize {
        self as usize
    }
}

#[derive(Debug)]
struct TraceRecord {
    topic: String,
    marks: [Option<Instant>; Mark::SessionWsFlush as usize + 1],
    offset: Option<u64>,
    fan_out_enqueued: bool,
}

impl TraceRecord {
    fn new(topic: String) -> Self {
        let mut marks = [None; Mark::SessionWsFlush as usize + 1];
        marks[Mark::PublisherIngress.index()] = Some(Instant::now());
        Self {
            topic,
            marks,
            offset: None,
            fan_out_enqueued: false,
        }
    }

    fn touch(&mut self, mark: Mark) {
        let idx = mark.index();
        let now = Instant::now();
        let floor = self.marks[..idx]
            .iter()
            .filter_map(|t| *t)
            .max()
            .unwrap_or(now);
        let stamped = if now >= floor { now } else { floor };
        self.marks[idx] = Some(stamped);
    }

    fn stage_durations_ns(&self) -> Option<Vec<(MatchedStage, u64)>> {
        let span = |stage: MatchedStage, start: Mark, end: Mark| -> Option<(MatchedStage, u64)> {
            let ns = self.marks[end.index()]?
                .saturating_duration_since(self.marks[start.index()]?)
                .as_nanos() as u64;
            Some((stage, ns))
        };
        let out = [
            span(
                MatchedStage::PublisherIngress,
                Mark::PublisherIngress,
                Mark::CommitLaneEnqueued,
            ),
            span(
                MatchedStage::CommitLaneQueueWait,
                Mark::CommitLaneEnqueued,
                Mark::CommitLaneDequeued,
            ),
            span(
                MatchedStage::TopicLockAcquisition,
                Mark::CommitLaneDequeued,
                Mark::TopicLockHeld,
            ),
            span(
                MatchedStage::WalAppendSync,
                Mark::TopicLockHeld,
                Mark::WalComplete,
            ),
            span(
                MatchedStage::FanOutEnqueue,
                Mark::WalComplete,
                Mark::FanOutEnqueued,
            ),
            span(
                MatchedStage::SessionWsFlush,
                Mark::FanOutEnqueued,
                Mark::SessionWsFlush,
            ),
        ];
        if out.iter().any(|e| e.is_none()) {
            return None;
        }
        Some(out.into_iter().flatten().collect())
    }

    fn complete(&self) -> bool {
        self.marks[Mark::SessionWsFlush.index()].is_some()
    }
}

#[derive(Debug)]
struct StageHistograms {
    samples: [Vec<u64>; MatchedStage::ALL.len()],
    worst_stage: MatchedStage,
    worst_ns: u64,
}

impl Default for StageHistograms {
    fn default() -> Self {
        Self {
            samples: std::array::from_fn(|_| Vec::new()),
            worst_stage: MatchedStage::PublisherIngress,
            worst_ns: 0,
        }
    }
}

impl StageHistograms {
    fn record_trace(&mut self, durations: &[(MatchedStage, u64)]) {
        for &(stage, ns) in durations {
            let idx = stage_index(stage);
            self.samples[idx].push(ns);
            if ns >= self.worst_ns {
                self.worst_ns = ns;
                self.worst_stage = stage;
            }
        }
    }
}

fn stage_index(stage: MatchedStage) -> usize {
    match stage {
        MatchedStage::PublisherIngress => 0,
        MatchedStage::CommitLaneQueueWait => 1,
        MatchedStage::TopicLockAcquisition => 2,
        MatchedStage::WalAppendSync => 3,
        MatchedStage::FanOutEnqueue => 4,
        MatchedStage::SessionWsFlush => 5,
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StageSummary {
    pub stage: MatchedStage,
    pub latency: LatencyHistogram,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MatchedStageTraceSummary {
    pub traces_completed: u64,
    pub per_stage: Vec<StageSummary>,
    pub worst_outlier_stage: MatchedStage,
    pub worst_outlier_ns: u64,
}

#[derive(Debug)]
pub struct StageTraceHub {
    sample_every: u64,
    recording_enabled: bool,
    counter: AtomicU64,
    active_by_rid: Mutex<HashMap<String, TraceRecord>>,
    active_by_offset: Mutex<HashMap<(String, u64), TraceRecord>>,
    aggregate: Mutex<StageHistograms>,
}

static GLOBAL: OnceLock<std::sync::Arc<StageTraceHub>> = OnceLock::new();

fn global() -> Option<&'static StageTraceHub> {
    GLOBAL.get().map(std::sync::Arc::as_ref)
}

#[inline]
pub(crate) fn recording_global() -> Option<&'static StageTraceHub> {
    global().filter(|hub| hub.enabled())
}

impl Default for StageTraceHub {
    fn default() -> Self {
        Self::from_env()
    }
}

impl StageTraceHub {
    /// `VOLTS_STAGE_TRACE=on` or `VOLTS_STAGE_TRACE_SAMPLE_EVERY` (0 = off).
    pub fn from_env() -> Self {
        let every = std::env::var("VOLTS_STAGE_TRACE_SAMPLE_EVERY")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .or_else(|| {
                match std::env::var("VOLTS_STAGE_TRACE")
                    .ok()
                    .as_deref()
                    .map(str::trim)
                {
                    None | Some("") => None,
                    Some("0") | Some("false") | Some("FALSE") | Some("off") | Some("OFF") => {
                        Some(0)
                    }
                    Some(_) => Some(1),
                }
            })
            .unwrap_or(0);
        Self::with_sample_every(every)
    }

    pub fn with_sample_every(sample_every: u64) -> Self {
        let recording_enabled = sample_every > 0;
        Self {
            sample_every,
            recording_enabled,
            counter: AtomicU64::new(0),
            active_by_rid: Mutex::new(HashMap::new()),
            active_by_offset: Mutex::new(HashMap::new()),
            aggregate: Mutex::new(StageHistograms::default()),
        }
    }

    pub fn bind_recording_gate(&self) {
        // Kept for symmetry with publish-pipeline setup; hooks read `recording_enabled` on the hub.
    }

    pub fn enabled(&self) -> bool {
        self.recording_enabled
    }

    pub fn should_sample(&self) -> bool {
        if self.sample_every == 0 {
            return false;
        }
        let n = self.counter.fetch_add(1, Ordering::Relaxed);
        n % self.sample_every == 0
    }

    fn finalize(&self, record: TraceRecord) {
        let Some(durations) = record.stage_durations_ns() else {
            return;
        };
        let mut agg = self.aggregate.lock().unwrap_or_else(|e| e.into_inner());
        agg.record_trace(&durations);
    }

    pub fn summary(&self) -> MatchedStageTraceSummary {
        let mut agg = self.aggregate.lock().unwrap_or_else(|e| e.into_inner());
        let mut per_stage = Vec::with_capacity(MatchedStage::ALL.len());
        let mut completed = 0u64;
        for stage in MatchedStage::ALL {
            let idx = stage_index(stage);
            let mut ns = std::mem::take(&mut agg.samples[idx]);
            completed = completed.max(ns.len() as u64);
            let latency = LatencyHistogram::from_samples(std::mem::take(&mut ns));
            per_stage.push(StageSummary { stage, latency });
        }
        MatchedStageTraceSummary {
            traces_completed: completed,
            per_stage,
            worst_outlier_stage: agg.worst_stage,
            worst_outlier_ns: agg.worst_ns,
        }
    }

    pub fn summary_json(&self) -> Value {
        serde_json::to_value(self.summary()).unwrap_or(json!({}))
    }

    pub fn log_summary(&self) {
        if !self.recording_enabled {
            return;
        }
        let s = self.summary();
        if s.traces_completed == 0 {
            info_empty();
            return;
        }
        tracing::info!(
            traces = s.traces_completed,
            worst_stage = ?s.worst_outlier_stage,
            worst_ns = s.worst_outlier_ns,
            "matched stage trace summary"
        );
        for entry in &s.per_stage {
            let h = &entry.latency;
            tracing::info!(
                stage = ?entry.stage,
                samples = h.samples,
                p50_us = h.p50_ns / 1_000,
                p99_us = h.p99_ns / 1_000,
                p999_us = h.p999_ns / 1_000,
                max_us = h.max_ns / 1_000,
                "matched stage latency"
            );
        }
    }
}

fn info_empty() {
    tracing::info!("matched stage trace enabled but no completed traces recorded");
}

/// Register the broker hub for admin/benchmark helpers (call once at startup).
pub fn register_global(hub: std::sync::Arc<StageTraceHub>) {
    hub.bind_recording_gate();
    let _ = GLOBAL.set(hub);
}

/// Begin tracing when this publish is sampled.
#[inline]
pub fn try_begin_publish(hub: &StageTraceHub, rid: &str, topic: &str) -> bool {
    if !hub.recording_enabled || !hub.should_sample() {
        return false;
    }
    let mut active = hub.active_by_rid.lock().unwrap_or_else(|e| e.into_inner());
    active.insert(rid.to_string(), TraceRecord::new(topic.to_string()));
    true
}

#[inline]
pub fn mark_lane_enqueued(hub: &StageTraceHub, rid: &str) {
    if !hub.recording_enabled {
        return;
    }
    let mut active = hub.active_by_rid.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(t) = active.get_mut(rid) {
        t.touch(Mark::CommitLaneEnqueued);
    }
}

#[inline]
pub fn mark_lane_dequeued(hub: &StageTraceHub, rids: &[&str]) {
    if !hub.recording_enabled {
        return;
    }
    let mut active = hub.active_by_rid.lock().unwrap_or_else(|e| e.into_inner());
    for rid in rids {
        if let Some(t) = active.get_mut(*rid) {
            t.touch(Mark::CommitLaneDequeued);
        }
    }
}

#[inline]
pub fn mark_topic_lock_held(hub: &StageTraceHub, rids: &[&str]) {
    if !hub.recording_enabled {
        return;
    }
    let mut active = hub.active_by_rid.lock().unwrap_or_else(|e| e.into_inner());
    for rid in rids {
        if let Some(t) = active.get_mut(*rid) {
            t.touch(Mark::TopicLockHeld);
        }
    }
}

#[inline]
pub fn mark_wal_complete(hub: &StageTraceHub, rids: &[&str]) {
    if !hub.recording_enabled {
        return;
    }
    let mut active = hub.active_by_rid.lock().unwrap_or_else(|e| e.into_inner());
    for rid in rids {
        if let Some(t) = active.get_mut(*rid) {
            t.touch(Mark::WalComplete);
        }
    }
}

#[inline]
pub fn bind_committed_offset(hub: &StageTraceHub, rid: &str, offset: u64) {
    if !hub.recording_enabled {
        return;
    }
    let mut active = hub.active_by_rid.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(t) = active.get_mut(rid) {
        t.offset = Some(offset);
    }
}

#[inline]
pub fn note_fan_out_enqueued(hub: &StageTraceHub, topic: &str, offset: u64, enqueued: bool) {
    if !hub.recording_enabled || !enqueued {
        return;
    }
    let mut active = hub.active_by_rid.lock().unwrap_or_else(|e| e.into_inner());
    for t in active.values_mut() {
        if t.topic != topic {
            continue;
        }
        if t.offset.is_none() {
            t.offset = Some(offset);
        }
        if t.offset == Some(offset) && enqueued {
            t.fan_out_enqueued = true;
            t.touch(Mark::FanOutEnqueued);
        }
    }
    let key = (topic.to_string(), offset);
    let mut pending = hub
        .active_by_offset
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if let Some(t) = pending.get_mut(&key) {
        t.touch(Mark::FanOutEnqueued);
    }
}

/// After the commit lane returns: move matched traces to await the session flush.
#[inline]
pub fn finish_publish_commit(hub: &StageTraceHub, rid: &str, topic: &str, offset: u64) {
    if !hub.recording_enabled {
        return;
    }
    let mut active = hub.active_by_rid.lock().unwrap_or_else(|e| e.into_inner());
    let Some(mut record) = active.remove(rid) else {
        return;
    };
    record.offset = Some(offset);
    if !record.fan_out_enqueued {
        return;
    }
    hub.active_by_offset
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert((topic.to_string(), offset), record);
}

#[inline]
pub fn note_session_ws_flush(hub: &StageTraceHub, offsets: &[u64]) {
    if !hub.recording_enabled || offsets.is_empty() {
        return;
    }
    let mut pending = hub
        .active_by_offset
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let mut done = Vec::new();
    for (key, trace) in pending.iter_mut() {
        if offsets.contains(&key.1) {
            trace.touch(Mark::SessionWsFlush);
            if trace.complete() {
                done.push(key.clone());
            }
        }
    }
    let mut finished = Vec::new();
    for key in done {
        if let Some(record) = pending.remove(&key) {
            finished.push(record);
        }
    }
    drop(pending);
    for record in finished {
        hub.finalize(record);
    }
}

/// Format a concise text summary for benchmarks or admin.
pub fn format_summary_text(summary: &MatchedStageTraceSummary) -> String {
    let mut lines = Vec::new();
    lines.push(format!(
        "matched-stage-trace completed={} worst={:?}@{}ns",
        summary.traces_completed, summary.worst_outlier_stage, summary.worst_outlier_ns
    ));
    for s in &summary.per_stage {
        let h = &s.latency;
        lines.push(format!(
            "  {:?}: n={} p50={}ns p99={}ns p99.9={}ns max={}ns",
            s.stage, h.samples, h.p50_ns, h.p99_ns, h.p999_ns, h.max_ns
        ));
    }
    lines.join("\n")
}

/// Snapshot from the installed global hub (no-op JSON when disabled).
pub fn global_summary_json() -> Value {
    let Some(hub) = global() else {
        return json!({"enabled": false});
    };
    if !hub.recording_enabled {
        return json!({"enabled": false});
    }
    let mut body = hub.summary_json();
    if let Some(obj) = body.as_object_mut() {
        obj.insert("enabled".into(), json!(true));
    }
    body
}

pub fn global_log_summary() {
    if let Some(hub) = global() {
        if hub.recording_enabled {
            hub.log_summary();
        }
    }
}

macro_rules! with_global {
    ($body:expr) => {
        if let Some(hub) = recording_global() {
            $body(hub);
        }
    };
}

/// Hot-path hooks used from engine / commit lane without an [`Arc`] handle.
#[inline]
pub fn g_mark_lane_dequeued(rids: &[&str]) {
    with_global!(|hub| mark_lane_dequeued(hub, rids));
}

#[inline]
pub fn g_mark_topic_lock_held(rids: &[&str]) {
    with_global!(|hub| mark_topic_lock_held(hub, rids));
}

#[inline]
pub fn g_mark_wal_complete(rids: &[&str]) {
    with_global!(|hub| mark_wal_complete(hub, rids));
}

#[inline]
pub fn g_bind_committed_offset(rid: &str, offset: u64) {
    with_global!(|hub| bind_committed_offset(hub, rid, offset));
}

#[inline]
pub fn g_note_fan_out_enqueued(topic: &str, offset: u64, enqueued: bool) {
    with_global!(|hub| note_fan_out_enqueued(hub, topic, offset, enqueued));
}

#[inline]
pub fn g_note_session_ws_flush(offsets: &[u64]) {
    with_global!(|hub| note_session_ws_flush(hub, offsets));
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;
    use std::time::Duration;

    #[test]
    fn disabled_has_no_recording_overhead_path() {
        let hub = StageTraceHub::with_sample_every(0);
        assert!(!hub.recording_enabled);
        try_begin_publish(&hub, "r1", "t");
        mark_lane_enqueued(&hub, "r1");
        assert_eq!(hub.summary().traces_completed, 0);
    }

    #[test]
    fn monotonic_marks_yield_ordered_stage_durations() {
        let hub = StageTraceHub::with_sample_every(1);
        let rid = "rid0";
        try_begin_publish(&hub, rid, "orders");
        thread::sleep(Duration::from_micros(50));
        mark_lane_enqueued(&hub, rid);
        thread::sleep(Duration::from_micros(50));
        mark_lane_dequeued(&hub, &[rid]);
        thread::sleep(Duration::from_micros(50));
        mark_topic_lock_held(&hub, &[rid]);
        thread::sleep(Duration::from_micros(50));
        mark_wal_complete(&hub, &[rid]);
        bind_committed_offset(&hub, rid, 7);
        note_fan_out_enqueued(&hub, "orders", 7, true);
        finish_publish_commit(&hub, rid, "orders", 7);
        thread::sleep(Duration::from_micros(50));
        note_session_ws_flush(&hub, &[7]);
        let summary = hub.summary();
        assert_eq!(summary.traces_completed, 1);
        for entry in &summary.per_stage {
            assert!(entry.latency.samples >= 1);
            assert!(entry.latency.p50_ns <= entry.latency.max_ns);
        }
        assert!(summary.worst_outlier_ns > 0);
    }

    #[test]
    fn mark_instants_are_monotonic() {
        let mut record = TraceRecord::new("t".into());
        record.touch(Mark::CommitLaneEnqueued);
        record.touch(Mark::CommitLaneDequeued);
        record.touch(Mark::TopicLockHeld);
        let instants: Vec<_> = record.marks.iter().filter_map(|m| *m).collect();
        for w in instants.windows(2) {
            assert!(w[1] >= w[0]);
        }
    }

    #[test]
    fn sampling_is_deterministic() {
        let hub = StageTraceHub::with_sample_every(4);
        let hits: Vec<_> = (0..12).map(|_| hub.should_sample()).collect();
        assert_eq!(hits.iter().filter(|&&h| h).count(), 3);
    }

    #[test]
    fn format_summary_includes_percentiles() {
        let hub = StageTraceHub::with_sample_every(1);
        hub.bind_recording_gate();
        try_begin_publish(&hub, "r", "t");
        mark_lane_enqueued(&hub, "r");
        mark_lane_dequeued(&hub, &["r"]);
        mark_topic_lock_held(&hub, &["r"]);
        mark_wal_complete(&hub, &["r"]);
        bind_committed_offset(&hub, "r", 1);
        note_fan_out_enqueued(&hub, "t", 1, true);
        finish_publish_commit(&hub, "r", "t", 1);
        note_session_ws_flush(&hub, &[1]);
        let text = format_summary_text(&hub.summary());
        assert!(text.contains("p99="));
        assert!(text.contains("worst="));
    }

    #[test]
    fn unmatched_commit_does_not_count() {
        let hub = StageTraceHub::with_sample_every(1);
        hub.bind_recording_gate();
        try_begin_publish(&hub, "r", "t");
        mark_lane_enqueued(&hub, "r");
        finish_publish_commit(&hub, "r", "t", 1);
        assert_eq!(hub.summary().traces_completed, 0);
    }
}
