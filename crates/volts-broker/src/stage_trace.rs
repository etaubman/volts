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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SampleToken {
    pub conn_id: u64,
    pub ord: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TraceFlushKey {
    pub topic: String,
    pub offset: u64,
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
    token: SampleToken,
    #[allow(dead_code)]
    topic: String,
    marks: [Option<Instant>; Mark::SessionWsFlush as usize + 1],
    offset: Option<u64>,
    fan_out_enqueued: bool,
}

impl TraceRecord {
    fn new(token: SampleToken, topic: String) -> Self {
        let mut marks = [None; Mark::SessionWsFlush as usize + 1];
        marks[Mark::PublisherIngress.index()] = Some(Instant::now());
        Self {
            token,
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
    #[serde(default)]
    pub offset_bind_collisions: u64,
    #[serde(default)]
    pub unmatched_flushes: u64,
    #[serde(default)]
    pub dropped_unmatched: u64,
}

#[derive(Debug)]
pub struct StageTraceHub {
    sample_every: u64,
    recording_enabled: bool,
    counter: AtomicU64,
    active_by_token: Mutex<HashMap<SampleToken, TraceRecord>>,
    pending_by_offset: Mutex<HashMap<(String, u64), TraceRecord>>,
    aggregate: Mutex<StageHistograms>,
    offset_bind_collisions: AtomicU64,
    unmatched_flushes: AtomicU64,
    dropped_unmatched: AtomicU64,
}

#[cfg(feature = "native-codecs")]
pub(crate) type NativeSample = Option<std::sync::Arc<NativeTrace>>;

/// Native owners append and enqueue under the same lock, before batch completion.
/// Transfer a sampled record directly to live queues to avoid a post-commit race
/// and to prevent a later replay, reconnect or topic generation from matching it.
/// One sample measures first successful enqueue to first successful socket flush
/// (possibly different subscribers), not client receipt or publisher ACK.
#[cfg(feature = "native-codecs")]
#[derive(Debug)]
pub(crate) struct NativeTrace {
    hub: std::sync::Arc<StageTraceHub>,
    token: SampleToken,
    record: Mutex<Option<TraceRecord>>,
}

#[cfg(feature = "native-codecs")]
impl NativeTrace {
    pub(crate) fn begin(
        hub: &std::sync::Arc<StageTraceHub>,
        conn: u64,
        ord: u64,
        topic: &str,
    ) -> NativeSample {
        let token = try_begin_publish(hub, conn, ord, topic)?;
        Some(std::sync::Arc::new(Self {
            hub: hub.clone(),
            token,
            record: Mutex::new(None),
        }))
    }

    pub(crate) fn enqueue(&self) -> SampleToken {
        mark_lane_enqueued(&self.hub, self.token);
        self.token
    }

    fn detach(&self) -> Option<TraceRecord> {
        self.hub
            .active_by_token
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.token)
    }

    /// This stage includes owner validation and the requested journal operation.
    /// In memory mode there is no WAL, and only DURABLE requires sync.
    pub(crate) fn appended(&self, offset: u64) {
        if let Some(mut record) = self.detach() {
            record.touch(Mark::WalComplete);
            record.offset = Some(offset);
            *self.record.lock().unwrap_or_else(|e| e.into_inner()) = Some(record);
        }
    }

    pub(crate) fn fan_out(&self) {
        let mut guard = self.record.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(record) = guard.as_mut().filter(|r| !r.fan_out_enqueued) {
            record.touch(Mark::FanOutEnqueued);
            record.fan_out_enqueued = true;
        }
    }

    pub(crate) fn flushed(&self) {
        let record = self.record.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(mut record) = record {
            record.touch(Mark::SessionWsFlush);
            self.hub.finalize(record);
        }
    }
}

#[cfg(feature = "native-codecs")]
impl Drop for NativeTrace {
    fn drop(&mut self) {
        // Rejected or canceled before append, or no surviving live reader.
        if self
            .record
            .get_mut()
            .unwrap_or_else(|e| e.into_inner())
            .is_some()
            || self.detach().is_some()
        {
            self.hub.dropped_unmatched.fetch_add(1, Ordering::Relaxed);
        }
    }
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
            active_by_token: Mutex::new(HashMap::new()),
            pending_by_offset: Mutex::new(HashMap::new()),
            aggregate: Mutex::new(StageHistograms::default()),
            offset_bind_collisions: AtomicU64::new(0),
            unmatched_flushes: AtomicU64::new(0),
            dropped_unmatched: AtomicU64::new(0),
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
            offset_bind_collisions: self.offset_bind_collisions.load(Ordering::Relaxed),
            unmatched_flushes: self.unmatched_flushes.load(Ordering::Relaxed),
            dropped_unmatched: self.dropped_unmatched.load(Ordering::Relaxed),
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
pub fn try_begin_publish(
    hub: &StageTraceHub,
    conn_id: u64,
    ord: u64,
    topic: &str,
) -> Option<SampleToken> {
    if !hub.recording_enabled || !hub.should_sample() {
        return None;
    }
    let token = SampleToken { conn_id, ord };
    let mut active = hub
        .active_by_token
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    active.insert(token, TraceRecord::new(token, topic.to_string()));
    Some(token)
}

#[inline]
pub fn mark_lane_enqueued(hub: &StageTraceHub, token: SampleToken) {
    if !hub.recording_enabled {
        return;
    }
    let mut active = hub
        .active_by_token
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if let Some(t) = active.get_mut(&token) {
        t.touch(Mark::CommitLaneEnqueued);
    }
}

#[inline]
pub fn mark_lane_dequeued(hub: &StageTraceHub, tokens: &[SampleToken]) {
    if !hub.recording_enabled {
        return;
    }
    let mut active = hub
        .active_by_token
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    for token in tokens {
        if let Some(t) = active.get_mut(token) {
            t.touch(Mark::CommitLaneDequeued);
        }
    }
}

#[inline]
pub fn mark_topic_lock_held(hub: &StageTraceHub, token: SampleToken) {
    if !hub.recording_enabled {
        return;
    }
    let mut active = hub
        .active_by_token
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if let Some(t) = active.get_mut(&token) {
        t.touch(Mark::TopicLockHeld);
    }
}

#[inline]
pub fn mark_wal_complete(hub: &StageTraceHub, token: SampleToken) {
    if !hub.recording_enabled {
        return;
    }
    let mut active = hub
        .active_by_token
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if let Some(t) = active.get_mut(&token) {
        t.touch(Mark::WalComplete);
    }
}

#[inline]
pub fn bind_committed_offset(hub: &StageTraceHub, token: SampleToken, topic: &str, offset: u64) {
    if !hub.recording_enabled {
        return;
    }
    let mut active = hub
        .active_by_token
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let Some(mut record) = active.remove(&token) else {
        return;
    };
    record.offset = Some(offset);
    let key = (topic.to_string(), offset);
    let mut pending = hub
        .pending_by_offset
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if pending.contains_key(&key) {
        hub.offset_bind_collisions.fetch_add(1, Ordering::Relaxed);
        active.insert(token, record);
        return;
    }
    pending.insert(key, record);
}

#[inline]
pub fn note_fan_out_enqueued(hub: &StageTraceHub, topic: &str, offset: u64, enqueued: bool) {
    if !hub.recording_enabled || !enqueued {
        return;
    }
    let key = (topic.to_string(), offset);
    let mut pending = hub
        .pending_by_offset
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if let Some(t) = pending.get_mut(&key) {
        t.fan_out_enqueued = true;
        t.touch(Mark::FanOutEnqueued);
    }
}

/// After the commit lane returns: drop sampled traces that never fanned out.
#[inline]
pub fn finish_publish_commit(hub: &StageTraceHub, token: SampleToken, topic: &str, offset: u64) {
    if !hub.recording_enabled {
        return;
    }
    let key = (topic.to_string(), offset);
    let mut pending = hub
        .pending_by_offset
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let Some(record) = pending.get(&key) else {
        let mut active = hub
            .active_by_token
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if active.remove(&token).is_some() {
            hub.dropped_unmatched.fetch_add(1, Ordering::Relaxed);
        }
        return;
    };
    if record.token != token {
        hub.dropped_unmatched.fetch_add(1, Ordering::Relaxed);
        return;
    }
    if !record.fan_out_enqueued {
        pending.remove(&key);
        hub.dropped_unmatched.fetch_add(1, Ordering::Relaxed);
    }
}

#[inline]
pub fn note_session_ws_flush(hub: &StageTraceHub, keys: &[TraceFlushKey]) {
    if !hub.recording_enabled || keys.is_empty() {
        return;
    }
    let mut pending = hub
        .pending_by_offset
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let mut finished = Vec::new();
    for key in keys {
        let map_key = (key.topic.clone(), key.offset);
        let Some(trace) = pending.get_mut(&map_key) else {
            hub.unmatched_flushes.fetch_add(1, Ordering::Relaxed);
            continue;
        };
        trace.touch(Mark::SessionWsFlush);
        if trace.complete() {
            finished.push(map_key);
        }
    }
    let mut done_records = Vec::new();
    for map_key in finished {
        if let Some(record) = pending.remove(&map_key) {
            done_records.push(record);
        }
    }
    drop(pending);
    for record in done_records {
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
pub fn g_mark_lane_dequeued(tokens: &[SampleToken]) {
    with_global!(|hub| mark_lane_dequeued(hub, tokens));
}

#[inline]
pub fn g_mark_topic_lock_held(token: SampleToken) {
    with_global!(|hub| mark_topic_lock_held(hub, token));
}

#[inline]
pub fn g_mark_wal_complete(token: SampleToken) {
    with_global!(|hub| mark_wal_complete(hub, token));
}

#[inline]
pub fn g_bind_committed_offset(token: SampleToken, topic: &str, offset: u64) {
    with_global!(|hub| bind_committed_offset(hub, token, topic, offset));
}

#[inline]
pub fn g_note_fan_out_enqueued(topic: &str, offset: u64, enqueued: bool) {
    with_global!(|hub| note_fan_out_enqueued(hub, topic, offset, enqueued));
}

#[inline]
pub fn g_note_session_ws_flush(keys: &[TraceFlushKey]) {
    with_global!(|hub| note_session_ws_flush(hub, keys));
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;
    use std::time::Duration;

    fn token(conn: u64, ord: u64) -> SampleToken {
        SampleToken { conn_id: conn, ord }
    }

    fn drive_full_trace(hub: &StageTraceHub, conn: u64, ord: u64, topic: &str, offset: u64) {
        let tok = try_begin_publish(hub, conn, ord, topic).expect("sampled");
        mark_lane_enqueued(hub, tok);
        mark_lane_dequeued(hub, &[tok]);
        mark_topic_lock_held(hub, tok);
        mark_wal_complete(hub, tok);
        bind_committed_offset(hub, tok, topic, offset);
        note_fan_out_enqueued(hub, topic, offset, true);
        finish_publish_commit(hub, tok, topic, offset);
        note_session_ws_flush(
            hub,
            &[TraceFlushKey {
                topic: topic.into(),
                offset,
            }],
        );
    }

    #[cfg(feature = "native-codecs")]
    #[test]
    fn native_sample_tracks_first_flush_without_a_replay_lookup() {
        let hub = std::sync::Arc::new(StageTraceHub::with_sample_every(2));
        let first = NativeTrace::begin(&hub, 1, 0, "quotes").unwrap();
        assert!(NativeTrace::begin(&hub, 1, 1, "quotes").is_none());
        let token = first.enqueue();
        mark_lane_dequeued(&hub, &[token]);
        mark_topic_lock_held(&hub, token);
        first.appended(7);
        first.fan_out();
        let second = first.clone();
        second.fan_out();
        // The generic batch callback can arrive before or after the flush.
        mark_wal_complete(&hub, token);
        bind_committed_offset(&hub, token, "quotes", 7);
        assert!(hub.pending_by_offset.lock().unwrap().is_empty());
        assert_eq!(hub.summary().traces_completed, 0);
        second.flushed();
        first.flushed();
        drop((first, second));
        let summary = hub.summary();
        assert_eq!(summary.traces_completed, 1);
        assert_eq!(summary.per_stage.len(), 6);
        assert!(summary.per_stage.iter().all(|s| s.latency.samples == 1));
        assert_eq!(summary.dropped_unmatched, 0);
        assert_eq!(hub.summary().traces_completed, 0);
    }

    #[cfg(feature = "native-codecs")]
    #[test]
    fn native_trace_cleans_up_cancellation_filtering_and_reader_loss() {
        let off = std::sync::Arc::new(StageTraceHub::with_sample_every(0));
        assert!(NativeTrace::begin(&off, 1, 0, "quotes").is_none());
        let hub = std::sync::Arc::new(StageTraceHub::with_sample_every(1));
        drop(NativeTrace::begin(&hub, 1, 0, "quotes").unwrap());
        let filtered = NativeTrace::begin(&hub, 1, 1, "quotes").unwrap();
        filtered.appended(1);
        drop(filtered);
        let disconnected = NativeTrace::begin(&hub, 1, 2, "quotes").unwrap();
        disconnected.appended(2);
        disconnected.fan_out();
        drop(disconnected);
        assert!(hub.active_by_token.lock().unwrap().is_empty());
        assert!(hub.pending_by_offset.lock().unwrap().is_empty());
        let summary = hub.summary();
        assert_eq!(summary.dropped_unmatched, 3);
        assert_eq!(summary.traces_completed, 0);
    }

    #[test]
    fn disabled_has_no_recording_overhead_path() {
        let hub = StageTraceHub::with_sample_every(0);
        assert!(!hub.recording_enabled);
        assert!(try_begin_publish(&hub, 1, 1, "t").is_none());
        assert_eq!(hub.summary().traces_completed, 0);
    }

    #[test]
    fn monotonic_marks_yield_ordered_stage_durations() {
        let hub = StageTraceHub::with_sample_every(1);
        let tok = try_begin_publish(&hub, 1, 1, "orders").expect("sampled");
        thread::sleep(Duration::from_micros(50));
        mark_lane_enqueued(&hub, tok);
        thread::sleep(Duration::from_micros(50));
        mark_lane_dequeued(&hub, &[tok]);
        thread::sleep(Duration::from_micros(50));
        mark_topic_lock_held(&hub, tok);
        thread::sleep(Duration::from_micros(50));
        mark_wal_complete(&hub, tok);
        bind_committed_offset(&hub, tok, "orders", 7);
        note_fan_out_enqueued(&hub, "orders", 7, true);
        finish_publish_commit(&hub, tok, "orders", 7);
        thread::sleep(Duration::from_micros(50));
        note_session_ws_flush(
            &hub,
            &[TraceFlushKey {
                topic: "orders".into(),
                offset: 7,
            }],
        );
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
        let mut record = TraceRecord::new(token(1, 1), "t".into());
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
        drive_full_trace(&hub, 9, 3, "t", 1);
        let text = format_summary_text(&hub.summary());
        assert!(text.contains("p99="));
        assert!(text.contains("worst="));
    }

    #[test]
    fn unmatched_commit_does_not_count() {
        let hub = StageTraceHub::with_sample_every(1);
        hub.bind_recording_gate();
        let tok = try_begin_publish(&hub, 1, 1, "t").expect("sampled");
        mark_lane_enqueued(&hub, tok);
        finish_publish_commit(&hub, tok, "t", 1);
        assert_eq!(hub.summary().traces_completed, 0);
        assert!(hub.summary().dropped_unmatched >= 1);
    }

    #[test]
    fn concurrent_publishers_with_identical_rids_stay_distinct() {
        let hub = StageTraceHub::with_sample_every(1);
        let t0 = try_begin_publish(&hub, 10, 1, "orders").expect("sampled");
        let t1 = try_begin_publish(&hub, 20, 1, "orders").expect("sampled");
        mark_lane_enqueued(&hub, t0);
        mark_lane_enqueued(&hub, t1);
        mark_lane_dequeued(&hub, &[t0, t1]);
        mark_topic_lock_held(&hub, t0);
        mark_wal_complete(&hub, t0);
        bind_committed_offset(&hub, t0, "orders", 1);
        note_fan_out_enqueued(&hub, "orders", 1, true);
        finish_publish_commit(&hub, t0, "orders", 1);
        mark_topic_lock_held(&hub, t1);
        mark_wal_complete(&hub, t1);
        bind_committed_offset(&hub, t1, "orders", 2);
        note_fan_out_enqueued(&hub, "orders", 2, true);
        finish_publish_commit(&hub, t1, "orders", 2);
        note_session_ws_flush(
            &hub,
            &[
                TraceFlushKey {
                    topic: "orders".into(),
                    offset: 1,
                },
                TraceFlushKey {
                    topic: "orders".into(),
                    offset: 2,
                },
            ],
        );
        assert_eq!(hub.summary().traces_completed, 2);
    }

    #[test]
    fn q22_02_reused_connection_ordinals_keep_topic_identity() {
        let hub = StageTraceHub::with_sample_every(1);
        let a = try_begin_publish(&hub, 11, 1, "a").unwrap();
        let b = try_begin_publish(&hub, 12, 1, "b").unwrap();
        for token in [a, b] {
            mark_lane_enqueued(&hub, token);
        }
        mark_lane_dequeued(&hub, &[a, b]);
        for (token, topic) in [(a, "a"), (b, "b")] {
            mark_topic_lock_held(&hub, token);
            mark_wal_complete(&hub, token);
            bind_committed_offset(&hub, token, topic, 7);
            note_fan_out_enqueued(&hub, topic, 7, true);
            finish_publish_commit(&hub, token, topic, 7);
        }
        let flush = |topic: &str| {
            note_session_ws_flush(
                &hub,
                &[TraceFlushKey {
                    topic: topic.into(),
                    offset: 7,
                }],
            )
        };
        flush("unknown");
        assert_eq!(hub.summary().traces_completed, 0);
        flush("b");
        flush("b");
        // summary() drains completed samples. Inspect the pending identity
        // directly so both completions are counted in one final window.
        {
            let pending = hub.pending_by_offset.lock().unwrap();
            assert_eq!(pending.len(), 1);
            assert_eq!(pending[&("a".into(), 7)].token, a);
        }
        flush("a");
        assert_eq!(hub.summary().traces_completed, 2);
        assert_eq!(hub.summary().unmatched_flushes, 2);
        assert!(hub.pending_by_offset.lock().unwrap().is_empty());
    }

    #[test]
    fn two_topics_same_offset_flush_match_by_topic() {
        let hub = StageTraceHub::with_sample_every(1);
        drive_full_trace(&hub, 1, 1, "topic-a", 1);
        drive_full_trace(&hub, 1, 2, "topic-b", 1);
        assert_eq!(hub.summary().traces_completed, 2);
        assert_eq!(hub.summary().unmatched_flushes, 0);
    }

    #[test]
    fn flush_on_wrong_topic_does_not_steal_offset() {
        let hub = StageTraceHub::with_sample_every(1);
        let tok = try_begin_publish(&hub, 1, 1, "real").expect("sampled");
        mark_lane_enqueued(&hub, tok);
        mark_lane_dequeued(&hub, &[tok]);
        mark_topic_lock_held(&hub, tok);
        mark_wal_complete(&hub, tok);
        bind_committed_offset(&hub, tok, "real", 5);
        note_fan_out_enqueued(&hub, "real", 5, true);
        finish_publish_commit(&hub, tok, "real", 5);
        note_session_ws_flush(
            &hub,
            &[TraceFlushKey {
                topic: "other".into(),
                offset: 5,
            }],
        );
        assert_eq!(hub.summary().traces_completed, 0);
        assert!(hub.summary().unmatched_flushes >= 1);
        note_session_ws_flush(
            &hub,
            &[TraceFlushKey {
                topic: "real".into(),
                offset: 5,
            }],
        );
        assert_eq!(hub.summary().traces_completed, 1);
    }
}
