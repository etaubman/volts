//! Sampled stage attribution on the publish / commit hot path (f3, issue #9).
//!
//! Timestamps are recorded only on a deterministic sample fraction so a full tracing buffer
//! is never used as a performance measurement. Per-thread histograms back each stage; a small
//! identity ledger ties samples to request and producer ids for differential checks.

use serde::Serialize;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use crate::topology::LatencyHistogram;

/// Stages from intended client send through last eligible delivery.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PublishPipelineStage {
    IntendedSend,
    FrameReceived,
    Authorization,
    Preparation,
    OwnerEnqueue,
    OwnerStart,
    Apply,
    WalWrite,
    RequiredSync,
    LockRelease,
    AckWrite,
    FirstDelivery,
    LastEligibleDelivery,
}

impl PublishPipelineStage {
    pub const ALL: [Self; 13] = [
        Self::IntendedSend,
        Self::FrameReceived,
        Self::Authorization,
        Self::Preparation,
        Self::OwnerEnqueue,
        Self::OwnerStart,
        Self::Apply,
        Self::WalWrite,
        Self::RequiredSync,
        Self::LockRelease,
        Self::AckWrite,
        Self::FirstDelivery,
        Self::LastEligibleDelivery,
    ];
}

/// One sampled publish traced through the pipeline (bounded; not a ring buffer of every op).
#[derive(Debug, Clone, Serialize)]
pub struct PipelineIdentityRecord {
    pub rid: String,
    pub topic: String,
    pub producer_id: Option<String>,
    pub producer_seq: Option<u64>,
    pub stage_us: Vec<(PublishPipelineStage, u64)>,
}

/// Fixed-range stage histogram (64 exponentially spaced latency buckets).
#[derive(Debug)]
struct StageHist {
    buckets: [u64; 64],
    overflow: u64,
    samples: u64,
    max_ns: u64,
}

impl Default for StageHist {
    fn default() -> Self {
        Self {
            buckets: [0; 64],
            overflow: 0,
            samples: 0,
            max_ns: 0,
        }
    }
}

fn stage_bucket_ns(index: usize) -> u64 {
    // 1 µs .. ~18 s in doubling steps (upper bound of each bucket).
    let shift = index.min(63) as u32;
    1_000u64.saturating_mul(1u64 << shift)
}

fn stage_bucket_index(ns: u64) -> usize {
    if ns <= 1_000 {
        return 0;
    }
    let us = (ns / 1_000).max(1);
    let idx = 63usize.saturating_sub(us.leading_zeros() as usize);
    idx.min(63)
}

impl StageHist {
    fn record(&mut self, d: std::time::Duration) {
        let ns = d.as_nanos() as u64;
        self.samples += 1;
        self.max_ns = self.max_ns.max(ns);
        let idx = stage_bucket_index(ns);
        if idx == 63 && ns > stage_bucket_ns(63) {
            self.overflow += 1;
        } else {
            self.buckets[idx] += 1;
        }
    }

    fn snapshot(&mut self) -> LatencyHistogram {
        if self.samples == 0 {
            return LatencyHistogram::default();
        }
        let mut expanded = Vec::new();
        for (i, &count) in self.buckets.iter().enumerate() {
            if count == 0 {
                continue;
            }
            let sample_ns = stage_bucket_ns(i);
            let take = count.min(256) as usize;
            expanded.extend(std::iter::repeat_n(sample_ns, take));
        }
        if self.overflow > 0 {
            let take = self.overflow.min(256) as usize;
            expanded.extend(std::iter::repeat_n(self.max_ns, take));
        }
        let mut hist = LatencyHistogram::from_samples(expanded);
        hist.samples = self.samples;
        hist.max_ns = self.max_ns;
        self.buckets = [0; 64];
        self.overflow = 0;
        self.samples = 0;
        self.max_ns = 0;
        hist
    }
}

#[derive(Debug, Default)]
pub struct PipelineHistograms {
    stages: [StageHist; 13],
}

impl PipelineHistograms {
    pub fn record(&mut self, stage: PublishPipelineStage, d: std::time::Duration) {
        let idx = stage_index(stage);
        self.stages[idx].record(d);
    }

    pub fn finish(&mut self) -> PipelineTelemetry {
        let mut per_stage = Vec::with_capacity(PublishPipelineStage::ALL.len());
        for stage in PublishPipelineStage::ALL {
            per_stage.push(StageTelemetry {
                stage,
                latency: self.stages[stage_index(stage)].snapshot(),
            });
        }
        PipelineTelemetry { per_stage }
    }
}

fn stage_index(stage: PublishPipelineStage) -> usize {
    match stage {
        PublishPipelineStage::IntendedSend => 0,
        PublishPipelineStage::FrameReceived => 1,
        PublishPipelineStage::Authorization => 2,
        PublishPipelineStage::Preparation => 3,
        PublishPipelineStage::OwnerEnqueue => 4,
        PublishPipelineStage::OwnerStart => 5,
        PublishPipelineStage::Apply => 6,
        PublishPipelineStage::WalWrite => 7,
        PublishPipelineStage::RequiredSync => 8,
        PublishPipelineStage::LockRelease => 9,
        PublishPipelineStage::AckWrite => 10,
        PublishPipelineStage::FirstDelivery => 11,
        PublishPipelineStage::LastEligibleDelivery => 12,
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct StageTelemetry {
    pub stage: PublishPipelineStage,
    pub latency: LatencyHistogram,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct PipelineTelemetry {
    pub per_stage: Vec<StageTelemetry>,
}

/// Controls sampling rate and holds exported telemetry.
#[derive(Debug)]
pub struct PublishPipelineTelemetry {
    sample_mask: u64,
    recording_enabled: bool,
    counter: std::sync::atomic::AtomicU64,
    ledger: std::sync::Mutex<VecDeque<PipelineIdentityRecord>>,
    ledger_cap: usize,
}

/// Recording gate installed once at broker construction (no env reads on the commit path).
static PIPELINE_RECORDING: AtomicBool = AtomicBool::new(false);

impl Default for PublishPipelineTelemetry {
    fn default() -> Self {
        Self::from_env()
    }
}

impl PublishPipelineTelemetry {
    /// `VOLTS_PUBLISH_PIPELINE_SAMPLE`: record one of every N publishes (0 = off).
    pub fn from_env() -> Self {
        let every = std::env::var("VOLTS_PUBLISH_PIPELINE_SAMPLE")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0);
        Self::with_sample_every(every, 256)
    }

    pub fn with_sample_every(sample_every: u64, ledger_cap: usize) -> Self {
        let recording_enabled = sample_every > 0;
        Self {
            sample_mask: sample_every,
            recording_enabled,
            counter: std::sync::atomic::AtomicU64::new(0),
            ledger: std::sync::Mutex::new(VecDeque::new()),
            ledger_cap: ledger_cap.max(1),
        }
    }

    /// Snap the process-wide recording gate from this telemetry (call at broker startup).
    pub fn bind_recording_gate(&self) {
        PIPELINE_RECORDING.store(self.recording_enabled, Ordering::Relaxed);
    }

    pub fn enabled(&self) -> bool {
        self.recording_enabled
    }

    /// Whether this publish should be traced (deterministic; safe under concurrent publishers).
    pub fn should_sample(&self) -> bool {
        if self.sample_mask == 0 {
            return false;
        }
        let n = self
            .counter
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        n % self.sample_mask == 0
    }

    pub fn push_ledger(&self, record: PipelineIdentityRecord) {
        let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        if ledger.len() >= self.ledger_cap {
            ledger.pop_front();
        }
        ledger.push_back(record);
    }

    pub fn take_ledger(&self) -> Vec<PipelineIdentityRecord> {
        self.ledger
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain(..)
            .collect()
    }
}

thread_local! {
    static PIPELINE_TLS: RefCell<PipelineHistograms> = RefCell::new(PipelineHistograms::default());
}

pub fn record_stage(stage: PublishPipelineStage, d: std::time::Duration) {
    if !PIPELINE_RECORDING.load(Ordering::Relaxed) {
        return;
    }
    PIPELINE_TLS.with(|h| h.borrow_mut().record(stage, d));
}

pub fn record_stage_instant(stage: PublishPipelineStage, start: Instant) {
    record_stage(stage, start.elapsed());
}

pub fn finish_thread_histograms() -> PipelineTelemetry {
    PIPELINE_TLS.with(|h| h.borrow_mut().finish())
}

pub fn pipeline_recording_enabled() -> bool {
    PIPELINE_RECORDING.load(Ordering::Relaxed)
}

/// Marks on one sampled publish; cheap no-op when `active` is false.
#[derive(Debug)]
pub struct PipelineSample {
    pub active: bool,
    rid: String,
    topic: String,
    producer_id: Option<String>,
    producer_seq: Option<u64>,
    last: Option<Instant>,
    stages: Vec<(PublishPipelineStage, u64)>,
}

impl PipelineSample {
    pub fn inactive() -> Self {
        Self {
            active: false,
            rid: String::new(),
            topic: String::new(),
            producer_id: None,
            producer_seq: None,
            last: None,
            stages: Vec::new(),
        }
    }

    pub fn begin(
        rid: String,
        topic: String,
        producer_id: Option<String>,
        producer_seq: Option<u64>,
    ) -> Self {
        Self {
            active: true,
            rid,
            topic,
            producer_id,
            producer_seq,
            last: Some(Instant::now()),
            stages: Vec::with_capacity(8),
        }
    }

    pub fn mark(&mut self, stage: PublishPipelineStage) {
        if !self.active {
            return;
        }
        let now = Instant::now();
        if let Some(prev) = self.last.replace(now) {
            let us = prev.elapsed().as_micros() as u64;
            self.stages.push((stage, us));
            record_stage_instant(stage, prev);
        }
    }

    pub fn finish(mut self, telemetry: &PublishPipelineTelemetry) {
        if !self.active {
            return;
        }
        telemetry.push_ledger(PipelineIdentityRecord {
            rid: self.rid,
            topic: self.topic,
            producer_id: self.producer_id,
            producer_seq: self.producer_seq,
            stage_us: std::mem::take(&mut self.stages),
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn sampling_is_deterministic_by_counter() {
        let t = PublishPipelineTelemetry::with_sample_every(4, 8);
        let hits: Vec<_> = (0..12).map(|_| t.should_sample()).collect();
        assert_eq!(hits.iter().filter(|&&h| h).count(), 3);
        assert!(hits[0]);
        assert!(hits[4]);
    }

    #[test]
    fn stage_index_covers_all_variants() {
        for stage in PublishPipelineStage::ALL {
            let _ = stage_index(stage);
        }
    }

    #[test]
    fn stage_hist_bounds_bucket_storage() {
        let mut hist = StageHist::default();
        for _ in 0..100_000 {
            hist.record(Duration::from_micros(42));
        }
        assert_eq!(hist.samples, 100_000);
        let snap = hist.snapshot();
        assert_eq!(snap.samples, 100_000);
    }

    #[test]
    fn recording_gate_ignores_late_env_changes() {
        let telem = PublishPipelineTelemetry::with_sample_every(0, 4);
        telem.bind_recording_gate();
        std::env::set_var("VOLTS_PUBLISH_PIPELINE_SAMPLE", "1");
        assert!(!pipeline_recording_enabled());
        std::env::remove_var("VOLTS_PUBLISH_PIPELINE_SAMPLE");
    }
}
