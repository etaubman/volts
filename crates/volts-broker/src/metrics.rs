use serde::Serialize;
use std::sync::atomic::{AtomicU64, Ordering};
use volts_instrument::{AllocationStats, InstrumentationSnapshot, QueueTelemetry};

/// Throughput counters per stage (requirements §4 step 7).
#[derive(Debug)]
pub struct Counters {
    pub received: AtomicU64,
    pub rejected: AtomicU64,
    pub deduplicated: AtomicU64,
    pub committed: AtomicU64,
    pub eligible: AtomicU64,
    pub enqueued: AtomicU64,
    pub transmitted: AtomicU64,
    pub sdk_applied: AtomicU64,
    pub rendered: AtomicU64,
    pub allocation: AllocationStats,
    pub queues: QueueTelemetry,
}

impl Default for Counters {
    fn default() -> Self {
        Self {
            received: AtomicU64::new(0),
            rejected: AtomicU64::new(0),
            deduplicated: AtomicU64::new(0),
            committed: AtomicU64::new(0),
            eligible: AtomicU64::new(0),
            enqueued: AtomicU64::new(0),
            transmitted: AtomicU64::new(0),
            sdk_applied: AtomicU64::new(0),
            rendered: AtomicU64::new(0),
            allocation: AllocationStats::default(),
            queues: QueueTelemetry::default(),
        }
    }
}

impl Counters {
    pub fn snapshot_with_recovery(
        &self,
        generation: &str,
        retention_floor: u64,
        recovery_status: &str,
    ) -> CounterSnapshot {
        CounterSnapshot {
            received: self.received.load(Ordering::Relaxed),
            rejected: self.rejected.load(Ordering::Relaxed),
            deduplicated: self.deduplicated.load(Ordering::Relaxed),
            committed: self.committed.load(Ordering::Relaxed),
            eligible: self.eligible.load(Ordering::Relaxed),
            enqueued: self.enqueued.load(Ordering::Relaxed),
            transmitted: self.transmitted.load(Ordering::Relaxed),
            sdk_applied: self.sdk_applied.load(Ordering::Relaxed),
            rendered: self.rendered.load(Ordering::Relaxed),
            instrumentation: InstrumentationSnapshot::capture(&self.allocation, &self.queues),
            generation: generation.to_string(),
            retention_floor,
            recovery_status: recovery_status.to_string(),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct CounterSnapshot {
    pub received: u64,
    pub rejected: u64,
    pub deduplicated: u64,
    pub committed: u64,
    pub eligible: u64,
    pub enqueued: u64,
    pub transmitted: u64,
    pub sdk_applied: u64,
    pub rendered: u64,
    pub instrumentation: InstrumentationSnapshot,
    pub generation: String,
    pub retention_floor: u64,
    pub recovery_status: String,
}
