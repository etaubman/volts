use serde::Serialize;
use std::sync::atomic::{AtomicU64, Ordering};

/// Throughput counters per stage (requirements §4 step 7).
#[derive(Debug, Default)]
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
}

impl Counters {
    pub fn snapshot(&self) -> CounterSnapshot {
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
}
