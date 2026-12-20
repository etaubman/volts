use std::sync::atomic::{AtomicU64, Ordering};

/// Per-stage bounded queue depth and handoff latency (nanoseconds, cumulative).
#[derive(Debug, Default)]
pub struct QueueTelemetry {
    pub ingress_depth: AtomicU64,
    pub ingress_delay_ns: AtomicU64,
    pub delivery_depth: AtomicU64,
    pub delivery_delay_ns: AtomicU64,
    pub credits_returned: AtomicU64,
    pub enqueue_rejected: AtomicU64,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct QueueSnapshot {
    pub ingress_depth: u64,
    pub ingress_delay_ns: u64,
    pub delivery_depth: u64,
    pub delivery_delay_ns: u64,
    pub credits_returned: u64,
    pub enqueue_rejected: u64,
}

impl QueueTelemetry {
    pub fn set_ingress_depth(&self, depth: u64) {
        self.ingress_depth.store(depth, Ordering::Relaxed);
    }

    pub fn add_ingress_delay_ns(&self, ns: u64) {
        self.ingress_delay_ns.fetch_add(ns, Ordering::Relaxed);
    }

    pub fn set_delivery_depth(&self, depth: u64) {
        self.delivery_depth.store(depth, Ordering::Relaxed);
    }

    pub fn add_delivery_delay_ns(&self, ns: u64) {
        self.delivery_delay_ns.fetch_add(ns, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> QueueSnapshot {
        QueueSnapshot {
            ingress_depth: self.ingress_depth.load(Ordering::Relaxed),
            ingress_delay_ns: self.ingress_delay_ns.load(Ordering::Relaxed),
            delivery_depth: self.delivery_depth.load(Ordering::Relaxed),
            delivery_delay_ns: self.delivery_delay_ns.load(Ordering::Relaxed),
            credits_returned: self.credits_returned.load(Ordering::Relaxed),
            enqueue_rejected: self.enqueue_rejected.load(Ordering::Relaxed),
        }
    }
}
