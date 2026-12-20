use std::sync::atomic::{AtomicU64, Ordering};

/// Core-route allocation counters (excludes setup, telemetry export, drivers, harness).
#[derive(Debug, Default)]
pub struct AllocationStats {
    pub allocations: AtomicU64,
    pub bytes_allocated: AtomicU64,
    pub pool_hits: AtomicU64,
    pub pool_misses: AtomicU64,
    pub retained_bytes: AtomicU64,
    pub high_water_bytes: AtomicU64,
    pub rejected_reservations: AtomicU64,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct AllocationSnapshot {
    pub allocations: u64,
    pub bytes_allocated: u64,
    pub pool_hits: u64,
    pub pool_misses: u64,
    pub retained_bytes: u64,
    pub high_water_bytes: u64,
    pub rejected_reservations: u64,
}

impl AllocationStats {
    pub fn record_allocation(&self, bytes: u64) {
        self.allocations.fetch_add(1, Ordering::Relaxed);
        let prev = self
            .bytes_allocated
            .fetch_add(bytes, Ordering::Relaxed)
            .saturating_add(bytes);
        let mut hw = self.high_water_bytes.load(Ordering::Relaxed);
        while prev > hw {
            match self.high_water_bytes.compare_exchange_weak(
                hw,
                prev,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(v) => hw = v,
            }
        }
    }

    pub fn record_pool_hit(&self) {
        self.pool_hits.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_pool_miss(&self) {
        self.pool_misses.fetch_add(1, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> AllocationSnapshot {
        AllocationSnapshot {
            allocations: self.allocations.load(Ordering::Relaxed),
            bytes_allocated: self.bytes_allocated.load(Ordering::Relaxed),
            pool_hits: self.pool_hits.load(Ordering::Relaxed),
            pool_misses: self.pool_misses.load(Ordering::Relaxed),
            retained_bytes: self.retained_bytes.load(Ordering::Relaxed),
            high_water_bytes: self.high_water_bytes.load(Ordering::Relaxed),
            rejected_reservations: self.rejected_reservations.load(Ordering::Relaxed),
        }
    }
}
