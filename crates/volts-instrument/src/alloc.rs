use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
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

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
pub struct MeasuredThreadSnapshot {
    pub allocations: u64,
    pub bytes_allocated: u64,
}

impl MeasuredThreadSnapshot {
    pub fn is_zero(&self) -> bool {
        self.allocations == 0 && self.bytes_allocated == 0
    }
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

thread_local! {
    static MEASURED_THREAD_ACTIVE: Cell<bool> = const { Cell::new(false) };
    static MEASURED_THREAD_ALLOCS: Cell<u64> = const { Cell::new(0) };
    static MEASURED_THREAD_BYTES: Cell<u64> = const { Cell::new(0) };
}

/// Wraps the system allocator and counts heap traffic only on threads that opted in via
/// [`measure_on_thread`]. Other threads ignore the counters so background work cannot mask
/// or pollute hot-path measurement.
#[derive(Debug, Default, Clone, Copy)]
pub struct MeasuredThreadAllocator;

unsafe impl GlobalAlloc for MeasuredThreadAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if MEASURED_THREAD_ACTIVE
            .try_with(|active| active.get())
            .unwrap_or(false)
        {
            let _ = MEASURED_THREAD_ALLOCS.try_with(|c| c.set(c.get().saturating_add(1)));
            let _ = MEASURED_THREAD_BYTES
                .try_with(|c| c.set(c.get().saturating_add(layout.size() as u64)));
        }
        System.alloc(layout)
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        System.dealloc(ptr, layout)
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        if MEASURED_THREAD_ACTIVE
            .try_with(|active| active.get())
            .unwrap_or(false)
        {
            let _ = MEASURED_THREAD_ALLOCS.try_with(|c| c.set(c.get().saturating_add(1)));
            let _ = MEASURED_THREAD_BYTES
                .try_with(|c| c.set(c.get().saturating_add(layout.size() as u64)));
        }
        System.alloc_zeroed(layout)
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        if MEASURED_THREAD_ACTIVE
            .try_with(|active| active.get())
            .unwrap_or(false)
        {
            let _ = MEASURED_THREAD_ALLOCS.try_with(|c| c.set(c.get().saturating_add(1)));
            let _ =
                MEASURED_THREAD_BYTES.try_with(|c| c.set(c.get().saturating_add(new_size as u64)));
        }
        System.realloc(ptr, layout, new_size)
    }
}

/// True when this crate's counting global allocator is linked into the binary (unit tests).
#[must_use]
pub fn measured_thread_allocator_active() -> bool {
    cfg!(test)
}

fn measured_thread_snapshot() -> MeasuredThreadSnapshot {
    MeasuredThreadSnapshot {
        allocations: MEASURED_THREAD_ALLOCS.try_with(Cell::get).unwrap_or(0),
        bytes_allocated: MEASURED_THREAD_BYTES.try_with(Cell::get).unwrap_or(0),
    }
}

fn reset_measured_thread_counters() {
    let _ = MEASURED_THREAD_ALLOCS.try_with(|c| c.set(0));
    let _ = MEASURED_THREAD_BYTES.try_with(|c| c.set(0));
}

/// Runs `f` on the current thread with heap counting enabled. Background threads are not measured.
pub fn measure_on_thread<F, R>(f: F) -> (R, MeasuredThreadSnapshot)
where
    F: FnOnce() -> R,
{
    reset_measured_thread_counters();
    MEASURED_THREAD_ACTIVE.with(|active| {
        active.set(true);
        let out = f();
        active.set(false);
        (out, measured_thread_snapshot())
    })
}

/// Requires zero recorded heap allocations on the measured thread.
pub fn assert_zero_heap_on_thread(snapshot: &MeasuredThreadSnapshot) -> Result<(), String> {
    if snapshot.allocations == 0 && snapshot.bytes_allocated == 0 {
        return Ok(());
    }
    Err(format!(
        "zero-allocation gate failed: {} heap allocation(s), {} byte(s) on the measured thread",
        snapshot.allocations, snapshot.bytes_allocated
    ))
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

#[cfg(test)]
#[global_allocator]
static HEAP_GATE: MeasuredThreadAllocator = MeasuredThreadAllocator;

#[cfg(test)]
mod heap_gate_tests {
    use super::*;
    use std::hint::black_box;

    #[test]
    fn positive_control_zero_allocation_closure_passes() {
        let (sum, snap) = measure_on_thread(|| {
            let mut acc = 0u64;
            for i in 0..10_000 {
                acc = acc.wrapping_add(black_box(i));
            }
            acc
        });
        assert_eq!(sum, 49_995_000);
        assert_zero_heap_on_thread(&snap).unwrap();
        assert!(snap.is_zero());
    }

    #[test]
    fn background_thread_heap_does_not_pollute_measured_thread() {
        let bg = std::thread::spawn(|| {
            for _ in 0..64 {
                let _ = black_box(Vec::<u8>::with_capacity(4096));
            }
        });
        let (sum, snap) = measure_on_thread(|| {
            let mut acc = 0u64;
            for i in 0..1_000 {
                acc = acc.wrapping_add(black_box(i));
            }
            acc
        });
        bg.join().unwrap();
        assert_eq!(sum, 499_500);
        assert_zero_heap_on_thread(&snap).unwrap();
    }

    #[test]
    fn negative_control_heap_allocation_fails_gate() {
        let ((), snap) = measure_on_thread(|| {
            let _ = black_box(Box::new([0u8; 64]));
        });
        let err = assert_zero_heap_on_thread(&snap).unwrap_err();
        assert!(
            snap.allocations > 0,
            "expected counted allocation, got {snap:?}"
        );
        assert!(
            err.contains("zero-allocation gate failed") && err.contains('1'),
            "{err}"
        );
    }

    #[test]
    fn negative_control_vec_capacity_fails_gate() {
        let ((), snap) = measure_on_thread(|| {
            let _ = black_box(Vec::<u8>::with_capacity(128));
        });
        assert!(snap.allocations > 0);
        assert!(assert_zero_heap_on_thread(&snap).is_err());
    }
}
