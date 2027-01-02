//! Opt-in process totals. Sample before and after an isolated workload.
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Default)]
pub struct Routes {
    selected: AtomicU64,
    fallback: AtomicU64,
}

impl Routes {
    const fn new() -> Self {
        Self {
            selected: AtomicU64::new(0),
            fallback: AtomicU64::new(0),
        }
    }

    pub fn record(&self, selected: bool) {
        let counter = if selected {
            &self.selected
        } else {
            &self.fallback
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    /// (selected, fallback). Read after quiescing for an exact pair.
    pub fn counts(&self) -> (u64, u64) {
        (
            self.selected.load(Ordering::Relaxed),
            self.fallback.load(Ordering::Relaxed),
        )
    }
}

pub static OWNER_BATCH: Routes = Routes::new();
pub static DIRECT_DELIVERY: Routes = Routes::new();
pub static DEFERRED_WAL: Routes = Routes::new();
pub static DIRECT_REPLAY: Routes = Routes::new();

#[test]
fn independent_counts() {
    let routes = Routes::default();
    for selected in [true, false, true] {
        routes.record(selected);
    }
    assert_eq!(routes.counts(), (2, 1));
}
