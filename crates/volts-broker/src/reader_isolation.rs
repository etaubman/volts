//! Heavy-reader and slow-consumer isolation (R6.7).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use tokio::sync::Semaphore;

#[derive(Debug, Clone)]
pub struct ReaderIsolation {
    heavy_budget: Arc<Semaphore>,
    active_heavy: Arc<AtomicUsize>,
    shed_total: Arc<AtomicUsize>,
}

impl Default for ReaderIsolation {
    fn default() -> Self {
        Self::new(4)
    }
}

impl ReaderIsolation {
    pub fn new(max_concurrent_heavy: usize) -> Self {
        Self {
            heavy_budget: Arc::new(Semaphore::new(max_concurrent_heavy)),
            active_heavy: Arc::new(AtomicUsize::new(0)),
            shed_total: Arc::new(AtomicUsize::new(0)),
        }
    }

    pub async fn try_run_heavy<F, T>(&self, work: F) -> Result<T, ()>
    where
        F: std::future::Future<Output = T>,
    {
        let permit = self.heavy_budget.clone().try_acquire_owned().map_err(|_| {
            self.shed_total.fetch_add(1, Ordering::Relaxed);
        })?;
        self.active_heavy.fetch_add(1, Ordering::Relaxed);
        let out = work.await;
        self.active_heavy.fetch_sub(1, Ordering::Relaxed);
        drop(permit);
        Ok(out)
    }

    pub fn shed_total(&self) -> u64 {
        self.shed_total.load(Ordering::Relaxed) as u64
    }
}
