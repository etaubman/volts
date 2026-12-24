//! Heavy-reader and slow-consumer isolation (R6.7).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Bookmark replays one broker streams at once; more wait up to [`REPLAY_PERMIT_WAIT`].
pub const MAX_CONCURRENT_REPLAYS: usize = 8;
pub const REPLAY_PERMIT_WAIT: std::time::Duration = std::time::Duration::from_secs(5);

/// Separate admission limits for expensive reads and bookmark replay.
/// Clones share capacity. A long replay holds its permit across pages
/// without taking slots away from ordinary heavy reads.
#[derive(Debug, Clone)]
pub struct ReaderIsolation {
    heavy_budget: Arc<Semaphore>,
    active_heavy: Arc<AtomicUsize>,
    shed_total: Arc<AtomicUsize>,
    replays: Arc<Semaphore>,
    max_replays: usize,
    replay_wait: std::time::Duration,
    replays_shed: Arc<AtomicUsize>,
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
            replays: Arc::new(Semaphore::new(MAX_CONCURRENT_REPLAYS)),
            max_replays: MAX_CONCURRENT_REPLAYS,
            replay_wait: REPLAY_PERMIT_WAIT,
            replays_shed: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Bound concurrent replays to `n`, each extra one waiting up to `wait` for a slot.
    pub fn with_max_replays(mut self, n: usize, wait: std::time::Duration) -> Self {
        self.replay_wait = wait;
        self.max_replays = n.max(1);
        self.replays = Arc::new(Semaphore::new(self.max_replays));
        self
    }

    /// A slot to stream one bookmark replay, waiting up to the configured wait;
    /// `None` (counted as shed) when every slot stays busy.
    pub async fn replay_permit(&self) -> Option<OwnedSemaphorePermit> {
        let permit =
            tokio::time::timeout(self.replay_wait, self.replays.clone().acquire_owned()).await;
        match permit {
            Ok(Ok(p)) => Some(p),
            _ => {
                self.replays_shed.fetch_add(1, Ordering::Relaxed);
                None
            }
        }
    }

    pub fn replays_active(&self) -> usize {
        self.max_replays
            .saturating_sub(self.replays.available_permits())
    }

    pub fn replays_shed(&self) -> u64 {
        self.replays_shed.load(Ordering::Relaxed) as u64
    }

    /// Run the future only if a permit is immediately available. An overloaded
    /// reader returns an error without polling `work` or adding it to a backlog.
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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn replays_are_bounded_and_shed_after_waiting() {
        let readers =
            ReaderIsolation::default().with_max_replays(2, std::time::Duration::from_millis(20));
        let a = readers.replay_permit().await.unwrap();
        let _b = readers.replay_permit().await.unwrap();
        assert_eq!(readers.replays_active(), 2);
        assert!(readers.replay_permit().await.is_none());
        assert_eq!(readers.replays_shed(), 1);
        drop(a);
        assert!(readers.replay_permit().await.is_some());
    }
}
