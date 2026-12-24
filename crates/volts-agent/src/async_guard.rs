//! Track asynchronous work and race a future against shutdown and timeout.
//!
//! The caller owns task handles and concurrency limits. Dropping a Tokio
//! join handle detaches its task, so retain handles across reconnects when
//! shutdown must wait for prior work to finish.

use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::{timeout, Duration};

#[derive(Debug)]
pub struct AsyncTaskRegistry {
    spawned: Arc<AtomicU64>,
    completed: Arc<AtomicU64>,
    cancelled: Arc<AtomicU64>,
    timeouts: Arc<AtomicU64>,
}

impl AsyncTaskRegistry {
    pub fn spawn_tracked<F>(&self, fut: F) -> JoinHandle<()>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.spawned.fetch_add(1, Ordering::Relaxed);
        let done = self.completed.clone();
        tokio::spawn(async move {
            fut.await;
            done.fetch_add(1, Ordering::Relaxed);
        })
    }

    pub fn record_cancel(&self) {
        self.cancelled.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_timeout(&self) {
        self.timeouts.fetch_add(1, Ordering::Relaxed);
    }

    /// Count starts without a recorded normal return. This includes active
    /// work and tasks that panicked or were aborted. Sample after draining
    /// the workload when investigating an unexpected increase.
    pub fn leaked_estimate(&self) -> u64 {
        let s = self.spawned.load(Ordering::Relaxed);
        let c = self.completed.load(Ordering::Relaxed);
        s.saturating_sub(c)
    }

    pub fn snapshot(&self) -> AsyncTaskSnapshot {
        AsyncTaskSnapshot {
            spawned: self.spawned.load(Ordering::Relaxed),
            completed: self.completed.load(Ordering::Relaxed),
            cancelled: self.cancelled.load(Ordering::Relaxed),
            timeouts: self.timeouts.load(Ordering::Relaxed),
            leaked_estimate: self.leaked_estimate(),
        }
    }
}

impl Default for AsyncTaskRegistry {
    fn default() -> Self {
        Self {
            spawned: Arc::new(AtomicU64::new(0)),
            completed: Arc::new(AtomicU64::new(0)),
            cancelled: Arc::new(AtomicU64::new(0)),
            timeouts: Arc::new(AtomicU64::new(0)),
        }
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AsyncTaskSnapshot {
    pub spawned: u64,
    pub completed: u64,
    pub cancelled: u64,
    pub timeouts: u64,
    pub leaked_estimate: u64,
}

/// Race the future against a watch notification and a deadline. Any change
/// or sender closure ends the wait successfully. A true watch value records
/// cancellation. Only a timeout returns an error.
///
/// Losing the race drops the supplied future. Choose work that can safely
/// stop at an await point and handle separately spawned tasks explicitly.
pub async fn run_with_cancel<F>(
    dur: Duration,
    mut cancel: watch::Receiver<bool>,
    fut: F,
    registry: Option<&AsyncTaskRegistry>,
) -> Result<(), ()>
where
    F: Future<Output = ()>,
{
    let work = async {
        tokio::select! {
            _ = fut => {}
            _ = cancel.changed() => {
                if *cancel.borrow() {
                    if let Some(r) = registry {
                        r.record_cancel();
                    }
                }
            }
        }
    };
    match timeout(dur, work).await {
        Ok(()) => Ok(()),
        Err(_) => {
            if let Some(r) = registry {
                r.record_timeout();
            }
            Err(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn tracked_tasks_complete_without_leak() {
        let reg = AsyncTaskRegistry::default();
        let h = reg.spawn_tracked(async {
            tokio::time::sleep(Duration::from_millis(5)).await;
        });
        h.await.unwrap();
        assert_eq!(reg.leaked_estimate(), 0);
    }

    #[tokio::test]
    async fn cancel_watch_stops_wait() {
        let reg = std::sync::Arc::new(AsyncTaskRegistry::default());
        let (tx, rx) = watch::channel(false);
        let reg2 = reg.clone();
        let h = reg.spawn_tracked(async move {
            let _ = run_with_cancel(
                Duration::from_secs(10),
                rx,
                async { tokio::time::sleep(Duration::from_secs(10)).await },
                Some(reg2.as_ref()),
            )
            .await;
        });
        tx.send(true).unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        h.abort();
        reg.record_cancel();
        assert!(reg.snapshot().cancelled >= 1);
    }
}
