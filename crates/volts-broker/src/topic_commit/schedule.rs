//! Bounded wait strategy for a *dedicated* topic thread. The channel remains
//! the only source of truth. Polling never reserves a slot or postpones a
//! ready receive. An idle topic blocks on the normal Tokio wake path.
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;

const HOT_GAP: Duration = Duration::from_micros(200);
const WARM_RECEIVES: u8 = 4;

#[derive(Default)]
#[repr(align(128))]
pub(super) struct WaitCounts {
    pub(super) hits: AtomicU64,
    pub(super) misses: AtomicU64,
}

pub(super) struct OwnerWait {
    budget: Duration,
    last: Option<Instant>,
    heat: u8,
}

impl OwnerWait {
    pub(super) fn new(budget: Duration) -> Self {
        Self {
            budget,
            last: None,
            heat: 0,
        }
    }

    fn hot(&mut self, now: Instant) -> bool {
        let recent = self
            .last
            .replace(now)
            .is_some_and(|last| now.duration_since(last) <= HOT_GAP);
        self.heat = if recent {
            self.heat.saturating_add(1).min(WARM_RECEIVES)
        } else {
            0
        };
        self.heat == WARM_RECEIVES
    }

    pub(super) fn before_receive<T>(&mut self, queue: &mpsc::Receiver<T>, counts: &WaitCounts) {
        if self.budget.is_zero() {
            return;
        }
        let start = Instant::now();
        if !self.hot(start) || !queue.is_empty() || queue.is_closed() {
            return;
        }
        loop {
            std::hint::spin_loop();
            if !queue.is_empty() {
                counts.hits.fetch_add(1, Ordering::Relaxed);
                return;
            }
            if start.elapsed() >= self.budget || queue.is_closed() {
                counts.misses.fetch_add(1, Ordering::Relaxed);
                // Back off on misses. A cold topic never continuously polls.
                self.heat = self.heat.saturating_sub(2);
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cold_idle_ready_and_closed_receivers_do_not_spin() {
        let t = Instant::now();
        let mut wait = OwnerWait::new(Duration::from_micros(5));
        for _ in 0..WARM_RECEIVES {
            assert!(!wait.hot(t));
        }
        assert!(wait.hot(t));
        assert!(!wait.hot(t + HOT_GAP * 2));
        let counts = WaitCounts::default();
        let (tx, mut rx) = mpsc::channel(1);
        tx.try_send(7).unwrap();
        for _ in 0..8 {
            wait.before_receive(&rx, &counts);
        }
        assert_eq!(rx.try_recv(), Ok(7));
        drop(tx);
        for _ in 0..8 {
            wait.before_receive(&rx, &counts);
        }
        assert_eq!(counts.hits.load(Ordering::Relaxed), 0);
        assert_eq!(counts.misses.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn late_arrival_after_budget_expiry_uses_standard_receive() {
        let (tx, mut rx) = mpsc::channel(1);
        let mut wait = OwnerWait::new(Duration::from_micros(1));
        let counts = WaitCounts::default();
        // Drive consecutive turns without sleeping a thread.
        for _ in 0..100 {
            wait.before_receive(&rx, &counts);
            if counts.misses.load(Ordering::Relaxed) > 0 {
                break;
            }
        }
        assert_eq!(counts.misses.load(Ordering::Relaxed), 1);
        assert!(wait.heat < WARM_RECEIVES);
        let send = async {
            tokio::task::yield_now().await;
            tx.send(42).await.unwrap();
        };
        let (_, value) = tokio::join!(send, rx.recv());
        assert_eq!(value, Some(42));
    }
}
