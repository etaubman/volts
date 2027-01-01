//! Per-engine complete-cut change signal for Desk Performance track B.
//!
//! The watch value is a generation, incarnation and committed head. It never
//! carries an application row. Publication happens only after a complete
//! install, and only while at least one receiver is attached.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

use tokio::sync::watch;

/// Latest complete visible position for one engine incarnation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommitHead {
    pub generation: String,
    pub incarnation: u64,
    pub head: u64,
    pub invalidated: bool,
}

impl CommitHead {
    pub fn live(generation: impl Into<String>, incarnation: u64, head: u64) -> Self {
        Self {
            generation: generation.into(),
            incarnation,
            head,
            invalidated: false,
        }
    }

    fn closed(generation: impl Into<String>, incarnation: u64, head: u64) -> Self {
        Self {
            generation: generation.into(),
            incarnation,
            head,
            invalidated: true,
        }
    }
}

/// Counters collected while a signal is installed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CommitSignalStats {
    pub publications: u64,
    pub listeners: usize,
    pub wake_fanout: u64,
    pub coalesced: u64,
}

struct CommitSignal {
    tx: watch::Sender<CommitHead>,
    listeners: Arc<AtomicUsize>,
    publications: AtomicU64,
    wake_fanout: AtomicU64,
    coalesced: AtomicU64,
}

/// Receiver that decrements the engine listener count on drop.
pub struct CommitWakeReceiver {
    rx: watch::Receiver<CommitHead>,
    listeners: Arc<AtomicUsize>,
}

impl CommitWakeReceiver {
    pub fn current(&self) -> CommitHead {
        self.rx.borrow().clone()
    }

    pub fn mark_seen(&mut self) -> CommitHead {
        self.rx.borrow_and_update().clone()
    }

    pub async fn changed(&mut self) -> Result<CommitHead, CommitHead> {
        match self.rx.changed().await {
            Ok(()) => Ok(self.rx.borrow_and_update().clone()),
            Err(_) => Err(self.rx.borrow().clone()),
        }
    }

    pub fn has_changed(&self) -> bool {
        self.rx.has_changed().unwrap_or(true)
    }
}

impl Drop for CommitWakeReceiver {
    fn drop(&mut self) {
        self.listeners.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Lazy engine-side state. The signal is created on first registration.
#[derive(Default)]
pub struct EngineCommitWake {
    signal: Option<CommitSignal>,
    incarnation: u64,
    hold: u32,
    suppress: u32,
    pending: Option<u64>,
    #[cfg(test)]
    probes: Vec<u64>,
}

impl EngineCommitWake {
    pub fn new() -> Self {
        Self {
            incarnation: 1,
            ..Self::default()
        }
    }

    pub fn incarnation(&self) -> u64 {
        self.incarnation
    }

    pub fn stats(&self) -> CommitSignalStats {
        match &self.signal {
            Some(signal) => CommitSignalStats {
                publications: signal.publications.load(Ordering::Relaxed),
                listeners: signal.listeners.load(Ordering::Acquire),
                wake_fanout: signal.wake_fanout.load(Ordering::Relaxed),
                coalesced: signal.coalesced.load(Ordering::Relaxed),
            },
            None => CommitSignalStats::default(),
        }
    }

    pub fn listener_count(&self) -> usize {
        self.signal
            .as_ref()
            .map(|signal| signal.listeners.load(Ordering::Acquire))
            .unwrap_or(0)
    }

    /// Install the sender if needed and observe the current head under the
    /// same exclusive engine access that publishes later cuts.
    pub fn register(&mut self, generation: &str, head: u64) -> (CommitWakeReceiver, CommitHead) {
        self.ensure_signal(generation, head);
        let signal = self.signal.as_mut().expect("signal installed");
        signal.listeners.fetch_add(1, Ordering::AcqRel);
        let current = signal.tx.borrow().clone();
        let rx = CommitWakeReceiver {
            rx: signal.tx.subscribe(),
            listeners: signal.listeners.clone(),
        };
        (rx, current)
    }

    pub fn begin_hold(&mut self) {
        self.hold = self.hold.saturating_add(1);
    }

    pub fn end_hold(&mut self, generation: &str, head: u64) {
        self.hold = self.hold.saturating_sub(1);
        if self.hold == 0 {
            self.flush_pending(generation, head);
        }
    }

    pub fn begin_transaction(&mut self) {
        self.suppress = self.suppress.saturating_add(1);
    }

    pub fn end_transaction(&mut self, generation: &str, head: u64) {
        self.suppress = self.suppress.saturating_sub(1);
        self.note_complete(generation, head);
    }

    /// Record a complete visible head. Interior transaction members and
    /// in-hold updates stay pending until the outer boundary.
    pub fn note_complete(&mut self, generation: &str, head: u64) {
        if self.suppress > 0 {
            return;
        }
        if self.hold > 0 {
            if self.pending.is_some() {
                if let Some(signal) = &self.signal {
                    signal.coalesced.fetch_add(1, Ordering::Relaxed);
                }
            }
            self.pending = Some(head);
            return;
        }
        self.publish(generation, head);
    }

    /// Replace the incarnation. Old receivers observe invalidation and must
    /// not reuse a cursor against the replacement.
    pub fn invalidate(&mut self, generation: &str, head: u64) {
        self.incarnation = self.incarnation.saturating_add(1);
        self.pending = None;
        self.hold = 0;
        self.suppress = 0;
        if let Some(signal) = self.signal.take() {
            let closed = CommitHead::closed(generation, self.incarnation.saturating_sub(1), head);
            let _ = signal.tx.send(closed);
        }
    }

    fn flush_pending(&mut self, generation: &str, head: u64) {
        if self.suppress > 0 {
            return;
        }
        let target = self.pending.take().unwrap_or(head);
        self.publish(generation, target.max(head));
    }

    fn ensure_signal(&mut self, generation: &str, head: u64) {
        if self.signal.is_some() {
            self.teardown_if_idle();
        }
        if self.signal.is_none() {
            let (tx, _) = watch::channel(CommitHead::live(generation, self.incarnation, head));
            self.signal = Some(CommitSignal {
                tx,
                listeners: Arc::new(AtomicUsize::new(0)),
                publications: AtomicU64::new(0),
                wake_fanout: AtomicU64::new(0),
                coalesced: AtomicU64::new(0),
            });
        }
    }

    fn teardown_if_idle(&mut self) {
        if self.listener_count() == 0 {
            self.signal = None;
            self.pending = None;
        }
    }

    #[cfg(test)]
    pub fn record_probe(&mut self) {
        let visible = self
            .signal
            .as_ref()
            .map(|signal| signal.tx.borrow().head)
            .unwrap_or(0);
        self.probes.push(visible);
    }

    #[cfg(test)]
    pub fn take_probes(&mut self) -> Vec<u64> {
        std::mem::take(&mut self.probes)
    }

    fn publish(&mut self, generation: &str, head: u64) {
        self.teardown_if_idle();
        let Some(signal) = &self.signal else {
            return;
        };
        if signal.listeners.load(Ordering::Acquire) == 0 {
            return;
        }
        let next = CommitHead::live(generation, self.incarnation, head);
        if *signal.tx.borrow() == next {
            return;
        }
        let listeners = signal.listeners.load(Ordering::Acquire) as u64;
        signal.publications.fetch_add(1, Ordering::Relaxed);
        signal.wake_fanout.fetch_add(listeners, Ordering::Relaxed);
        let _ = signal.tx.send(next);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_registration_observes_the_current_head() {
        let mut wake = EngineCommitWake::new();
        let (_rx, head) = wake.register("g", 4);
        assert_eq!(head.head, 4);
        assert_eq!(head.generation, "g");
        assert!(!head.invalidated);
        assert_eq!(wake.listener_count(), 1);
    }

    #[test]
    fn no_listener_publish_is_a_fast_path() {
        let mut wake = EngineCommitWake::new();
        wake.note_complete("g", 1);
        assert_eq!(wake.stats().publications, 0);
        assert!(wake.signal.is_none());
    }

    #[tokio::test]
    async fn last_drop_tears_down_and_invalidation_closes_receivers() {
        let mut wake = EngineCommitWake::new();
        let (mut rx, _) = wake.register("g", 0);
        wake.note_complete("g", 1);
        assert_eq!(rx.changed().await.unwrap().head, 1);
        wake.invalidate("g2", 0);
        let closed = rx.changed().await.unwrap();
        assert!(closed.invalidated);
        drop(rx);
        assert_eq!(wake.listener_count(), 0);
        let (_rx2, head) = wake.register("g2", 0);
        assert_eq!(head.incarnation, 2);
        assert_eq!(head.generation, "g2");
    }
}
