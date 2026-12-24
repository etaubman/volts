//! Bounded-memory burst verifier for high-rate SOW streams (Wave 9).

use std::collections::VecDeque;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BurstOffer {
    Accepted,
    DroppedOldest,
    RejectedFull,
}

/// Fixed-capacity queue used to model subscriber/SOW hold paths under burst load.
#[derive(Debug)]
pub struct BoundedBurstQueue<T> {
    cap: usize,
    inner: VecDeque<T>,
    accepted: u64,
    dropped: u64,
    rejected: u64,
    max_depth: usize,
}

impl<T> BoundedBurstQueue<T> {
    pub fn with_capacity(cap: usize) -> Self {
        Self {
            cap: cap.max(1),
            inner: VecDeque::with_capacity(cap.min(1024)),
            accepted: 0,
            dropped: 0,
            rejected: 0,
            max_depth: 0,
        }
    }

    pub fn capacity(&self) -> usize {
        self.cap
    }

    pub fn len(&self) -> usize {
        self.inner.len()
    }

    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    pub fn max_depth_seen(&self) -> usize {
        self.max_depth
    }

    pub fn offer_drop_oldest(&mut self, item: T) -> BurstOffer {
        if self.inner.len() >= self.cap {
            let _ = self.inner.pop_front();
            self.dropped += 1;
        }
        self.inner.push_back(item);
        self.accepted += 1;
        self.max_depth = self.max_depth.max(self.inner.len());
        if self.dropped > 0 {
            BurstOffer::DroppedOldest
        } else {
            BurstOffer::Accepted
        }
    }

    pub fn offer_reject(&mut self, item: T) -> BurstOffer {
        if self.inner.len() >= self.cap {
            self.rejected += 1;
            std::mem::drop(item);
            return BurstOffer::RejectedFull;
        }
        self.inner.push_back(item);
        self.accepted += 1;
        self.max_depth = self.max_depth.max(self.inner.len());
        BurstOffer::Accepted
    }

    pub fn counters(&self) -> (u64, u64, u64) {
        (self.accepted, self.dropped, self.rejected)
    }
}

/// Return the peak depth of an initially empty queue offered a burst without draining.
pub fn verify_bounded_burst<F>(burst_len: usize, mut push: F) -> usize
where
    F: FnMut(usize) -> BurstOffer,
{
    let mut depth = 0usize;
    for i in 0..burst_len {
        if push(i) == BurstOffer::Accepted {
            depth += 1;
        }
    }
    depth
}
