//! Bounded SPSC/MPSC rings with credit accounting (Addendum X03).

use std::cell::UnsafeCell;
use std::mem::MaybeUninit;
use std::sync::atomic::{AtomicUsize, Ordering};

const CACHE_PAD: usize = 64;

#[derive(Debug, Clone, Copy)]
pub struct ChannelError;

/// Bounded ring for one producer and one consumer. Capacities 1, 2, 3 and
/// powers of two are supported.
///
/// Only one thread may call `push` at a time and only one may call `pop`.
/// The counters publish completed operations but do not reserve a slot for
/// competing callers. Use [`MpscBounded`] for multiple producers.
pub struct SpscRing<T, const N: usize> {
    buffer: [UnsafeCell<MaybeUninit<T>>; N],
    head: AtomicUsize,
    tail: AtomicUsize,
    _pad0: [u8; CACHE_PAD],
}

unsafe impl<T: Send, const N: usize> Send for SpscRing<T, N> {}
unsafe impl<T: Send, const N: usize> Sync for SpscRing<T, N> {}

impl<T, const N: usize> SpscRing<T, N> {
    pub fn try_new() -> Result<Self, ChannelError> {
        if !supported_capacity(N) {
            return Err(ChannelError);
        }
        Ok(Self {
            buffer: std::array::from_fn(|_| UnsafeCell::new(MaybeUninit::uninit())),
            head: AtomicUsize::new(0),
            tail: AtomicUsize::new(0),
            _pad0: [0; CACHE_PAD],
        })
    }

    pub fn push(&self, value: T) -> Result<(), T> {
        let tail = self.tail.load(Ordering::Acquire);
        let head = self.head.load(Ordering::Acquire);
        if tail.wrapping_sub(head) >= N {
            return Err(value);
        }
        let idx = tail % N;
        unsafe {
            (*self.buffer[idx].get()).write(value);
        }
        // Publish the initialized slot to the consumer’s acquire load of tail.
        self.tail.store(tail.wrapping_add(1), Ordering::Release);
        Ok(())
    }

    pub fn pop(&self) -> Option<T> {
        let head = self.head.load(Ordering::Acquire);
        let tail = self.tail.load(Ordering::Acquire);
        if head == tail {
            return None;
        }
        let idx = head % N;
        let value = unsafe { (*self.buffer[idx].get()).assume_init_read() };
        // The producer may reuse this slot once it observes the new head.
        self.head.store(head.wrapping_add(1), Ordering::Release);
        Some(value)
    }

    /// Sample the two counters independently. During concurrent activity this
    /// is an observation for diagnostics, never a reservation of available space.
    pub fn len(&self) -> usize {
        self.tail
            .load(Ordering::Acquire)
            .wrapping_sub(self.head.load(Ordering::Acquire))
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl<T, const N: usize> Drop for SpscRing<T, N> {
    fn drop(&mut self) {
        // MaybeUninit cannot drop the occupied slots for us.
        while self.pop().is_some() {}
    }
}

fn supported_capacity(n: usize) -> bool {
    n == 1 || n == 2 || n == 3 || n.is_power_of_two()
}

/// Mutex-protected queue with one credit per free slot. Queue operations
/// check capacity under the lock so competing senders cannot spend one credit
/// twice.
#[derive(Debug)]
pub struct MpscBounded<T> {
    inner: std::sync::Mutex<std::collections::VecDeque<T>>,
    capacity: usize,
    credits: AtomicUsize,
    returned: AtomicUsize,
}

impl<T> MpscBounded<T> {
    pub fn new(capacity: usize) -> Result<Self, ChannelError> {
        if !supported_capacity(capacity) {
            return Err(ChannelError);
        }
        Ok(Self {
            inner: std::sync::Mutex::new(std::collections::VecDeque::with_capacity(capacity)),
            capacity,
            credits: AtomicUsize::new(capacity),
            returned: AtomicUsize::new(0),
        })
    }

    pub fn try_send(&self, value: T) -> Result<(), T> {
        let mut guard = self.inner.lock().unwrap();
        if guard.len() >= self.capacity {
            return Err(value);
        }
        guard.push_back(value);
        self.credits.fetch_sub(1, Ordering::AcqRel);
        Ok(())
    }

    pub fn recv(&self) -> Option<T> {
        let mut guard = self.inner.lock().unwrap();
        let v = guard.pop_front()?;
        self.returned.fetch_add(1, Ordering::AcqRel);
        self.credits.fetch_add(1, Ordering::AcqRel);
        Some(v)
    }
}

fn exercise_spsc<const N: usize>() -> anyhow::Result<()> {
    let ring = SpscRing::<u64, N>::try_new().map_err(|_| anyhow::anyhow!("spsc new"))?;
    for i in 0..N.min(8) as u64 {
        ring.push(i).map_err(|_| anyhow::anyhow!("spsc push"))?;
        assert_eq!(ring.pop(), Some(i));
    }
    Ok(())
}

pub fn verify_x03() -> anyhow::Result<()> {
    verify_channels(10_000_000)
}

fn verify_channels(events: u64) -> anyhow::Result<()> {
    exercise_spsc::<1>().map_err(|_| anyhow::anyhow!("X03 spsc 1"))?;
    exercise_spsc::<2>().map_err(|_| anyhow::anyhow!("X03 spsc 2"))?;
    exercise_spsc::<3>().map_err(|_| anyhow::anyhow!("X03 spsc 3"))?;
    exercise_spsc::<1024>().map_err(|_| anyhow::anyhow!("X03 spsc 1024"))?;

    for cap in [1usize, 2, 3, 1024] {
        let mpsc = MpscBounded::<u64>::new(cap).map_err(|_| anyhow::anyhow!("X03 mpsc {cap}"))?;
        for i in 0..cap.min(8) {
            mpsc.try_send(i as u64)
                .map_err(|_| anyhow::anyhow!("X03 send"))?;
        }
        let mut got = 0u64;
        while let Some(v) = mpsc.recv() {
            got += 1;
            let _ = v;
        }
        if got as usize != cap.min(8) {
            anyhow::bail!("X03 FAIL: mpsc cap {cap} got {got}");
        }
    }
    if SpscRing::<u8, 5>::try_new().ok().is_some() {
        anyhow::bail!("X03 FAIL: capacity 5 should be refused");
    }

    let ring = SpscRing::<u64, 1024>::try_new().map_err(|_| anyhow::anyhow!("X03 ring"))?;
    let mut sum = 0u64;
    for i in 0..events {
        while ring.push(i).is_err() {
            if let Some(v) = ring.pop() {
                sum = sum.wrapping_add(v);
            }
        }
    }
    let mut popped = 0u64;
    while let Some(v) = ring.pop() {
        popped += 1;
        sum = sum.wrapping_add(v);
    }
    if sum != events * (events - 1) / 2 {
        anyhow::bail!("X03 FAIL: spsc sum mismatch");
    }
    if popped == 0 {
        anyhow::bail!("X03 FAIL: spsc popped zero");
    }

    let mpsc = MpscBounded::<u64>::new(1024).map_err(|_| anyhow::anyhow!("X03 mpsc"))?;
    for i in 0..events {
        while mpsc.try_send(i).is_err() {
            let _ = mpsc.recv();
        }
    }
    while mpsc.recv().is_some() {}
    let returned = mpsc.returned.load(Ordering::Acquire) as u64;
    if returned != events {
        anyhow::bail!("X03 FAIL: credit mismatch returned={returned}");
    }

    println!("X03 PASS spsc={popped} mpsc={returned}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn gate_exercises_wraparound_and_returns_every_credit() {
        verify_channels(4097).unwrap();
    }

    #[test]
    fn spsc_preserves_order_and_releases_queued_values_when_dropped() {
        assert!(SpscRing::<u8, 0>::try_new().is_err());
        let sentinel = Arc::new(7);
        let ring = SpscRing::<_, 3>::try_new().unwrap();
        assert!(ring.is_empty());
        for value in 1..=3 {
            ring.push(Arc::new(value)).unwrap();
        }
        assert_eq!(ring.len(), 3);
        let refused = ring.push(sentinel.clone()).unwrap_err();
        assert_eq!(ring.pop().as_deref(), Some(&1));
        ring.push(refused).unwrap();
        assert_eq!(ring.pop().as_deref(), Some(&2));
        assert_eq!(ring.pop().as_deref(), Some(&3));
        assert_eq!(ring.len(), 1);
        drop(ring);
        assert_eq!(Arc::strong_count(&sentinel), 1);
    }

    #[test]
    fn concurrent_producers_do_not_overspend_or_leak_credits() {
        assert!(MpscBounded::<u8>::new(7).is_err());
        let queue = MpscBounded::new(8).unwrap();
        std::thread::scope(|scope| {
            for i in 0..8 {
                let q = &queue;
                scope.spawn(move || q.try_send(i).unwrap());
            }
        });
        assert_eq!(queue.try_send(9), Err(9));
        assert_eq!(queue.credits.load(Ordering::Acquire), 0);
        let mut items: Vec<_> = std::iter::from_fn(|| queue.recv()).collect();
        items.sort_unstable();
        assert_eq!(items, (0..8).collect::<Vec<_>>());
        assert_eq!(queue.credits.load(Ordering::Acquire), 8);
        assert_eq!(queue.returned.load(Ordering::Acquire), 8);
    }
}
