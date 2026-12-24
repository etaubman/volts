//! Bounded-memory burst tests for SOW hold queues (Wave 9).

use volts_instrument::wave9::{BoundedBurstQueue, BurstOffer};

#[test]
fn wave9_sow_burst_never_grows_past_capacity() {
    let cap = 128;
    let mut q = BoundedBurstQueue::with_capacity(cap);
    for i in 0..50_000u64 {
        match q.offer_drop_oldest(i) {
            BurstOffer::Accepted | BurstOffer::DroppedOldest => {}
            BurstOffer::RejectedFull => panic!("drop_oldest policy must not reject"),
        }
        assert!(
            q.len() <= cap,
            "depth {} exceeded cap {} at i={i}",
            q.len(),
            cap
        );
    }
    assert!(q.max_depth_seen() <= cap);
    let (accepted, dropped, rejected) = q.counters();
    assert!(accepted > 0);
    assert!(dropped > 0);
    assert_eq!(rejected, 0);
}

#[test]
fn wave9_reject_policy_bounds_memory() {
    let cap = 64;
    let mut q = BoundedBurstQueue::with_capacity(cap);
    for i in 0..10_000u64 {
        let _ = q.offer_reject(i);
        assert!(q.len() <= cap);
    }
    let (_, _, rejected) = q.counters();
    assert!(rejected > 0);
}
