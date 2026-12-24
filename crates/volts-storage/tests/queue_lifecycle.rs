//! Lease identity, expiry, retries and durable acknowledgment tokens.

use volts_storage::queue::{DurableQueue, QueueItem};
use volts_storage::{AckOutcome, WorkQueue, WorkQueueConfig};

fn item(id: &str, priority: u8, eligible_at_ns: u64) -> QueueItem {
    QueueItem {
        id: id.into(),
        queue: "orders".into(),
        priority,
        enqueue_offset: 1,
        eligible_at_ns,
        payload_digest: format!("order-{id}"),
        attempts: 0,
    }
}

fn config() -> WorkQueueConfig {
    WorkQueueConfig {
        visibility_timeout_ns: 10,
        max_attempts: 2,
        dlq_name: "failed-orders".into(),
    }
}

#[test]
fn eligibility_and_unique_item_ids_take_precedence_over_priority() {
    let mut queue = DurableQueue::default();
    queue.enqueue(item("future", 0, 20));
    queue.enqueue(item("urgent", 1, 0));
    queue.enqueue(item("urgent", 1, 0));
    queue.enqueue(item("normal", 2, 0));
    assert!(queue.claim_eligible("a", 1, 10, 0).is_empty());
    let first = queue.claim_eligible("a", 1, 10, 4);
    assert_eq!(
        first.iter().map(|l| l.item_id.as_str()).collect::<Vec<_>>(),
        ["urgent", "normal"]
    );
    assert!(!queue.ack("urgent", "other", first[0].nonce));
    assert!(queue.ack("urgent", "a", first[0].nonce));
    assert!(queue.claim_eligible("other", 2, 19, 4).is_empty());
    let ready = queue.claim_eligible("other", 2, 20, 4);
    assert_eq!(ready.len(), 1);
    assert_eq!(ready[0].item_id, "future");
}

#[test]
fn only_the_current_lease_can_be_renewed_or_acked_after_expiry() {
    let mut q = WorkQueue::new(config());
    q.enqueue(item("job", 0, 0));
    let original = q.receive("a", 1, 1, 1).remove(0);
    assert!(!q.renew_lease("b", "job", original.nonce, 9));
    assert!(!q.nack("a", "job", original.nonce + 1, 9));
    assert!(q.renew_lease("a", "job", original.nonce, 9));
    assert!(q.receive("b", 2, 18, 1).is_empty());
    let retry = q.receive("b", 2, 19, 1).remove(0);
    assert_eq!((retry.epoch, retry.leased_at_ns), (2, 19));
    assert_eq!(q.ack("a", "job", original.nonce), AckOutcome::StaleRejected);
    assert_eq!(q.ack("b", "job", retry.nonce), AckOutcome::Accepted);
    let persisted = serde_json::to_vec(&q.snapshot()).unwrap();
    let mut restored = WorkQueue::restore(serde_json::from_slice(&persisted).unwrap(), config());
    assert_eq!(
        restored.ack("b", "job", retry.nonce),
        AckOutcome::DuplicateOk
    );
    assert_eq!(restored.stats().acked, 1);
    assert_eq!(restored.stats().stale_acks, 1);
    assert!(restored.reconcile(1));
    assert!(!restored.reconcile(2));
    restored.enqueue(item("job", 0, 0));
    assert!(restored.receive("c", 3, 100, 1).is_empty());
}

#[test]
fn both_explicit_and_expired_retries_reach_the_named_dead_letter_queue_once() {
    for expire in [false, true] {
        let mut q = WorkQueue::new(config());
        q.enqueue(item("job", 1, 1));
        let lease = q.receive("first", 1, 1, 1).remove(0);
        assert!(q.nack("first", "job", lease.nonce, 2));
        let retry = q.receive("second", 2, 2, 1).remove(0);
        if expire {
            q.expire_leases(12);
        } else {
            assert!(q.nack("second", "job", retry.nonce, 3));
        }
        q.expire_leases(30);
        assert!(q.receive("later", 3, 30, 1).is_empty());
        assert_eq!(q.stats().dead_lettered, 1);
        assert_eq!(q.stats().nacked, if expire { 1 } else { 2 });
        assert_eq!(q.dlq().len(), 1);
        assert_eq!(q.dlq()[0].queue, "failed-orders");
        assert_eq!(q.dlq()[0].attempts, 2);
        assert!(q.reconcile(1));
    }
}

#[test]
fn terminating_a_consumer_releases_only_its_leases() {
    let mut q = WorkQueue::new(config());
    q.enqueue(item("first", 0, 0));
    q.enqueue(item("second", 1, 0));
    let a = q.receive("a", 1, 10, 1).remove(0);
    let b = q.receive("b", 1, 10, 1).remove(0);
    q.kill_consumer("a", 11);
    assert!(q.receive("a", 2, 11, 2).is_empty());
    let replacement = q.receive("c", 3, 11, 2);
    assert_eq!(replacement.len(), 1);
    assert_eq!(replacement[0].item_id, a.item_id);
    assert_eq!(q.ack("b", &b.item_id, b.nonce), AckOutcome::Accepted);
    assert!(!q.simultaneous_lease_violation());
    let mut snapshot = q.snapshot();
    snapshot.leases.push(snapshot.leases[0].clone());
    assert!(WorkQueue::restore(snapshot, config()).simultaneous_lease_violation());
}
