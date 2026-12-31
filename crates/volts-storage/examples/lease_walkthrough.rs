//! Local lease, nack, stale ack and duplicate ack on an in-process work queue.

use volts_storage::{
    queue::QueueItem,
    AckOutcome, WorkQueue, WorkQueueConfig,
};

fn main() {
    let mut queue = WorkQueue::new(WorkQueueConfig::default());
    let now = 1_000_000_000_u64;
    queue.enqueue(QueueItem {
        id: "report-42".into(),
        queue: "reports".into(),
        priority: 0,
        enqueue_offset: 1,
        eligible_at_ns: now,
        payload_digest: "sample-42".into(),
        attempts: 0,
    });

    let a = queue.receive("worker-a", 1, now, 1).pop().unwrap();
    assert!(queue.receive("worker-b", 1, now + 1, 1).is_empty());
    assert!(queue.nack("worker-a", &a.item_id, a.nonce, now + 2));

    let b = queue.receive("worker-b", 1, now + 3, 1).pop().unwrap();
    assert_eq!(
        queue.ack("worker-a", &a.item_id, a.nonce),
        AckOutcome::StaleRejected
    );
    assert_eq!(
        queue.ack("worker-b", &b.item_id, b.nonce),
        AckOutcome::Accepted
    );
    assert_eq!(
        queue.ack("worker-b", &b.item_id, b.nonce),
        AckOutcome::DuplicateOk
    );
    println!("{:?}", queue.stats());
}
