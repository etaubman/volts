//! Durable work-queue service (F9 / V21): leases, visibility, retries, DLQ, idempotent acks.

use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap, HashSet};

use serde::{Deserialize, Serialize};

use crate::queue::{DurableQueue, Lease, QueueItem};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkQueueSnapshot {
    pub leases: Vec<Lease>,
    pub acknowledged: HashSet<String>,
    #[serde(default)]
    pub pending: Vec<QueueItem>,
    /// Full queue records for items currently leased (not present in `pending`).
    #[serde(default)]
    pub in_flight: Vec<QueueItem>,
    pub dlq: Vec<QueueItem>,
    pub attempts: HashMap<String, u32>,
    pub ack_tokens: HashSet<String>,
    #[serde(default)]
    pub lease_expiry: HashMap<String, u64>,
    #[serde(default)]
    pub dead_consumers: HashSet<String>,
    pub stats: WorkQueueStats,
    pub ledger_accepted: u64,
    /// Monotonic counter bumped on every lease/backlog mutation (B2 durable snapshot skip).
    #[serde(default)]
    pub mutation_epoch: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WorkQueueStats {
    pub enqueued: u64,
    pub delivered: u64,
    pub acked: u64,
    pub nacked: u64,
    pub dead_lettered: u64,
    pub stale_acks: u64,
}

#[derive(Debug, Clone)]
pub struct WorkQueueConfig {
    pub visibility_timeout_ns: u64,
    pub max_attempts: u32,
    pub dlq_name: String,
}

impl Default for WorkQueueConfig {
    fn default() -> Self {
        Self {
            visibility_timeout_ns: 30_000_000_000,
            max_attempts: 5,
            dlq_name: "dlq".into(),
        }
    }
}

#[derive(Debug, Eq, PartialEq)]
struct ExpiryEntry {
    expiry_ns: u64,
    item_id: String,
}

impl Ord for ExpiryEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .expiry_ns
            .cmp(&self.expiry_ns)
            .then_with(|| other.item_id.cmp(&self.item_id))
    }
}

impl PartialOrd for ExpiryEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[derive(Debug)]
pub struct WorkQueue {
    inner: DurableQueue,
    config: WorkQueueConfig,
    dlq: Vec<QueueItem>,
    item_attempts: HashMap<String, u32>,
    ack_tokens: HashSet<String>,
    lease_expiry: HashMap<String, u64>,
    expiry_heap: BinaryHeap<ExpiryEntry>,
    leases_by_consumer: HashMap<String, HashSet<String>>,
    dead_consumers: HashSet<String>,
    stats: WorkQueueStats,
    mutation_epoch: u64,
    /// Authoritative metadata for every non-acked item (pending, leased, or retrying).
    item_registry: HashMap<String, QueueItem>,
}

impl WorkQueue {
    pub fn new(config: WorkQueueConfig) -> Self {
        Self {
            inner: DurableQueue::default(),
            config,
            dlq: Vec::new(),
            item_attempts: HashMap::new(),
            ack_tokens: HashSet::new(),
            lease_expiry: HashMap::new(),
            expiry_heap: BinaryHeap::new(),
            leases_by_consumer: HashMap::new(),
            dead_consumers: HashSet::new(),
            stats: WorkQueueStats::default(),
            mutation_epoch: 0,
            item_registry: HashMap::new(),
        }
    }

    fn bump_mutation_epoch(&mut self) {
        self.mutation_epoch = self.mutation_epoch.wrapping_add(1);
    }

    pub fn mutation_epoch(&self) -> u64 {
        self.mutation_epoch
    }

    /// Choose a duration for the next receive or renewal. Previously
    /// scheduled deadlines remain in force.
    pub fn set_visibility_timeout_ns(&mut self, duration: u64) {
        self.config.visibility_timeout_ns = duration;
    }

    pub fn attempts_for(&self, id: &str) -> u32 {
        self.item_attempts.get(id).copied().unwrap_or(0)
    }

    pub fn lease_deadline(&self, id: &str) -> Option<u64> {
        self.lease_expiry.get(id).copied()
    }

    /// After replay the prior process can no longer prove any lease is live.
    /// Reuse normal negative acknowledgement and dead-letter decisions.
    pub fn release_after_restart(&mut self, now_ns: u64) {
        let mut leases = self.inner.leases.clone();
        leases.sort_unstable_by_key(|lease| lease.item_id.clone());
        for lease in leases {
            self.nack(&lease.consumer, &lease.item_id, lease.nonce, now_ns);
        }
        self.expiry_heap.clear();
    }

    /// Bound discarded deadline nodes even under repeated early renewals.
    fn compact_deadlines(&mut self) {
        if self.expiry_heap.len() > self.lease_expiry.len().saturating_mul(2) + 128 {
            self.expiry_heap
                .retain(|node| self.lease_expiry.get(&node.item_id) == Some(&node.expiry_ns));
        }
    }

    fn schedule_expiry(&mut self, item_id: &str, expiry_ns: u64) {
        if self.lease_expiry.get(item_id) == Some(&expiry_ns) {
            return;
        }
        self.compact_deadlines();
        self.lease_expiry.insert(item_id.to_string(), expiry_ns);
        self.expiry_heap.push(ExpiryEntry {
            expiry_ns,
            item_id: item_id.to_string(),
        });
    }

    fn track_consumer_lease(&mut self, consumer: &str, item_id: &str) {
        self.leases_by_consumer
            .entry(consumer.to_string())
            .or_default()
            .insert(item_id.to_string());
    }

    fn untrack_consumer_lease(&mut self, consumer: &str, item_id: &str) {
        if let Some(set) = self.leases_by_consumer.get_mut(consumer) {
            set.remove(item_id);
            if set.is_empty() {
                self.leases_by_consumer.remove(consumer);
            }
        }
    }

    fn clear_lease_tracking(&mut self, consumer: &str, item_id: &str) {
        self.lease_expiry.remove(item_id);
        self.untrack_consumer_lease(consumer, item_id);
    }

    fn rebuild_lease_indexes(&mut self) {
        self.expiry_heap.clear();
        self.leases_by_consumer.clear();
        let leases: Vec<_> = self.inner.leases.clone();
        for lease in leases {
            self.track_consumer_lease(&lease.consumer, &lease.item_id);
            if let Some(&exp) = self.lease_expiry.get(&lease.item_id) {
                self.expiry_heap.push(ExpiryEntry {
                    expiry_ns: exp,
                    item_id: lease.item_id.clone(),
                });
            }
        }
    }

    pub fn enqueue(&mut self, mut item: QueueItem) {
        self.bump_mutation_epoch();
        item.attempts = *self.item_attempts.get(&item.id).unwrap_or(&0);
        self.stats.enqueued += 1;
        self.item_registry.insert(item.id.clone(), item.clone());
        self.inner.enqueue(item);
    }

    /// Expire overdue leases before claiming eligible items for a live
    /// consumer. All lease operations must share a nanosecond clock. Each
    /// delivery increments the item's attempt count, including redeliveries.
    pub fn receive(&mut self, consumer: &str, epoch: u64, now_ns: u64, limit: usize) -> Vec<Lease> {
        if self.dead_consumers.contains(consumer) {
            return Vec::new();
        }
        self.expire_leases(now_ns);
        let leases = self.inner.claim_eligible(consumer, epoch, now_ns, limit);
        if !leases.is_empty() {
            self.bump_mutation_epoch();
        }
        for l in &leases {
            self.schedule_expiry(&l.item_id, now_ns + self.config.visibility_timeout_ns);
            self.track_consumer_lease(consumer, &l.item_id);
            self.stats.delivered += 1;
            let a = self.item_attempts.entry(l.item_id.clone()).or_insert(0);
            *a += 1;
        }
        leases
    }

    /// Extend a matching held lease from `now_ns`. Expiration is processed
    /// separately, so remove overdue leases before checking renewals when
    /// enforcing a strict deadline.
    pub fn renew_lease(&mut self, consumer: &str, item_id: &str, nonce: u64, now_ns: u64) -> bool {
        if !self.inner.find_lease(item_id, consumer, nonce) {
            return false;
        }
        self.bump_mutation_epoch();
        self.schedule_expiry(item_id, now_ns + self.config.visibility_timeout_ns);
        true
    }

    /// Settle the lease identified by consumer, item and nonce. An exact
    /// retry of an accepted token succeeds idempotently. A stale nonce
    /// cannot acknowledge an item now held under a different lease.
    pub fn ack(&mut self, consumer: &str, item_id: &str, nonce: u64) -> AckOutcome {
        let token = format!("{item_id}:{consumer}:{nonce}");
        if self.ack_tokens.contains(&token) {
            return AckOutcome::DuplicateOk;
        }
        if !self.inner.ack(item_id, consumer, nonce) {
            self.stats.stale_acks += 1;
            return AckOutcome::StaleRejected;
        }
        self.bump_mutation_epoch();
        self.clear_lease_tracking(consumer, item_id);
        self.ack_tokens.insert(token);
        self.item_registry.remove(item_id);
        self.stats.acked += 1;
        AckOutcome::Accepted
    }

    pub fn nack(&mut self, consumer: &str, item_id: &str, nonce: u64, now_ns: u64) -> bool {
        let Some(lease) = self.inner.release_lease(item_id, consumer, nonce) else {
            return false;
        };
        self.bump_mutation_epoch();
        self.clear_lease_tracking(consumer, item_id);
        self.stats.nacked += 1;
        let attempts = *self.item_attempts.get(item_id).unwrap_or(&0);
        if attempts >= self.config.max_attempts {
            self.route_dlq(item_id);
        } else if let Some(item) = self.requeue_item(item_id, now_ns) {
            self.inner.enqueue(item);
        }
        let _ = lease;
        true
    }

    fn route_dlq(&mut self, item_id: &str) {
        if self.dlq.iter().any(|i| i.id == item_id) {
            return;
        }
        self.bump_mutation_epoch();
        let attempts = *self.item_attempts.get(item_id).unwrap_or(&0);
        let mut item = self
            .item_registry
            .remove(item_id)
            .unwrap_or_else(|| QueueItem {
                id: item_id.to_string(),
                queue: "default".into(),
                priority: 0,
                enqueue_offset: 0,
                eligible_at_ns: 0,
                payload_digest: String::new(),
                attempts,
            });
        item.queue = self.config.dlq_name.clone();
        item.attempts = attempts;
        if item.payload_digest.is_empty() {
            item.payload_digest = format!("dlq-{item_id}");
        }
        self.dlq.push(item);
        self.stats.dead_lettered += 1;
    }

    fn requeue_item(&mut self, item_id: &str, now_ns: u64) -> Option<QueueItem> {
        let mut item = self.item_registry.get(item_id)?.clone();
        item.eligible_at_ns = now_ns;
        item.attempts = *self.item_attempts.get(item_id).unwrap_or(&0);
        self.item_registry.insert(item.id.clone(), item.clone());
        Some(item)
    }

    pub fn expire_leases(&mut self, now_ns: u64) {
        while let Some(top) = self.expiry_heap.peek() {
            if top.expiry_ns > now_ns {
                break;
            }
            let entry = self.expiry_heap.pop().unwrap();
            let Some(&current) = self.lease_expiry.get(&entry.item_id) else {
                continue;
            };
            if current != entry.expiry_ns {
                continue;
            }
            let Some(lease) = self.inner.take_lease_for_item(&entry.item_id) else {
                self.lease_expiry.remove(&entry.item_id);
                continue;
            };
            self.clear_lease_tracking(&lease.consumer, &entry.item_id);
            let attempts = *self.item_attempts.get(&entry.item_id).unwrap_or(&0);
            self.bump_mutation_epoch();
            if attempts >= self.config.max_attempts {
                self.route_dlq(&entry.item_id);
            } else if let Some(item) = self.requeue_item(&entry.item_id, now_ns) {
                self.inner.enqueue(item);
            }
        }
    }

    pub fn kill_consumer(&mut self, consumer: &str, now_ns: u64) {
        self.bump_mutation_epoch();
        self.dead_consumers.insert(consumer.to_string());
        let held: Vec<String> = self
            .leases_by_consumer
            .get(consumer)
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .collect();
        for item_id in held {
            let Some(lease) = self.inner.take_lease_for_item(&item_id) else {
                self.lease_expiry.remove(&item_id);
                self.untrack_consumer_lease(consumer, &item_id);
                continue;
            };
            self.clear_lease_tracking(consumer, &item_id);
            if let Some(item) = self.requeue_item(&item_id, now_ns) {
                self.inner.enqueue(item);
            }
            let _ = lease;
        }
    }

    pub fn simultaneous_lease_violation(&self) -> bool {
        let mut seen = HashSet::new();
        for l in &self.inner.leases {
            if !seen.insert(l.item_id.clone()) {
                return true;
            }
        }
        false
    }

    fn in_flight_snapshot(&self) -> Vec<QueueItem> {
        self.inner
            .leases
            .iter()
            .filter_map(|lease| self.item_registry.get(&lease.item_id).cloned())
            .collect()
    }

    fn recover_lease_item_stub(&self, lease: &Lease) -> QueueItem {
        let attempts = *self.item_attempts.get(&lease.item_id).unwrap_or(&0);
        QueueItem {
            id: lease.item_id.clone(),
            queue: "default".into(),
            priority: 0,
            enqueue_offset: 0,
            eligible_at_ns: lease.leased_at_ns,
            payload_digest: format!("recover-{}", lease.item_id),
            attempts,
        }
    }

    /// Rebuild registry entries and visibility deadlines missing from older snapshots.
    fn heal_recovery_gaps(&mut self) {
        for lease in self.inner.leases.clone() {
            if !self.item_registry.contains_key(&lease.item_id) {
                let stub = self.recover_lease_item_stub(&lease);
                self.item_registry.insert(lease.item_id.clone(), stub);
            }
            if !self.lease_expiry.contains_key(&lease.item_id) {
                self.schedule_expiry(
                    &lease.item_id,
                    lease
                        .leased_at_ns
                        .saturating_add(self.config.visibility_timeout_ns),
                );
            }
        }
        self.rebuild_lease_indexes();
    }

    pub fn snapshot(&self) -> WorkQueueSnapshot {
        WorkQueueSnapshot {
            leases: self.inner.leases.clone(),
            acknowledged: self.inner.acknowledged.clone(),
            pending: self.inner.backlog_snapshot(),
            in_flight: self.in_flight_snapshot(),
            dlq: self.dlq.clone(),
            attempts: self.item_attempts.clone(),
            ack_tokens: self.ack_tokens.clone(),
            lease_expiry: self.lease_expiry.clone(),
            dead_consumers: self.dead_consumers.clone(),
            stats: self.stats.clone(),
            ledger_accepted: self.inner.ledger_accepted,
            mutation_epoch: self.mutation_epoch,
        }
    }

    pub fn restore(snap: WorkQueueSnapshot, config: WorkQueueConfig) -> Self {
        let mut inner = DurableQueue::default();
        inner.restore_leases(snap.leases);
        inner.acknowledged = snap.acknowledged;
        inner.ledger_accepted = snap.ledger_accepted;
        let mut item_registry = HashMap::new();
        for item in snap
            .pending
            .iter()
            .chain(snap.in_flight.iter())
            .chain(snap.dlq.iter())
        {
            item_registry.insert(item.id.clone(), item.clone());
        }
        inner.restore_backlog(snap.pending);
        let mut q = Self {
            inner,
            config,
            dlq: snap.dlq,
            item_attempts: snap.attempts,
            ack_tokens: snap.ack_tokens,
            lease_expiry: snap.lease_expiry,
            expiry_heap: BinaryHeap::new(),
            leases_by_consumer: HashMap::new(),
            dead_consumers: snap.dead_consumers,
            stats: snap.stats,
            mutation_epoch: snap.mutation_epoch,
            item_registry,
        };
        q.heal_recovery_gaps();
        q
    }

    pub fn stats(&self) -> &WorkQueueStats {
        &self.stats
    }

    pub fn dlq(&self) -> &[QueueItem] {
        &self.dlq
    }

    pub fn reconcile(&self, expect_enqueued: u64) -> bool {
        if self.stats.enqueued != expect_enqueued {
            return false;
        }
        let pending = self.inner.backlog_len() as u64;
        let leased = self.inner.leases.len() as u64;
        let accounted = self.stats.acked + self.stats.dead_lettered + leased + pending;
        accounted == expect_enqueued
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AckOutcome {
    Accepted,
    DuplicateOk,
    StaleRejected,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::queue::QueueItem;

    fn item(id: &str) -> QueueItem {
        QueueItem {
            id: id.into(),
            queue: "q".into(),
            priority: 0,
            enqueue_offset: 1,
            eligible_at_ns: 0,
            payload_digest: id.into(),
            attempts: 0,
        }
    }

    fn cfg() -> WorkQueueConfig {
        WorkQueueConfig {
            visibility_timeout_ns: 10,
            max_attempts: 2,
            dlq_name: "dlq".into(),
        }
    }

    #[test]
    fn mass_expiry_and_consumer_kill_use_indexes() {
        let mut q = WorkQueue::new(cfg());
        for i in 0..500u32 {
            q.enqueue(item(&format!("job-{i}")));
        }
        for i in 0..100u32 {
            let c = format!("c-{i}");
            q.receive(&c, 1, 1, 5);
        }
        assert_eq!(q.inner.leases.len(), 500);
        q.kill_consumer("c-0", 2);
        assert!(q.inner.leases.len() < 500);
        q.expire_leases(100);
        assert!(q.inner.leases.len() < 500);
    }

    #[test]
    fn lease_renewal_advances_mutation_epoch() {
        let mut q = WorkQueue::new(cfg());
        q.enqueue(item("job"));
        let epoch0 = q.mutation_epoch();
        let lease = q.receive("worker", 1, 0, 1).remove(0);
        assert!(q.mutation_epoch() > epoch0);
        let epoch_claimed = q.mutation_epoch();
        assert!(q.renew_lease("worker", "job", lease.nonce, 5));
        assert!(q.mutation_epoch() > epoch_claimed);
        let snap = q.snapshot();
        let restored = WorkQueue::restore(snap, cfg());
        assert_eq!(restored.mutation_epoch(), q.mutation_epoch());
    }

    #[test]
    fn renewed_lease_deadline_survives_snapshot_round_trip() {
        let mut q = WorkQueue::new(cfg());
        q.enqueue(item("job"));
        let lease = q.receive("worker", 1, 0, 1).remove(0);
        let snap_claimed = q.snapshot();
        assert!(q.renew_lease("worker", "job", lease.nonce, 5));
        let snap_renewed = q.snapshot();
        assert!(
            snap_renewed.mutation_epoch > snap_claimed.mutation_epoch,
            "renew must be observable in the snapshot epoch"
        );
        let mut stale = WorkQueue::restore(snap_claimed, cfg());
        stale.expire_leases(12);
        let stale_redelivery = stale.receive("worker", 2, 12, 1);
        assert_eq!(
            stale_redelivery.len(),
            1,
            "stale expiry must redeliver after the first deadline"
        );
        let mut fresh = WorkQueue::restore(snap_renewed, cfg());
        fresh.expire_leases(12);
        let fresh_redelivery = fresh.receive("worker", 2, 12, 1);
        assert!(
            fresh_redelivery.is_empty(),
            "renewed expiry must not redeliver before the extended deadline"
        );
    }

    #[test]
    fn restore_rebuilds_expiry_heap() {
        let mut q = WorkQueue::new(cfg());
        q.enqueue(item("x"));
        let lease = q.receive("a", 1, 5, 1).remove(0);
        let snap = q.snapshot();
        let mut r = WorkQueue::restore(snap, cfg());
        r.expire_leases(20);
        assert_eq!(r.stats().acked, 0);
        assert_eq!(r.ack("a", "x", lease.nonce), AckOutcome::StaleRejected);
    }

    fn sched_item(
        id: &str,
        priority: u8,
        eligible_at_ns: u64,
        offset: u64,
        digest: &str,
    ) -> QueueItem {
        QueueItem {
            id: id.into(),
            queue: "q".into(),
            priority,
            enqueue_offset: offset,
            eligible_at_ns,
            payload_digest: digest.into(),
            attempts: 0,
        }
    }

    #[test]
    fn pending_backlog_survives_snapshot_and_dequeues_in_order() {
        let cfg = WorkQueueConfig {
            visibility_timeout_ns: 1_000,
            max_attempts: 5,
            dlq_name: "dlq".into(),
        };
        let now = 10_000u64;
        let mut q = WorkQueue::new(cfg.clone());
        let specs = [
            ("low", 3u8, now, 1u64, "digest-low"),
            ("high", 0, now, 2, "digest-high"),
            ("mid", 1, now + 50, 3, "digest-mid"),
            ("soon", 0, now, 4, "digest-soon"),
        ];
        for (id, pri, elig, off, dig) in specs {
            q.enqueue(sched_item(id, pri, elig, off, dig));
        }
        let snap = q.snapshot();
        assert_eq!(snap.pending.len(), 4);
        assert!(snap.in_flight.is_empty());
        let mut r = WorkQueue::restore(snap, cfg);
        let at_ready = r.receive("c", 1, now, 10);
        assert_eq!(
            at_ready
                .iter()
                .map(|l| l.item_id.as_str())
                .collect::<Vec<_>>(),
            ["high", "soon", "low"]
        );
        let at_mid = r.receive("c", 1, now + 50, 10);
        assert_eq!(at_mid.len(), 1);
        assert_eq!(at_mid[0].item_id, "mid");
        let restored_snap = r.snapshot();
        for (id, _, _, _, dig) in specs {
            let record = restored_snap
                .pending
                .iter()
                .find(|i| i.id == id)
                .or_else(|| restored_snap.in_flight.iter().find(|i| i.id == id))
                .unwrap_or_else(|| panic!("missing {id}"));
            assert_eq!(record.payload_digest, dig);
            if id == "mid" {
                assert!(
                    restored_snap.in_flight.iter().any(|i| i.id == "mid"),
                    "mid must be in flight after claim"
                );
            }
        }
    }

    #[test]
    fn in_flight_item_metadata_and_lease_deadline_survive_restart() {
        let cfg = WorkQueueConfig {
            visibility_timeout_ns: 100,
            max_attempts: 5,
            dlq_name: "dlq".into(),
        };
        let mut q = WorkQueue::new(cfg.clone());
        q.enqueue(sched_item("job", 2, 0, 99, "payload-ref-77"));
        let lease = q.receive("worker", 1, 1_000, 1).remove(0);
        let snap = q.snapshot();
        assert_eq!(snap.pending.len(), 0);
        assert_eq!(snap.in_flight.len(), 1);
        assert_eq!(snap.in_flight[0].payload_digest, "payload-ref-77");
        assert_eq!(snap.in_flight[0].priority, 2);
        assert_eq!(snap.lease_expiry.get("job"), Some(&(1_100)));
        let mut r = WorkQueue::restore(snap, cfg.clone());
        assert_eq!(r.in_flight_snapshot().len(), 1);
        r.expire_leases(1_050);
        assert!(r.receive("worker", 2, 1_050, 1).is_empty());
        r.expire_leases(1_101);
        let redelivered = r.receive("worker", 2, 1_101, 1);
        assert_eq!(redelivered.len(), 1);
        assert_ne!(redelivered[0].nonce, lease.nonce);
        let retry_snap = r.snapshot();
        let back = retry_snap
            .pending
            .iter()
            .chain(retry_snap.in_flight.iter())
            .find(|i| i.id == "job")
            .expect("redelivered item");
        assert_eq!(back.payload_digest, "payload-ref-77");
        assert_eq!(back.priority, 2);
    }

    #[test]
    fn expired_leases_reclaimed_after_restart_not_wedged() {
        let cfg = WorkQueueConfig {
            visibility_timeout_ns: 20,
            max_attempts: 5,
            dlq_name: "dlq".into(),
        };
        let mut q = WorkQueue::new(cfg.clone());
        q.enqueue(sched_item("stale", 0, 0, 1, "d1"));
        q.receive("w", 1, 100, 1);
        let snap = q.snapshot();
        let mut r = WorkQueue::restore(snap, cfg);
        assert_eq!(r.inner.leases.len(), 1);
        r.expire_leases(200);
        assert_eq!(r.inner.leases.len(), 0);
        let claimed = r.receive("w2", 2, 200, 1);
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].item_id, "stale");
        assert_eq!(claimed[0].consumer, "w2");
        assert!(!r.simultaneous_lease_violation());
    }

    #[test]
    fn legacy_snapshot_without_in_flight_heals_lease_expiry() {
        let cfg = WorkQueueConfig {
            visibility_timeout_ns: 15,
            max_attempts: 5,
            dlq_name: "dlq".into(),
        };
        let mut q = WorkQueue::new(cfg.clone());
        q.enqueue(item("legacy"));
        let lease = q.receive("w", 1, 50, 1).remove(0);
        let mut snap = q.snapshot();
        snap.in_flight.clear();
        snap.lease_expiry.clear();
        let mut r = WorkQueue::restore(snap, cfg);
        assert_eq!(r.lease_expiry.get("legacy"), Some(&65));
        r.expire_leases(70);
        let redelivered = r.receive("w2", 2, 70, 1);
        assert_eq!(redelivered.len(), 1);
        assert_eq!(r.ack("w", "legacy", lease.nonce), AckOutcome::StaleRejected);
        assert_eq!(
            r.ack("w2", "legacy", redelivered[0].nonce),
            AckOutcome::Accepted
        );
    }
}
