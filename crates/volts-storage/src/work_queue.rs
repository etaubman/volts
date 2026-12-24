//! Durable work-queue service (F9 / V21): leases, visibility, retries, DLQ, idempotent acks.

use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize};

use crate::queue::{DurableQueue, Lease, QueueItem};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkQueueSnapshot {
    pub leases: Vec<Lease>,
    pub acknowledged: HashSet<String>,
    #[serde(default)]
    pub pending: Vec<QueueItem>,
    pub dlq: Vec<QueueItem>,
    pub attempts: HashMap<String, u32>,
    pub ack_tokens: HashSet<String>,
    #[serde(default)]
    pub lease_expiry: HashMap<String, u64>,
    #[serde(default)]
    pub dead_consumers: HashSet<String>,
    pub stats: WorkQueueStats,
    pub ledger_accepted: u64,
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

#[derive(Debug)]
pub struct WorkQueue {
    inner: DurableQueue,
    config: WorkQueueConfig,
    dlq: Vec<QueueItem>,
    item_attempts: HashMap<String, u32>,
    ack_tokens: HashSet<String>,
    lease_expiry: HashMap<String, u64>,
    dead_consumers: HashSet<String>,
    stats: WorkQueueStats,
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
            dead_consumers: HashSet::new(),
            stats: WorkQueueStats::default(),
        }
    }

    pub fn enqueue(&mut self, mut item: QueueItem) {
        item.attempts = *self.item_attempts.get(&item.id).unwrap_or(&0);
        self.stats.enqueued += 1;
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
        for l in &leases {
            self.lease_expiry.insert(
                l.item_id.clone(),
                now_ns + self.config.visibility_timeout_ns,
            );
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
        let held = self
            .inner
            .leases
            .iter()
            .any(|l| l.item_id == item_id && l.consumer == consumer && l.nonce == nonce);
        if !held {
            return false;
        }
        self.lease_expiry.insert(
            item_id.to_string(),
            now_ns + self.config.visibility_timeout_ns,
        );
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
        self.ack_tokens.insert(token);
        self.lease_expiry.remove(item_id);
        self.stats.acked += 1;
        AckOutcome::Accepted
    }

    pub fn nack(&mut self, consumer: &str, item_id: &str, nonce: u64, now_ns: u64) -> bool {
        let idx = self
            .inner
            .leases
            .iter()
            .position(|l| l.item_id == item_id && l.consumer == consumer && l.nonce == nonce);
        let Some(i) = idx else {
            return false;
        };
        self.inner.leases.remove(i);
        self.lease_expiry.remove(item_id);
        self.stats.nacked += 1;
        let attempts = *self.item_attempts.get(item_id).unwrap_or(&0);
        if attempts >= self.config.max_attempts {
            self.route_dlq(item_id);
        } else if let Some(item) = self.requeue_item(item_id, now_ns) {
            self.inner.enqueue(item);
        }
        true
    }

    fn route_dlq(&mut self, item_id: &str) {
        if self.dlq.iter().any(|i| i.id == item_id) {
            return;
        }
        let mut item = QueueItem {
            id: item_id.to_string(),
            queue: self.config.dlq_name.clone(),
            priority: 0,
            enqueue_offset: 0,
            eligible_at_ns: 0,
            payload_digest: String::new(),
            attempts: *self.item_attempts.get(item_id).unwrap_or(&0),
        };
        if item.payload_digest.is_empty() {
            item.payload_digest = format!("dlq-{item_id}");
        }
        self.dlq.push(item);
        self.stats.dead_lettered += 1;
    }

    fn requeue_item(&self, item_id: &str, now_ns: u64) -> Option<QueueItem> {
        Some(QueueItem {
            id: item_id.to_string(),
            queue: "default".into(),
            priority: 0,
            enqueue_offset: 0,
            eligible_at_ns: now_ns,
            payload_digest: format!("retry-{item_id}"),
            attempts: *self.item_attempts.get(item_id).unwrap_or(&0),
        })
    }

    pub fn expire_leases(&mut self, now_ns: u64) {
        let expired: Vec<_> = self
            .lease_expiry
            .iter()
            .filter(|(_, exp)| **exp <= now_ns)
            .map(|(id, _)| id.clone())
            .collect();
        for item_id in expired {
            if let Some(i) = self.inner.leases.iter().position(|l| l.item_id == item_id) {
                let lease = self.inner.leases.remove(i);
                self.lease_expiry.remove(&item_id);
                let attempts = *self.item_attempts.get(&item_id).unwrap_or(&0);
                if attempts >= self.config.max_attempts {
                    self.route_dlq(&item_id);
                } else if let Some(item) = self.requeue_item(&item_id, now_ns) {
                    self.inner.enqueue(item);
                }
                let _ = lease;
            }
        }
    }

    pub fn kill_consumer(&mut self, consumer: &str, now_ns: u64) {
        self.dead_consumers.insert(consumer.to_string());
        let held: Vec<_> = self
            .inner
            .leases
            .iter()
            .filter(|l| l.consumer == consumer)
            .cloned()
            .collect();
        for l in held {
            if let Some(i) = self.inner.leases.iter().position(|x| {
                x.item_id == l.item_id && x.consumer == l.consumer && x.nonce == l.nonce
            }) {
                self.inner.leases.remove(i);
            }
            self.lease_expiry.remove(&l.item_id);
            if let Some(item) = self.requeue_item(&l.item_id, now_ns) {
                self.inner.enqueue(item);
            }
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

    pub fn snapshot(&self) -> WorkQueueSnapshot {
        WorkQueueSnapshot {
            leases: self.inner.leases.clone(),
            acknowledged: self.inner.acknowledged.clone(),
            pending: self.inner.backlog_snapshot(),
            dlq: self.dlq.clone(),
            attempts: self.item_attempts.clone(),
            ack_tokens: self.ack_tokens.clone(),
            lease_expiry: self.lease_expiry.clone(),
            dead_consumers: self.dead_consumers.clone(),
            stats: self.stats.clone(),
            ledger_accepted: self.inner.ledger_accepted,
        }
    }

    pub fn restore(snap: WorkQueueSnapshot, config: WorkQueueConfig) -> Self {
        let mut inner = DurableQueue::default();
        inner.leases = snap.leases;
        inner.acknowledged = snap.acknowledged;
        inner.ledger_accepted = snap.ledger_accepted;
        inner.restore_backlog(snap.pending);
        Self {
            inner,
            config,
            dlq: snap.dlq,
            item_attempts: snap.attempts,
            ack_tokens: snap.ack_tokens,
            lease_expiry: snap.lease_expiry,
            dead_consumers: snap.dead_consumers,
            stats: snap.stats,
        }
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
