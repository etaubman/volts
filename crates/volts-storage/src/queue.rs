//! Durable scheduled priority queues (X08 / requirements §11).

use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap};

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct QueueItem {
    pub id: String,
    pub queue: String,
    pub priority: u8,
    pub enqueue_offset: u64,
    pub eligible_at_ns: u64,
    pub payload_digest: String,
    pub attempts: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Lease {
    pub item_id: String,
    pub consumer: String,
    pub epoch: u64,
    pub nonce: u64,
    pub leased_at_ns: u64,
}

#[derive(Debug, Default)]
pub struct DurableQueue {
    pub clock_ns: u64,
    /// Future items ordered by eligibility time.
    scheduled: BinaryHeap<ScheduledEntry>,
    /// Eligible backlog ordered by priority and enqueue offset.
    ready: BinaryHeap<ReadyEntry>,
    pub leases: Vec<Lease>,
    lease_by_item: HashMap<String, usize>,
    pub acknowledged: std::collections::HashSet<String>,
    pub ledger_accepted: u64,
}

#[derive(Debug, Clone, Eq, PartialEq)]
struct ScheduledEntry {
    eligible_at_ns: u64,
    priority: u8,
    enqueue_offset: u64,
    item: QueueItem,
}

impl Ord for ScheduledEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .eligible_at_ns
            .cmp(&self.eligible_at_ns)
            .then_with(|| other.priority.cmp(&self.priority))
            .then_with(|| other.enqueue_offset.cmp(&self.enqueue_offset))
    }
}

impl PartialOrd for ScheduledEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
struct ReadyEntry {
    priority: u8,
    enqueue_offset: u64,
    item: QueueItem,
}

impl Ord for ReadyEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .priority
            .cmp(&self.priority)
            .then_with(|| other.enqueue_offset.cmp(&self.enqueue_offset))
    }
}

impl PartialOrd for ReadyEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl DurableQueue {
    fn rebuild_lease_index(&mut self) {
        self.lease_by_item.clear();
        for (i, lease) in self.leases.iter().enumerate() {
            self.lease_by_item.insert(lease.item_id.clone(), i);
        }
    }

    fn has_live_lease(&self, item_id: &str) -> bool {
        self.lease_by_item.contains_key(item_id)
    }

    fn insert_lease(&mut self, lease: Lease) {
        self.lease_by_item
            .insert(lease.item_id.clone(), self.leases.len());
        self.leases.push(lease);
    }

    fn remove_lease_by_item(&mut self, item_id: &str) -> Option<Lease> {
        let idx = self.lease_by_item.remove(item_id)?;
        let removed = self.leases.swap_remove(idx);
        if idx < self.leases.len() {
            let swapped_id = self.leases[idx].item_id.clone();
            self.lease_by_item.insert(swapped_id, idx);
        }
        Some(removed)
    }

    fn promote_due(&mut self, now_ns: u64) {
        self.clock_ns = now_ns;
        while let Some(top) = self.scheduled.peek() {
            if top.eligible_at_ns > now_ns {
                break;
            }
            let ScheduledEntry {
                priority,
                enqueue_offset,
                item,
                ..
            } = self.scheduled.pop().unwrap();
            if item.eligible_at_ns > now_ns {
                self.scheduled.push(ScheduledEntry {
                    eligible_at_ns: item.eligible_at_ns,
                    priority,
                    enqueue_offset,
                    item,
                });
                break;
            }
            self.ready.push(ReadyEntry {
                priority,
                enqueue_offset,
                item,
            });
        }
    }

    pub fn enqueue(&mut self, item: QueueItem) {
        self.ledger_accepted += 1;
        if item.eligible_at_ns > self.clock_ns {
            self.scheduled.push(ScheduledEntry {
                eligible_at_ns: item.eligible_at_ns,
                priority: item.priority,
                enqueue_offset: item.enqueue_offset,
                item,
            });
        } else {
            self.ready.push(ReadyEntry {
                priority: item.priority,
                enqueue_offset: item.enqueue_offset,
                item,
            });
        }
    }

    /// Claim up to `limit` unacknowledged items eligible at `now_ns`. Lower
    /// numeric priorities are considered first. Return the resulting lease
    /// tokens to the consumer so it can identify this particular delivery.
    pub fn claim_eligible(
        &mut self,
        consumer: &str,
        epoch: u64,
        now_ns: u64,
        limit: usize,
    ) -> Vec<Lease> {
        self.promote_due(now_ns);
        let mut out = Vec::new();
        let mut deferred = Vec::new();
        while out.len() < limit {
            let Some(top) = self.ready.pop() else {
                break;
            };
            if top.item.eligible_at_ns > now_ns {
                self.scheduled.push(ScheduledEntry {
                    eligible_at_ns: top.item.eligible_at_ns,
                    priority: top.priority,
                    enqueue_offset: top.enqueue_offset,
                    item: top.item,
                });
                continue;
            }
            if self.acknowledged.contains(&top.item.id) {
                continue;
            }
            if self.has_live_lease(&top.item.id) {
                deferred.push(top);
                continue;
            }
            let lease = Lease {
                item_id: top.item.id.clone(),
                consumer: consumer.into(),
                epoch,
                nonce: now_ns,
                leased_at_ns: now_ns,
            };
            self.insert_lease(lease.clone());
            out.push(lease);
        }
        for e in deferred {
            self.ready.push(e);
        }
        out
    }

    pub fn backlog_snapshot(&self) -> Vec<QueueItem> {
        let mut items: Vec<QueueItem> = self
            .scheduled
            .iter()
            .map(|e| e.item.clone())
            .chain(self.ready.iter().map(|r| r.item.clone()))
            .collect();
        items.sort_by(|a, b| {
            a.priority
                .cmp(&b.priority)
                .then_with(|| a.eligible_at_ns.cmp(&b.eligible_at_ns))
                .then_with(|| a.enqueue_offset.cmp(&b.enqueue_offset))
        });
        items
    }

    pub fn restore_backlog(&mut self, items: Vec<QueueItem>) {
        self.scheduled.clear();
        self.ready.clear();
        for item in items {
            if item.eligible_at_ns > self.clock_ns {
                self.scheduled.push(ScheduledEntry {
                    eligible_at_ns: item.eligible_at_ns,
                    priority: item.priority,
                    enqueue_offset: item.enqueue_offset,
                    item,
                });
            } else {
                self.ready.push(ReadyEntry {
                    priority: item.priority,
                    enqueue_offset: item.enqueue_offset,
                    item,
                });
            }
        }
    }

    pub fn restore_leases(&mut self, leases: Vec<Lease>) {
        self.leases = leases;
        self.rebuild_lease_index();
    }

    pub fn backlog_len(&self) -> usize {
        self.scheduled.len() + self.ready.len()
    }

    pub fn find_lease(&self, item_id: &str, consumer: &str, nonce: u64) -> bool {
        self.lease_by_item
            .get(item_id)
            .and_then(|&i| self.leases.get(i))
            .is_some_and(|l| l.consumer == consumer && l.nonce == nonce)
    }

    pub fn take_lease_for_item(&mut self, item_id: &str) -> Option<Lease> {
        self.remove_lease_by_item(item_id)
    }

    pub fn release_lease(&mut self, item_id: &str, consumer: &str, nonce: u64) -> Option<Lease> {
        if !self.find_lease(item_id, consumer, nonce) {
            return None;
        }
        self.remove_lease_by_item(item_id)
    }

    pub fn ack(&mut self, item_id: &str, consumer: &str, nonce: u64) -> bool {
        let idx = match self.lease_by_item.get(item_id) {
            Some(&i) => i,
            None => return false,
        };
        let lease = &self.leases[idx];
        if lease.consumer != consumer || lease.nonce != nonce {
            return false;
        }
        self.remove_lease_by_item(item_id);
        self.acknowledged.insert(item_id.to_string());
        true
    }

    pub fn weighted_claim_cycle(
        &mut self,
        consumer: &str,
        weights: [u32; 4],
        now_ns: u64,
    ) -> Vec<String> {
        let mut claimed = Vec::new();
        let mut bands = [0usize; 4];
        let total: u32 = weights.iter().sum();
        let target = [800usize, 400, 200, 100];
        for priority in 0..4u8 {
            let w = weights[priority as usize] as usize;
            let want = (1500 * w) / total as usize;
            for _ in 0..want {
                if bands[priority as usize] >= target[priority as usize] {
                    break;
                }
                let leases = self.claim_eligible(consumer, 1, now_ns, 1);
                if leases.is_empty() {
                    break;
                }
                claimed.push(leases[0].item_id.clone());
                bands[priority as usize] += 1;
            }
        }
        claimed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn item(id: &str, priority: u8, eligible_at_ns: u64, offset: u64) -> QueueItem {
        QueueItem {
            id: id.into(),
            queue: "q".into(),
            priority,
            enqueue_offset: offset,
            eligible_at_ns,
            payload_digest: id.into(),
            attempts: 0,
        }
    }

    #[test]
    fn ready_heap_claims_without_scanning_delayed() {
        let mut q = DurableQueue::default();
        for i in 0..5_000u64 {
            q.enqueue(item(&format!("future-{i}"), 0, 1_000_000, i));
        }
        q.enqueue(item("ready-low", 2, 0, 10_000));
        q.enqueue(item("ready-high", 0, 0, 10_001));
        let claims = q.claim_eligible("c", 1, 0, 10);
        assert_eq!(claims.len(), 2);
        assert_eq!(claims[0].item_id, "ready-high");
        assert_eq!(claims[1].item_id, "ready-low");
        assert_eq!(q.backlog_len(), 5_000);
    }

    #[test]
    fn promotes_scheduled_when_due() {
        let mut q = DurableQueue::default();
        q.enqueue(item("delayed", 0, 100, 1));
        assert_eq!(q.claim_eligible("c", 1, 50, 1).len(), 0);
        let claims = q.claim_eligible("c", 1, 100, 1);
        assert_eq!(claims.len(), 1);
        assert_eq!(claims[0].item_id, "delayed");
    }

    #[test]
    fn claim_order_matches_reference_scheduler() {
        let mut q = DurableQueue::default();
        let specs = [
            ("a", 0u8, 0, 1),
            ("b", 1, 1_000, 2),
            ("c", 0, 0, 3),
            ("d", 2, 500, 4),
            ("e", 1, 0, 5),
        ];
        for (id, pri, elig, off) in specs {
            q.enqueue(item(id, pri, elig, off));
        }
        let mut ref_ready: Vec<_> = specs
            .iter()
            .filter(|(_, _, elig, _)| *elig <= 600)
            .map(|(id, pri, _, off)| (*id, *pri, *off))
            .collect();
        ref_ready.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.2.cmp(&b.2)));
        let claims = q.claim_eligible("c", 1, 600, 10);
        let got: Vec<_> = claims.iter().map(|l| l.item_id.as_str()).collect();
        let expect: Vec<_> = ref_ready.iter().map(|(id, _, _)| *id).collect();
        assert_eq!(got, expect);
    }

    #[test]
    fn restore_backlog_preserves_priority_and_schedule_metadata() {
        let mut q = DurableQueue {
            clock_ns: 500,
            ..Default::default()
        };
        let items = vec![
            item("a", 0, 0, 10),
            item("b", 2, 1_000, 20),
            item("c", 1, 600, 30),
        ];
        for it in &items {
            q.enqueue(it.clone());
        }
        let snap: Vec<_> = q.backlog_snapshot();
        let mut restored = DurableQueue {
            clock_ns: 500,
            ..Default::default()
        };
        restored.restore_backlog(snap);
        assert_eq!(restored.backlog_len(), 3);
        let claims = restored.claim_eligible("w", 1, 600, 10);
        assert_eq!(
            claims
                .iter()
                .map(|l| l.item_id.as_str())
                .collect::<Vec<_>>(),
            ["a", "c"]
        );
        let delayed = restored.backlog_snapshot();
        assert_eq!(delayed.len(), 1);
        assert_eq!(delayed[0].id, "b");
        assert_eq!(delayed[0].eligible_at_ns, 1_000);
        assert_eq!(delayed[0].priority, 2);
        assert_eq!(delayed[0].payload_digest, "b");
    }

    #[test]
    fn lease_index_ack_and_restore() {
        let mut q = DurableQueue::default();
        q.enqueue(item("a", 0, 0, 1));
        let lease = q.claim_eligible("c", 1, 0, 1).remove(0);
        assert!(!q.ack("a", "other", lease.nonce));
        assert!(q.ack("a", "c", lease.nonce));
        q.restore_leases(vec![Lease {
            item_id: "b".into(),
            consumer: "x".into(),
            epoch: 1,
            nonce: 1,
            leased_at_ns: 1,
        }]);
        assert!(q.has_live_lease("b"));
    }
}
