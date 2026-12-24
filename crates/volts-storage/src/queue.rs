//! Durable scheduled priority queues (X08 / requirements §11).

use std::cmp::Ordering;
use std::collections::BinaryHeap;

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
    backlog: BinaryHeap<HeapEntry>,
    pub leases: Vec<Lease>,
    pub acknowledged: std::collections::HashSet<String>,
    pub ledger_accepted: u64,
}

#[derive(Debug, Clone, Eq, PartialEq)]
struct HeapEntry {
    priority: u8,
    enqueue_offset: u64,
    eligible_at_ns: u64,
    item: QueueItem,
}

impl Ord for HeapEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .priority
            .cmp(&self.priority)
            .then_with(|| self.eligible_at_ns.cmp(&other.eligible_at_ns))
            .then_with(|| self.enqueue_offset.cmp(&other.enqueue_offset))
    }
}

impl PartialOrd for HeapEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl DurableQueue {
    pub fn enqueue(&mut self, item: QueueItem) {
        self.ledger_accepted += 1;
        self.backlog.push(HeapEntry {
            priority: item.priority,
            enqueue_offset: item.enqueue_offset,
            eligible_at_ns: item.eligible_at_ns,
            item,
        });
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
        let mut out = Vec::new();
        // Priority comes before eligibility in the heap. A scheduled or
        // leased item at the head must not hide a ready item further down.
        // Reinsert skipped candidates only after this claim pass finishes.
        let mut temp = Vec::new();
        while out.len() < limit {
            let Some(top) = self.backlog.pop() else {
                break;
            };
            if top.eligible_at_ns > now_ns {
                temp.push(top);
                continue;
            }
            if self.acknowledged.contains(&top.item.id) {
                continue;
            }
            if self.leases.iter().any(|l| l.item_id == top.item.id) {
                temp.push(top);
                continue;
            }
            let lease = Lease {
                item_id: top.item.id.clone(),
                consumer: consumer.into(),
                epoch,
                nonce: now_ns,
                leased_at_ns: now_ns,
            };
            self.leases.push(lease.clone());
            out.push(lease);
        }
        for e in temp {
            self.backlog.push(e);
        }
        out
    }

    pub fn backlog_snapshot(&self) -> Vec<QueueItem> {
        self.backlog.iter().map(|e| e.item.clone()).collect()
    }

    pub fn restore_backlog(&mut self, items: Vec<QueueItem>) {
        for item in items {
            self.backlog.push(HeapEntry {
                priority: item.priority,
                enqueue_offset: item.enqueue_offset,
                eligible_at_ns: item.eligible_at_ns,
                item,
            });
        }
    }

    pub fn backlog_len(&self) -> usize {
        self.backlog.len()
    }

    pub fn ack(&mut self, item_id: &str, consumer: &str, nonce: u64) -> bool {
        let idx = self
            .leases
            .iter()
            .position(|l| l.item_id == item_id && l.consumer == consumer && l.nonce == nonce);
        let Some(i) = idx else {
            return false;
        };
        self.leases.remove(i);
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
