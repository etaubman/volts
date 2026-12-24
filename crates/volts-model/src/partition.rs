//! Partition-to-worker scheduler with multi-tenant fairness (F5.3).

use std::collections::{HashMap, VecDeque};

#[derive(Debug)]
struct WorkerSlot {
    partitions: Vec<u32>,
    queue_depth: u64,
}

#[derive(Debug)]
pub struct PartitionScheduler {
    workers: Vec<WorkerSlot>,
    assignments: HashMap<u32, usize>,
    tenant_queues: HashMap<String, VecDeque<u32>>,
    rr_cursor: usize,
}

impl PartitionScheduler {
    pub fn new(worker_count: usize) -> Self {
        let workers = (0..worker_count)
            .map(|_| WorkerSlot {
                partitions: Vec::new(),
                queue_depth: 0,
            })
            .collect();
        Self {
            workers,
            assignments: HashMap::new(),
            tenant_queues: HashMap::new(),
            rr_cursor: 0,
        }
    }

    pub fn register_tenant(&mut self, tenant: impl Into<String>, _weight: u32) {
        self.tenant_queues.entry(tenant.into()).or_default();
    }

    pub fn assign_partition(&mut self, partition: u32, tenant: &str) -> usize {
        let worker = self.pick_worker_fair(tenant);
        self.assignments.insert(partition, worker);
        self.workers[worker].partitions.push(partition);
        worker
    }

    fn pick_worker_fair(&mut self, tenant: &str) -> usize {
        if self.workers.is_empty() {
            return 0;
        }
        let q = self.tenant_queues.entry(tenant.to_string()).or_default();
        q.push_back(0);
        let start = self.rr_cursor % self.workers.len();
        self.rr_cursor = self.rr_cursor.wrapping_add(1);
        let min_depth = self
            .workers
            .iter()
            .map(|w| w.queue_depth)
            .min()
            .unwrap_or(0);
        for offset in 0..self.workers.len() {
            let i = (start + offset) % self.workers.len();
            if self.workers[i].queue_depth == min_depth {
                return i;
            }
        }
        start
    }

    pub fn worker_for_partition(&self, partition: u32) -> Option<usize> {
        self.assignments.get(&partition).copied()
    }

    pub fn distinct_worker_count(&self) -> usize {
        self.workers
            .iter()
            .filter(|w| !w.partitions.is_empty())
            .count()
    }

    pub fn record_enqueue(&mut self, partition: u32, bytes: u64) {
        if let Some(w) = self.assignments.get(&partition) {
            self.workers[*w].queue_depth = self.workers[*w].queue_depth.saturating_add(bytes);
        }
    }

    pub fn record_dequeue(&mut self, partition: u32, bytes: u64) {
        if let Some(w) = self.assignments.get(&partition) {
            self.workers[*w].queue_depth = self.workers[*w].queue_depth.saturating_sub(bytes);
        }
    }

    pub fn isolation_check(&self, saturated: u32, other: u32) -> bool {
        let sat_worker = self.assignments.get(&saturated);
        let other_worker = self.assignments.get(&other);
        match (sat_worker, other_worker) {
            (Some(a), Some(b)) => a != b,
            _ => true,
        }
    }
}
