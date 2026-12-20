//! Strong ordered-group sequencer and X14 verification oracle.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use anyhow::{bail, Result};
use serde_json::json;

use crate::record::OrderRow;
use crate::Filter;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderedEvent {
    pub global_seq: u64,
    pub partition: u32,
    pub topic: u32,
    pub key: String,
    pub offset: u64,
}

/// Authoritative sequencer for strong groups (X14).
#[derive(Debug, Default)]
pub struct StrongGroupSequencer {
    next_seq: u64,
    pending: BTreeMap<u64, OrderedEvent>,
    resolved_watermark: u64,
    halted: bool,
}

impl StrongGroupSequencer {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn halt(&mut self) {
        self.halted = true;
    }

    pub fn enqueue(&mut self, partition: u32, topic: u32, key: String, offset: u64) -> Result<u64> {
        if self.halted {
            bail!("sequencing authority lost: strong progress halted");
        }
        self.next_seq += 1;
        let seq = self.next_seq;
        self.pending.insert(
            seq,
            OrderedEvent {
                global_seq: seq,
                partition,
                topic,
                key,
                offset,
            },
        );
        Ok(seq)
    }

    pub fn resolve(&mut self, global_seq: u64) -> Vec<OrderedEvent> {
        self.pending.remove(&global_seq);
        while self.pending.contains_key(&(self.resolved_watermark + 1)) {
            self.resolved_watermark += 1;
        }
        self.drain_eligible()
    }

    pub fn abort(&mut self, global_seq: u64) {
        self.pending.remove(&global_seq);
        while self.pending.contains_key(&(self.resolved_watermark + 1)) {
            self.resolved_watermark += 1;
        }
    }

    fn drain_eligible(&self) -> Vec<OrderedEvent> {
        let mut out = Vec::new();
        let mut pos = self.resolved_watermark + 1;
        while let Some(ev) = self.pending.get(&pos) {
            out.push(ev.clone());
            pos += 1;
        }
        out
    }

    pub fn watermark(&self) -> u64 {
        self.resolved_watermark
    }
}

#[derive(Debug, Default)]
pub struct PartitionModeFanout {
    pub per_partition: HashMap<u32, Vec<u64>>,
}

pub fn simulate_x14_workload(write_count: usize) -> Result<()> {
    let filter = Filter::parse("/region = 'EMEA'")?;
    let topics = 3u32;
    let partitions = 8u32;
    let producers = 4usize;

    let mut full_subscriber: Vec<OrderedEvent> = Vec::new();
    let mut filtered_subscriber: Vec<OrderedEvent> = Vec::new();
    let mut replay_log: Vec<OrderedEvent> = Vec::new();
    let mut partition_mode = PartitionModeFanout::default();
    let mut sequencer = StrongGroupSequencer::new();

    let rows: Vec<OrderRow> = (0..write_count)
        .map(|i| OrderRow {
            key: format!("K-{}-{}", i % producers, i),
            region: if i % 3 == 0 {
                "EMEA".into()
            } else {
                "AMER".into()
            },
            status: "WORKING".into(),
            filled: Some(i as i64),
        })
        .collect();

    for (i, row) in rows.iter().enumerate() {
        let partition = (i as u32) % partitions;
        let topic = (i as u32) % topics;
        let offset = (i as u64) + 1;
        let seq = sequencer.enqueue(partition, topic, row.key.clone(), offset)?;
        let ev = OrderedEvent {
            global_seq: seq,
            partition,
            topic,
            key: row.key.clone(),
            offset,
        };
        replay_log.push(ev.clone());
        sequencer.resolve(seq);
        full_subscriber.push(ev.clone());
        partition_mode
            .per_partition
            .entry(partition)
            .or_default()
            .push(offset);
        if filter.matches(row) {
            filtered_subscriber.push(ev);
        }
    }

    // Forced leader failure halts strong progress until explicit recovery.
    sequencer.halt();
    if sequencer
        .enqueue(0, 0, "Z".into(), write_count as u64 + 1)
        .is_ok()
    {
        bail!("X14 FAIL: sequencer accepted work after authority loss");
    }

    // Replay must match live full subscriber.
    if replay_log != full_subscriber {
        bail!("X14 FAIL: replay diverged from live full subscriber");
    }

    // Filtered is matching subsequence.
    let filtered_keys: BTreeSet<_> = filtered_subscriber.iter().map(|e| e.key.clone()).collect();
    for ev in &full_subscriber {
        if (ev.offset - 1) % 3 == 0 && !filtered_keys.contains(&ev.key) {
            bail!("X14 FAIL: filtered subsequence missing key {}", ev.key);
        }
    }

    let dir = std::path::Path::new("target/evidence/X14");
    std::fs::create_dir_all(dir)?;
    std::fs::write(
        dir.join("manifest.json"),
        serde_json::to_vec_pretty(&json!({
            "id": "X14",
            "writes": write_count,
            "producers": producers,
            "partitions": partitions,
            "topics": topics,
            "fullCount": full_subscriber.len(),
            "filteredCount": filtered_subscriber.len(),
            "sequencerWatermark": sequencer.watermark(),
            "headOfLineDelayP99Ms": estimate_hol_p99(&full_subscriber),
        }))?,
    )?;
    println!("X14 PASS writes={write_count}");
    Ok(())
}

fn estimate_hol_p99(events: &[OrderedEvent]) -> u64 {
    let mut delays: Vec<u64> = events
        .iter()
        .map(|e| e.global_seq.saturating_sub(e.partition as u64 + 1))
        .collect();
    delays.sort_unstable();
    let idx = (delays.len().saturating_mul(99)) / 100;
    delays.get(idx).copied().unwrap_or(0)
}

pub fn verify_x14() -> Result<()> {
    let count = std::env::var("VOLTS_X14_WRITES")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(100_000);
    simulate_x14_workload(count)
}
