//! Deterministic in-process transport fault harness (F10.1).

use std::collections::{HashMap, VecDeque};

use serde::{Deserialize, Serialize};

/// LCG for reproducible fault schedules (V23 seed).
#[derive(Debug, Clone)]
pub struct SeededRng {
    state: u64,
}

impl SeededRng {
    pub fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    pub fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_mul(6364136223846793005).wrapping_add(1);
        self.state
    }

    pub fn next_f64(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64
    }

    pub fn choose<T: Copy>(&mut self, items: &[T]) -> Option<T> {
        if items.is_empty() {
            return None;
        }
        let idx = (self.next_u64() as usize) % items.len();
        Some(items[idx])
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum FaultOp {
    Drop,
    Reorder,
    Duplicate,
    Delay,
}

/// Faults for one directed link. Drop, reorder and duplicate use disjoint
/// ranges of one random draw. Supply nonnegative probabilities whose sum
/// is at most one. Fixed delay also applies to surviving reordered packets.
#[derive(Debug, Clone, Default)]
pub struct LinkFaultConfig {
    pub drop_prob: f64,
    pub reorder_prob: f64,
    pub dup_prob: f64,
    pub delay_ticks: u32,
}

#[derive(Debug, Clone)]
pub struct SimEnvelope<M> {
    pub from: u32,
    pub to: u32,
    pub deliver_at: u64,
    pub msg: M,
}

/// A virtual network scheduled in integer ticks. A seed reproduces the
/// sequence of fault decisions for the same ordered sequence of sends.
/// Delivery order for messages due at the same tick follows enqueue order.
#[derive(Debug)]
pub struct SimNetwork<M: Clone> {
    pub tick: u64,
    pub links: HashMap<(u32, u32), LinkFaultConfig>,
    pub partitioned: HashMap<(u32, u32), bool>,
    pub paused_nodes: HashMap<u32, bool>,
    pub crashed_nodes: HashMap<u32, bool>,
    pending: VecDeque<SimEnvelope<M>>,
    rng: SeededRng,
    pub stats: FaultStats,
}

#[derive(Debug, Default, Clone, Serialize)]
pub struct FaultStats {
    pub dropped: u64,
    pub reordered: u64,
    pub duplicated: u64,
    pub delayed: u64,
    pub delivered: u64,
}

impl<M: Clone> Default for SimNetwork<M> {
    fn default() -> Self {
        Self::new(1)
    }
}

impl<M: Clone> SimNetwork<M> {
    pub fn new(seed: u64) -> Self {
        Self {
            tick: 0,
            links: HashMap::new(),
            partitioned: HashMap::new(),
            paused_nodes: HashMap::new(),
            crashed_nodes: HashMap::new(),
            pending: VecDeque::new(),
            rng: SeededRng::new(seed),
            stats: FaultStats::default(),
        }
    }

    pub fn set_link(&mut self, from: u32, to: u32, cfg: LinkFaultConfig) {
        self.links.insert((from, to), cfg);
    }

    /// Block or restore both directions. Existing queued messages remain
    /// pending until their due tick, when connectivity is checked again.
    pub fn partition(&mut self, from: u32, to: u32, blocked: bool) {
        self.partitioned.insert((from, to), blocked);
        self.partitioned.insert((to, from), blocked);
    }

    pub fn isolate_minority(&mut self, majority: &[u32], minority: u32) {
        for &m in majority {
            self.partition(minority, m, true);
        }
    }

    pub fn clear_partitions(&mut self) {
        self.partitioned.clear();
    }

    pub fn pause_node(&mut self, id: u32, paused: bool) {
        self.paused_nodes.insert(id, paused);
    }

    pub fn crash_node(&mut self, id: u32, crashed: bool) {
        self.crashed_nodes.insert(id, crashed);
    }

    /// Schedule a message at least one tick ahead. Paused, crashed or
    /// partitioned endpoints suppress new sends before the fault draw.
    pub fn send(&mut self, from: u32, to: u32, msg: M) {
        if self.paused_nodes.get(&from).copied().unwrap_or(false)
            || self.paused_nodes.get(&to).copied().unwrap_or(false)
            || self.crashed_nodes.get(&from).copied().unwrap_or(false)
            || self.crashed_nodes.get(&to).copied().unwrap_or(false)
        {
            return;
        }
        if self.partitioned.get(&(from, to)).copied().unwrap_or(false) {
            return;
        }
        let cfg = self.links.get(&(from, to)).cloned().unwrap_or_default();
        let r = self.rng.next_f64();
        if r < cfg.drop_prob {
            self.stats.dropped += 1;
            return;
        }
        let mut deliver_at = self.tick + 1;
        let reordered = r < cfg.drop_prob + cfg.reorder_prob;
        if reordered {
            deliver_at = self.tick + 3 + self.rng.next_u64() % 4;
            self.stats.reordered += 1;
        }
        if cfg.delay_ticks > 0 {
            deliver_at = deliver_at.saturating_add(cfg.delay_ticks as u64);
            self.stats.delayed += 1;
        }
        if !reordered && r < cfg.drop_prob + cfg.reorder_prob + cfg.dup_prob {
            self.stats.duplicated += 1;
            self.pending.push_back(SimEnvelope {
                from,
                to,
                deliver_at,
                msg: msg.clone(),
            });
        }
        self.pending.push_back(SimEnvelope {
            from,
            to,
            deliver_at,
            msg,
        });
    }

    /// Advance time and drain due messages as `(from, to, message)`.
    /// Partitions discard due messages. A pause or crash suppresses future
    /// sends but does not cancel messages already in the queue.
    pub fn step(&mut self) -> Vec<(u32, u32, M)> {
        self.tick += 1;
        let mut ready: Vec<SimEnvelope<M>> = Vec::new();
        let mut rest = VecDeque::new();
        while let Some(env) = self.pending.pop_front() {
            if env.deliver_at <= self.tick {
                ready.push(env);
            } else {
                rest.push_back(env);
            }
        }
        self.pending = rest;
        ready.sort_by_key(|e| e.deliver_at);
        let mut out = Vec::new();
        for env in ready {
            if self
                .partitioned
                .get(&(env.from, env.to))
                .copied()
                .unwrap_or(false)
            {
                continue;
            }
            self.stats.delivered += 1;
            out.push((env.from, env.to, env.msg));
        }
        out
    }
}
