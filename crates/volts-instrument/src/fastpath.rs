//! Fixed-schema hot route with pooled payload blocks (Addendum X01).

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::alloc::AllocationStats;

#[derive(Debug, Clone, Copy, thiserror::Error)]
#[error("fast route rejected")]
pub struct RouteError;

/// Stable field identifiers for the 128-byte demo fixed schema.
#[repr(u16)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[allow(dead_code)]
pub enum FieldId {
    Key = 1,
    Filled = 2,
    RegionCode = 3,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FixedSchemaMessage {
    pub bytes: [u8; 128],
}

impl FixedSchemaMessage {
    pub fn encode(seed: u64) -> Self {
        let mut bytes = [0u8; 128];
        bytes[0..8].copy_from_slice(&seed.to_le_bytes());
        bytes[8..16].copy_from_slice(&(seed.wrapping_mul(3)).to_le_bytes());
        bytes[16] = b'E';
        bytes[17] = b'M';
        bytes[18] = b'E';
        bytes[19] = b'A';
        Self { bytes }
    }

    pub fn id(&self) -> u64 {
        u64::from_le_bytes(self.bytes[0..8].try_into().unwrap())
    }
}

#[derive(Debug)]
pub struct PayloadPool {
    block_size: usize,
    free: Vec<Vec<u8>>,
    capacity: usize,
    hits: AtomicU64,
    misses: AtomicU64,
    rejected: AtomicU64,
}

impl PayloadPool {
    pub fn new(block_size: usize, capacity: usize) -> Self {
        let mut free = Vec::with_capacity(capacity);
        for _ in 0..capacity {
            free.push(vec![0u8; block_size]);
        }
        Self {
            block_size,
            free,
            capacity,
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            rejected: AtomicU64::new(0),
        }
    }

    pub fn acquire(&mut self) -> Result<PooledBlock, ()> {
        if let Some(mut buf) = self.free.pop() {
            self.hits.fetch_add(1, Ordering::Relaxed);
            if buf.len() != self.block_size {
                buf.resize(self.block_size, 0);
            }
            Ok(PooledBlock { inner: buf })
        } else {
            self.misses.fetch_add(1, Ordering::Relaxed);
            self.rejected.fetch_add(1, Ordering::Relaxed);
            Err(())
        }
    }

    pub fn release(&mut self, mut block: PooledBlock) {
        if self.free.len() < self.capacity {
            block.inner.fill(0);
            self.free.push(block.inner);
        }
    }

    pub fn stats(&self) -> (u64, u64, u64) {
        (
            self.hits.load(Ordering::Relaxed),
            self.misses.load(Ordering::Relaxed),
            self.rejected.load(Ordering::Relaxed),
        )
    }
}

#[derive(Debug)]
pub struct PooledBlock {
    inner: Vec<u8>,
}

impl PooledBlock {
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        &mut self.inner
    }
}

#[derive(Debug)]
pub struct GenerationalSlot {
    generation: u64,
    payload: Option<PooledBlock>,
}

#[derive(Debug)]
pub struct SlotTable {
    pub(crate) slots: Vec<GenerationalSlot>,
    generation: u64,
}

impl SlotTable {
    pub fn with_capacity(cap: usize) -> Self {
        Self {
            slots: (0..cap)
                .map(|_| GenerationalSlot {
                    generation: 0,
                    payload: None,
                })
                .collect(),
            generation: 1,
        }
    }

    pub fn publish(&mut self, idx: usize, block: PooledBlock) -> Option<PooledBlock> {
        let slot = self.slots.get_mut(idx)?;
        slot.generation = self.generation;
        slot.payload.replace(block)
    }

    pub fn bump_generation(&mut self) {
        self.generation += 1;
    }

    pub fn drain_to_pool(&mut self, pool: &mut PayloadPool) {
        for slot in &mut self.slots {
            if let Some(block) = slot.payload.take() {
                pool.release(block);
            }
        }
    }
}

#[derive(Debug)]
pub struct FastRoute {
    pool: PayloadPool,
    keys: HashMap<u64, usize>,
    slots: SlotTable,
    scratch: [u8; 128],
    stats: AllocationStats,
}

impl FastRoute {
    pub fn new(pool_blocks: usize) -> Self {
        Self {
            pool: PayloadPool::new(128, pool_blocks),
            keys: HashMap::with_capacity(1024),
            slots: SlotTable::with_capacity(4096),
            scratch: [0u8; 128],
            stats: AllocationStats::default(),
        }
    }

    pub fn route_one(&mut self, msg: &FixedSchemaMessage) -> Result<u64, RouteError> {
        self.scratch.copy_from_slice(&msg.bytes);
        let id = msg.id();
        let slot_idx = (id as usize) % self.slots.slots.len();
        self.keys.entry(slot_idx as u64).or_insert(slot_idx);
        if let Some(old) = self.slots.slots[slot_idx].payload.take() {
            self.pool.release(old);
        }
        let mut block = self.pool.acquire().map_err(|()| RouteError)?;
        block.as_mut_slice()[..128].copy_from_slice(&self.scratch);
        if self.slots.publish(slot_idx, block).is_some() {
            return Err(RouteError);
        }
        self.stats.record_pool_hit();
        Ok(id)
    }

    pub fn stats(&self) -> &AllocationStats {
        &self.stats
    }

    pub fn pool_stats(&self) -> (u64, u64, u64) {
        self.pool.stats()
    }

    pub fn recycle_slots(&mut self) {
        self.slots.drain_to_pool(&mut self.pool);
    }
}

pub fn verify_x01() -> anyhow::Result<()> {
    let mut route = FastRoute::new(4096);
    for warm in 0..100_000u64 {
        let msg = FixedSchemaMessage::encode(warm % 4096);
        let _ = route.route_one(&msg);
    }
    let baseline_alloc = route.stats().snapshot().allocations;
    for i in 100_000..10_100_000u64 {
        let msg = FixedSchemaMessage::encode(i % 4096);
        route
            .route_one(&msg)
            .map_err(|_| anyhow::anyhow!("X01 route failed: pool or slot"))?;
    }
    let after = route.stats().snapshot();
    if after.allocations != baseline_alloc {
        anyhow::bail!(
            "X01 FAIL: steady-state allocations {} != warmup baseline {}",
            after.allocations,
            baseline_alloc
        );
    }

    // 32-recipient cohort over stable keys (reference delivery).
    let mut fanout = FastRoute::new(512);
    for warm in 0..100_000u64 {
        let _ = fanout.route_one(&FixedSchemaMessage::encode(warm % 32));
    }
    let base = fanout.stats().snapshot().allocations;
    for i in 100_000..10_100_000u64 {
        fanout
            .route_one(&FixedSchemaMessage::encode(i % 32))
            .map_err(|_| anyhow::anyhow!("X01 fanout failed"))?;
    }
    if fanout.stats().snapshot().allocations != base {
        anyhow::bail!("X01 FAIL: fanout route allocated on hot path");
    }

    // Pool exhaustion + recovery
    let mut tiny = FastRoute::new(2);
    tiny.route_one(&FixedSchemaMessage::encode(0)).ok();
    tiny.route_one(&FixedSchemaMessage::encode(1)).ok();
    if tiny.route_one(&FixedSchemaMessage::encode(2)).is_ok() {
        anyhow::bail!("X01 FAIL: expected pool exhaustion");
    }
    tiny.slots.bump_generation();
    tiny.recycle_slots();
    tiny.route_one(&FixedSchemaMessage::encode(2))
        .map_err(|_| anyhow::anyhow!("X01 FAIL: no recovery after generation bump"))?;

    println!("X01 PASS");
    Ok(())
}
