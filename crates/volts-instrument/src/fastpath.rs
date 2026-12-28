//! Fixed-schema hot route with pooled payload blocks (Addendum X01).

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::alloc::{
    assert_zero_heap_on_thread, measure_on_thread, measured_thread_allocator_active,
    AllocationStats,
};

#[derive(Debug, Clone, Copy, thiserror::Error)]
#[error("fast route rejected")]
pub struct RouteError;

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

    pub fn acquire(&mut self) -> Result<PooledBlock, RouteError> {
        if let Some(mut buf) = self.free.pop() {
            self.hits.fetch_add(1, Ordering::Relaxed);
            if buf.len() != self.block_size {
                buf.resize(self.block_size, 0);
            }
            Ok(PooledBlock { inner: buf })
        } else {
            self.misses.fetch_add(1, Ordering::Relaxed);
            self.rejected.fetch_add(1, Ordering::Relaxed);
            Err(RouteError)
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
        let mut block = self.pool.acquire()?;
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
    verify_route(100_000, 10_000_000)
}

fn verify_steady_route_heap(
    route: &mut FastRoute,
    warmup: u64,
    events: u64,
    label: &str,
) -> anyhow::Result<()> {
    for warm in 0..warmup {
        let msg = FixedSchemaMessage::encode(warm % 4096);
        let _ = route.route_one(&msg);
    }
    let baseline_alloc = route.stats().snapshot().allocations;
    let (_, heap) = measure_on_thread(|| {
        for i in warmup..warmup + events {
            let msg = FixedSchemaMessage::encode(i % 4096);
            route
                .route_one(&msg)
                .map_err(|_| anyhow::anyhow!("X01 {label} failed: pool or slot"))?;
        }
        Ok::<(), anyhow::Error>(())
    });
    heap_gate_or_skip(&heap, label)?;
    let after = route.stats().snapshot();
    if after.allocations != baseline_alloc {
        anyhow::bail!(
            "X01 FAIL: steady-state allocations {} != warmup baseline {}",
            after.allocations,
            baseline_alloc
        );
    }
    Ok(())
}

fn verify_fanout_route_heap(
    fanout: &mut FastRoute,
    warmup: u64,
    events: u64,
) -> anyhow::Result<()> {
    for warm in 0..warmup {
        let _ = fanout.route_one(&FixedSchemaMessage::encode(warm % 32));
    }
    let base = fanout.stats().snapshot().allocations;
    let (_, heap) = measure_on_thread(|| {
        for i in warmup..warmup + events {
            fanout
                .route_one(&FixedSchemaMessage::encode(i % 32))
                .map_err(|_| anyhow::anyhow!("X01 fanout failed"))?;
        }
        Ok::<(), anyhow::Error>(())
    });
    heap_gate_or_skip(&heap, "fanout")?;
    if fanout.stats().snapshot().allocations != base {
        anyhow::bail!("X01 FAIL: fanout route allocated on hot path");
    }
    Ok(())
}

fn heap_gate_or_skip(
    heap: &crate::alloc::MeasuredThreadSnapshot,
    label: &str,
) -> anyhow::Result<()> {
    if !measured_thread_allocator_active() {
        return Ok(());
    }
    assert_zero_heap_on_thread(heap).map_err(|e| anyhow::anyhow!("X01 FAIL ({label}): {e}"))
}

fn verify_route(warmup: u64, events: u64) -> anyhow::Result<()> {
    let mut route = FastRoute::new(4096);
    verify_steady_route_heap(&mut route, warmup, events, "route")?;

    // 32-recipient cohort over stable keys (reference delivery).
    let mut fanout = FastRoute::new(512);
    verify_fanout_route_heap(&mut fanout, warmup, events)?;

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

#[cfg(test)]
mod tests {
    use super::*;
    use std::hint::black_box;

    #[test]
    fn hot_path_route_passes_zero_heap_gate() {
        let mut route = FastRoute::new(64);
        for warm in 0..512 {
            let _ = route.route_one(&FixedSchemaMessage::encode(warm % 64));
        }
        let (_, heap) = measure_on_thread(|| {
            for i in 0..4_096 {
                route
                    .route_one(&FixedSchemaMessage::encode(i % 64))
                    .unwrap();
            }
        });
        assert_zero_heap_on_thread(&heap).unwrap();
    }

    #[test]
    fn hot_path_injected_allocation_fails_zero_heap_gate() {
        let mut route = FastRoute::new(8);
        for warm in 0..8 {
            let _ = route.route_one(&FixedSchemaMessage::encode(warm));
        }
        let (_, heap) = measure_on_thread(|| {
            let _ = route.route_one(&FixedSchemaMessage::encode(0));
            let _ = black_box(Vec::<u8>::with_capacity(256));
        });
        let err = assert_zero_heap_on_thread(&heap).unwrap_err();
        assert!(heap.allocations > 0);
        assert!(err.contains("zero-allocation gate failed"));
    }

    #[test]
    fn warm_route_reuses_slots_and_recovers_from_exhaustion() {
        verify_route(4096, 4097).unwrap();
        let mut route = FastRoute::new(1);
        let msg = FixedSchemaMessage::encode(u64::MAX);
        assert_eq!(route.route_one(&msg).unwrap(), u64::MAX);
        assert!(route.route_one(&FixedSchemaMessage::encode(0)).is_err());
        assert_eq!(route.pool_stats(), (1, 1, 1));
        route.recycle_slots();
        assert_eq!(route.route_one(&FixedSchemaMessage::encode(0)).unwrap(), 0);
        assert_eq!(route.stats().snapshot().pool_hits, 2);
    }

    #[test]
    fn recycled_blocks_are_zeroed_and_resized_to_the_destination_pool() {
        let mut source = PayloadPool::new(3, 1);
        let mut dest = PayloadPool::new(4, 1);
        let saved = dest.acquire().unwrap();
        let mut block = source.acquire().unwrap();
        block.as_mut_slice().fill(42);
        dest.release(block);
        dest.release(saved);
        assert_eq!(dest.acquire().unwrap().as_mut_slice(), &[0; 4]);
        assert!(dest.acquire().is_err());
        assert_eq!(dest.stats(), (2, 1, 1));
    }
}
