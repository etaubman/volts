use std::time::{Duration, Instant};
use volts_instrument::wave9::{
    verify_bounded_burst, BoundedBurstQueue, BurstOffer, HotPathStage, HotPathTelemetryBuilder,
};
use volts_instrument::{AllocationStats, InstrumentationSnapshot, QueueTelemetry, TestHooks};

#[test]
fn measurements_distinguish_absent_counters_depth_and_cumulative_delay() {
    let queues = QueueTelemetry::default();
    let stats = AllocationStats::default();
    assert!(InstrumentationSnapshot::capture(None, &queues)
        .allocation
        .is_none());
    for size in [5, 7, 0] {
        stats.record_allocation(size);
        queues.set_ingress_depth(size);
        queues.set_delivery_depth(size + 1);
        queues.add_ingress_delay_ns(size);
        queues.add_delivery_delay_ns(size * 2);
    }
    stats.record_pool_hit();
    stats.record_pool_miss();
    let snapshot = InstrumentationSnapshot::capture(Some(&stats), &queues);
    let alloc = snapshot.allocation.unwrap();
    assert_eq!(
        (
            alloc.allocations,
            alloc.bytes_allocated,
            alloc.high_water_bytes
        ),
        (3, 12, 12)
    );
    assert_eq!((alloc.pool_hits, alloc.pool_misses), (1, 1));
    let q = snapshot.queues;
    assert_eq!((q.ingress_depth, q.delivery_depth), (0, 1));
    assert_eq!((q.ingress_delay_ns, q.delivery_delay_ns), (12, 24));
    for id in ["X01", "V21", "P01"] {
        let hooks = TestHooks::for_verification_gate(id);
        assert_eq!(hooks.allocation_enabled, id != "P01");
        assert!(hooks.portable_filter_only);
    }
}

#[test]
fn burst_depth_counts_only_growth_under_both_overflow_policies() {
    let mut queue = BoundedBurstQueue::with_capacity(3);
    assert!(queue.is_empty());
    assert_eq!(verify_bounded_burst(10, |i| queue.offer_reject(i)), 3);
    assert_eq!(queue.counters(), (3, 0, 7));
    assert_eq!(queue.offer_drop_oldest(10), BurstOffer::DroppedOldest);
    assert_eq!(queue.counters(), (4, 1, 7));
    assert_eq!(queue.max_depth_seen(), 3);
    let mut latest = BoundedBurstQueue::with_capacity(0);
    assert_eq!(verify_bounded_burst(11, |i| latest.offer_drop_oldest(i)), 1);
    assert_eq!(latest.counters(), (11, 10, 0));
}

#[test]
fn independent_hot_path_stages_convert_nanoseconds_to_microseconds() {
    use HotPathStage::*;
    let mut builder = HotPathTelemetryBuilder::with_sample_budget(3);
    assert_eq!(builder.finish().publish.p99_us, 0);
    for (i, stage) in [Publish, SowUpsert, FanOut, AgentBusDispatch]
        .into_iter()
        .enumerate()
    {
        let r = builder.recorder(stage);
        assert!(r.is_empty());
        for n in [3, 1, 2] {
            r.record(Duration::from_nanos((i as u64 * 10 + n) * 1000 + 999));
        }
        assert_eq!(r.len(), 3);
    }
    let t = builder.finish();
    assert_eq!(
        (
            t.publish.p50_us,
            t.sow_upsert.p95_us,
            t.fan_out.p99_us,
            t.agent_bus_dispatch.p999_us
        ),
        (2, 13, 23, 33)
    );
    builder.recorder(Publish).record_instant(Instant::now());
    assert_eq!(builder.recorder(Publish).len(), 4);
}
