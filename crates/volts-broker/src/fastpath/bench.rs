//! Broker fast-path Wave 9 micro-benchmarks.

use std::hint::black_box;
use std::sync::Arc;
use std::time::Instant;

use serde_json::json;
use tokio::sync::RwLock;
use volts_instrument::wave9::{assert_ops_floor, assert_p99_within, bench_row, HotPathBenchRow};
use volts_model::{Filter, OrderRow, RowDoc};
use volts_types::TopicKey;

use super::fanout_coalesce::SowFanoutCoalescer;
use super::topic_shards::ShardedTopicEngines;
use crate::engine::Engine;
use crate::metrics::Counters;
use crate::routing::SubscriptionRouter;

pub const BUDGET_SUB_ROUTER_CANDIDATES_P99_US: u64 = 40;
pub const BUDGET_FANOUT_COALESCE_P99_US: u64 = 30;
pub const MIN_SUB_ROUTER_OPS: f64 = 40_000.0;

/// Remove `count` subscriptions that share one match-all predicate (E08 isolation).
pub fn bench_shared_subscription_remove(count: usize, warmup: u32) -> HotPathBenchRow {
    let filter = Filter::match_all();
    let name: &'static str = match count {
        1_000 => "remove_1000",
        5_000 => "remove_5000",
        20_000 => "remove_20000",
        _ => "remove_shared",
    };
    for _ in 0..warmup {
        let mut router = SubscriptionRouter::default();
        for slot in 0..count {
            router.insert(slot, &filter);
        }
        for slot in 0..count {
            router.remove(slot);
        }
    }
    let mut router = SubscriptionRouter::default();
    for slot in 0..count {
        router.insert(slot, &filter);
    }
    let mut samples = Vec::with_capacity(count);
    let start = Instant::now();
    for slot in 0..count {
        let t0 = Instant::now();
        router.remove(slot);
        samples.push(t0.elapsed().as_nanos() as u64);
        black_box(router.is_empty());
    }
    bench_row(name, count as u64, start, samples)
}

pub fn bench_subscription_router_candidates(iterations: u64) -> HotPathBenchRow {
    let mut router = SubscriptionRouter::default();
    for slot in 0..64 {
        let filter = if slot % 3 == 0 {
            Filter::parse(&format!("/symbol = 'SYM{}'", slot % 8))
                .unwrap_or_else(|_| Filter::match_all())
        } else {
            Filter::match_all()
        };
        router.insert(slot, &filter);
    }
    let row = OrderRow {
        key: "k".into(),
        region: "EMEA".into(),
        status: "WORKING".into(),
        filled: None,
    };
    let doc_before = json!({"symbol":"SYM3","qty":1});
    let doc_after = json!({"symbol":"SYM3","qty":2});
    let before = RowDoc {
        row: &row,
        doc: Some(&doc_before),
    };
    let after = RowDoc {
        row: &row,
        doc: Some(&doc_after),
    };
    let mut slots = Vec::new();
    let mut samples = Vec::with_capacity(iterations as usize);
    let start = Instant::now();
    for _ in 0..iterations {
        let t0 = Instant::now();
        router.candidates(
            Some(&before),
            Some(&after),
            crate::doc::IndexTouch::All,
            &mut slots,
        );
        black_box(slots.len());
        samples.push(t0.elapsed().as_nanos() as u64);
    }
    bench_row("sub_router_candidates", iterations, start, samples)
}

/// Offers more distinct keys than the window holds, so every 64th offer also flushes.
pub fn bench_fanout_coalesce(iterations: u64) -> HotPathBenchRow {
    const WINDOW: usize = 64;
    let mut c = SowFanoutCoalescer::new(WINDOW);
    let mut samples = Vec::with_capacity(iterations as usize);
    let mut flushed = 0;
    let start = Instant::now();
    for i in 0..iterations {
        let t0 = Instant::now();
        let key: Arc<str> = Arc::from(format!("k{}", i % 256));
        let body: Arc<str> = Arc::from(format!("{{\"i\":{i}}}"));
        assert!(c.offer(key, body), "a full window was not flushed");
        if c.flush_if_full() {
            for item in c.drain() {
                black_box(item);
                flushed += 1;
            }
        }
        samples.push(t0.elapsed().as_nanos() as u64);
    }
    assert_eq!(flushed + c.len() as u64, iterations, "every key was new");
    assert!(flushed > 0, "the window never filled");
    bench_row("fanout_coalesce", iterations, start, samples)
}

/// Looks up open topics in a populated directory.
pub fn bench_topic_shard_lookup(iterations: u64) -> HotPathBenchRow {
    let shards = ShardedTopicEngines::new();
    let keys: Vec<TopicKey> = (0..64)
        .map(|i| TopicKey::new(format!("orders.{i}")))
        .collect();
    let counters = Arc::new(Counters::default());
    for key in &keys {
        let engine = Engine::new(
            "bench".into(),
            key.as_str().into(),
            key.as_str().into(),
            counters.clone(),
            16,
            16,
            16,
        );
        shards.insert(key.clone(), Arc::new(RwLock::new(engine)));
    }
    let mut samples = Vec::with_capacity(iterations as usize);
    let start = Instant::now();
    for i in 0..iterations as usize {
        let key = &keys[i % keys.len()];
        let t0 = Instant::now();
        let found = black_box(shards.get(key));
        samples.push(t0.elapsed().as_nanos() as u64);
        assert!(found.is_some(), "lookup missed an open topic");
    }
    bench_row("topic_shard_lookup", iterations, start, samples)
}

pub fn assert_broker_wave9_budget(row: &HotPathBenchRow) {
    match row.name {
        "sub_router_candidates" => {
            assert_p99_within(row, BUDGET_SUB_ROUTER_CANDIDATES_P99_US);
            assert_ops_floor(row, MIN_SUB_ROUTER_OPS);
        }
        "fanout_coalesce" => assert_p99_within(row, BUDGET_FANOUT_COALESCE_P99_US),
        "topic_shard_lookup" => assert_p99_within(row, 5),
        _ => {}
    }
}
