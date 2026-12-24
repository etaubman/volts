//! What one commit costs a topic's writer in situations whose cost should not grow with
//! state the commit does not touch. It uses only the engine's public API, so the file can be
//! copied to another revision for comparison:
//!
//! ```bash
//! cargo run --release -p volts-broker --example commit_costs
//! ```

use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tokio::sync::mpsc;
use volts_broker::{Counters, DeliverySink, Engine, OutFrame, SubscribeOptions};
use volts_model::Filter;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

const COMMITS: usize = 2_000;

fn engine() -> Engine {
    let mut eng = Engine::new(
        "g".into(),
        "orders".into(),
        "id".into(),
        Arc::new(Counters::default()),
        65_536,
        512,
        4_096,
    );
    eng.set_sow_max_keys(200_000);
    eng
}

fn doc(i: usize, quantity: usize) -> Value {
    json!({"symbol": format!("S{}", i % 1000), "desk": format!("D{i}"), "currency": "USD",
        "quantity": quantity, "status": "WORKING", "region": "EMEA"})
}

fn publish(eng: &mut Engine, key: usize, doc: Value) {
    let ack = eng
        .publish(format!("K{key:06}"), Some(doc), false, None, "r")
        .unwrap();
    assert_eq!(ack["level"], "APPLIED");
}

fn subscribe(eng: &mut Engine, sid: &str, filter: &str) -> mpsc::Receiver<OutFrame> {
    let (tx, rx) = mpsc::channel(4_096);
    let filter = match filter {
        "" => Filter::match_all(),
        text => Filter::parse(text).unwrap(),
    };
    let sink = Some(DeliverySink::Wire(tx));
    eng.subscribe(
        sid.into(),
        filter,
        SubscribeOptions::default(),
        "r",
        sink,
        None,
    )
    .unwrap();
    rx
}

/// Time `COMMITS` commits, reading every subscriber's queue empty between them.
fn time_commits(
    eng: &mut Engine,
    keys: usize,
    readers: &mut [mpsc::Receiver<OutFrame>],
    tick: bool,
) -> (Vec<Duration>, usize) {
    let mut took = Vec::with_capacity(COMMITS);
    let mut frames = 0;
    for i in 0..COMMITS {
        let (key, doc) = (i * 7919 % keys, doc(i * 7919 % keys, i));
        let started = Instant::now();
        publish(eng, key, doc);
        if tick {
            eng.tick(Instant::now());
        }
        took.push(started.elapsed());
        for rx in readers.iter_mut() {
            while rx.try_recv().is_ok() {
                frames += 1;
            }
        }
    }
    (took, frames)
}

fn report(case: &str, size: usize, (mut took, frames): (Vec<Duration>, usize)) {
    took.sort_unstable();
    let us = |q: usize| took[(took.len() - 1) * q / 100].as_secs_f64() * 1e6;
    println!("{case},{size},{:.1},{:.1},{frames}", us(50), us(99));
}

fn main() {
    println!("case,size,p50_us,p99_us,frames");
    for groups in [100, 1_000, 10_000] {
        let mut eng = engine();
        for i in 0..groups {
            publish(&mut eng, i, doc(i, 1));
        }
        let mut readers = [subscribe(&mut eng, "view:grouped", "")];
        while readers[0].try_recv().is_ok() {}
        let timed = time_commits(&mut eng, groups, &mut readers, true);
        report("grouped view by group count", groups, timed);
    }
    for subs in [1, 10, 100, 1_000] {
        let mut eng = engine();
        let mut readers: Vec<_> = (0..subs)
            .map(|i| subscribe(&mut eng, &format!("s{i}"), ""))
            .collect();
        let timed = time_commits(&mut eng, 1_000, &mut readers, false);
        report("every subscriber matches", subs, timed);
    }
    for subs in [1, 10, 100, 1_000] {
        let mut eng = engine();
        let mut readers: Vec<_> = (0..subs)
            .map(|i| subscribe(&mut eng, &format!("s{i}"), "/quantity > 1000000"))
            .collect();
        let timed = time_commits(&mut eng, 1_000, &mut readers, false);
        report("shared filter that never matches", subs, timed);
    }
    for ended in [0, 1_000, 10_000] {
        let mut eng = engine();
        for i in 0..ended {
            subscribe(&mut eng, "gone", &format!("/field{i} = 'x'"));
            eng.unsubscribe("gone", 1).unwrap();
        }
        let mut readers = [subscribe(&mut eng, "s", "/region = 'EMEA'")];
        let timed = time_commits(&mut eng, 1_000, &mut readers, false);
        report("after ended filters on other fields", ended, timed);
    }
}
