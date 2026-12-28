//! What one commit costs a topic's writer, and what deferred grouped-view egress costs
//! subscribers. `commit` times publish (+ optional tick) only; `first_render` and
//! `last_reader` include `into_text` materialization on one or all subscribers.
//!
//! ```bash
//! cargo run --release -p volts-broker --example commit_costs
//! ```

use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tokio::sync::mpsc;
use volts_broker::{Counters, DeliverySink, Engine, OutFrame, SessionWireSink, SubscribeOptions};
use volts_model::Filter;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

const COMMITS: usize = 2_000;

#[derive(Clone, Copy)]
enum Phase {
    /// Like the prior example: dequeue and drop without materializing checksum frames.
    CommitOnly,
    /// First subscriber calls `into_text` (checksum + JSON splice).
    FirstRender,
    /// Every subscriber calls `into_text`.
    LastReader,
}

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
    let sink = Some(DeliverySink::Wire(SessionWireSink::single(tx)));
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

fn drain_drop(rx: &mut mpsc::Receiver<OutFrame>) -> usize {
    let mut frames = 0;
    while rx.try_recv().is_ok() {
        frames += 1;
    }
    frames
}

fn drain_materialize(rx: &mut mpsc::Receiver<OutFrame>) -> (usize, usize) {
    let mut frames = 0;
    let mut bytes = 0;
    while let Ok(frame) = rx.try_recv() {
        let text = frame.into_text();
        bytes += text.len();
        frames += 1;
    }
    (frames, bytes)
}

fn time_phase(
    eng: &mut Engine,
    keys: usize,
    readers: &mut [mpsc::Receiver<OutFrame>],
    tick: bool,
    phase: Phase,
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
        match phase {
            Phase::CommitOnly => {
                for rx in readers.iter_mut() {
                    frames += drain_drop(rx);
                }
            }
            Phase::FirstRender => {
                if let Some(rx) = readers.first_mut() {
                    frames += drain_materialize(rx).0;
                }
                for rx in readers.iter_mut().skip(1) {
                    frames += drain_drop(rx);
                }
            }
            Phase::LastReader => {
                for rx in readers.iter_mut() {
                    frames += drain_materialize(rx).0;
                }
            }
        }
        took.push(started.elapsed());
    }
    (took, frames)
}

fn report(case: &str, size: usize, phase: &str, (mut took, frames): (Vec<Duration>, usize)) {
    took.sort_unstable();
    let us = |q: usize| took[(took.len() - 1) * q / 100].as_secs_f64() * 1e6;
    println!("{case},{size},{phase},{:.1},{:.1},{frames}", us(50), us(99));
}

fn seed_groups(eng: &mut Engine, groups: usize) {
    for i in 0..groups {
        publish(eng, i, doc(i, 1));
    }
}

fn run_grouped_case(groups: usize, readers_n: usize, phase: Phase, label: &str) {
    let mut eng = engine();
    seed_groups(&mut eng, groups);
    let sids: Vec<String> = (0..readers_n)
        .map(|i| {
            if i == 0 {
                "view:grouped".into()
            } else {
                format!("view:grouped:{i}")
            }
        })
        .collect();
    let mut readers: Vec<_> = sids
        .iter()
        .map(|sid| subscribe(&mut eng, sid, ""))
        .collect();
    for rx in readers.iter_mut() {
        while rx.try_recv().is_ok() {}
    }
    let timed = time_phase(&mut eng, groups, &mut readers, true, phase);
    report(
        &format!("grouped view ({readers_n} reader(s))"),
        groups,
        label,
        timed,
    );
}

fn main() {
    println!("case,size,phase,p50_us,p99_us,frames");
    let group_sizes = [1usize, 32, 33, 1_000, 10_000];
    let reader_counts = [1usize, 8];
    for &groups in &group_sizes {
        for &readers_n in &reader_counts {
            run_grouped_case(groups, readers_n, Phase::CommitOnly, "commit");
            run_grouped_case(groups, readers_n, Phase::FirstRender, "first_render");
            run_grouped_case(groups, readers_n, Phase::LastReader, "last_reader");
        }
    }
    for subs in [1, 10, 100, 1_000] {
        let mut eng = engine();
        let mut readers: Vec<_> = (0..subs)
            .map(|i| subscribe(&mut eng, &format!("s{i}"), ""))
            .collect();
        let timed = time_phase(&mut eng, 1_000, &mut readers, false, Phase::LastReader);
        report("every subscriber matches", subs, "commit+drain", timed);
    }
    for subs in [1, 10, 100, 1_000] {
        let mut eng = engine();
        let mut readers: Vec<_> = (0..subs)
            .map(|i| subscribe(&mut eng, &format!("s{i}"), "/quantity > 1000000"))
            .collect();
        let timed = time_phase(&mut eng, 1_000, &mut readers, false, Phase::LastReader);
        report(
            "shared filter that never matches",
            subs,
            "commit+drain",
            timed,
        );
    }
    for ended in [0, 1_000, 10_000] {
        let mut eng = engine();
        for i in 0..ended {
            subscribe(&mut eng, "gone", &format!("/field{i} = 'x'"));
            eng.unsubscribe("gone", 1).unwrap();
        }
        let mut readers = [subscribe(&mut eng, "s", "/region = 'EMEA'")];
        let timed = time_phase(&mut eng, 1_000, &mut readers, false, Phase::LastReader);
        report(
            "after ended filters on other fields",
            ended,
            "commit+drain",
            timed,
        );
    }
}
