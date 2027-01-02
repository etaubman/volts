//! Q22-01. Count deep copies of a uniquely sized old JSON string only in this
//! integration binary. Shared Arc handles do not copy the string.
use serde_json::json;
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};
use volts_broker::{Engine, SubscribeOptions};
use volts_model::Filter;

const OLD_LEN: usize = 30113;
struct Probe;
static COPIES: AtomicUsize = AtomicUsize::new(0);
#[global_allocator]
static ALLOC: Probe = Probe;

// SAFETY: this allocator only observes layout sizes using a nonallocating
// counter. All pointers and layouts are forwarded unchanged to System.
unsafe impl GlobalAlloc for Probe {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if layout.size() == OLD_LEN {
            COPIES.fetch_add(1, Ordering::Relaxed);
        }
        // SAFETY: the caller supplied the required nonempty layout.
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, p: *mut u8, layout: Layout) {
        // SAFETY: all allocations came from System with the same layout.
        unsafe { System.dealloc(p, layout) }
    }
}

fn replace(engine: &mut Engine, base: u64) {
    let old = json!({"marker":"m".repeat(OLD_LEN),"qty":1});
    let before = COPIES.load(Ordering::Relaxed);
    let copy = std::hint::black_box(old.clone());
    assert_eq!(
        COPIES.load(Ordering::Relaxed) - before,
        1,
        "positive control"
    );
    assert_eq!(copy, old);
    let first = engine
        .publish("key".into(), Some(old), false, None, "seed")
        .unwrap();
    assert_eq!(first["offset"], (base + 1).to_string());
    let before = COPIES.load(Ordering::Relaxed);
    let ack = engine
        .publish(
            "key".into(),
            Some(json!({"marker":"new","qty":2})),
            false,
            None,
            "replace",
        )
        .unwrap();
    let copies = COPIES.load(Ordering::Relaxed) - before;
    assert_eq!(ack["offset"], (base + 2).to_string());
    assert_eq!(copies, 0, "B13-6 deep copies at offset {}", base + 2);
}

#[test]
fn q22_01_no_before_image_copy_without_consumers() {
    let mut engine = Engine::new(
        "g".into(),
        "orders".into(),
        "t".into(),
        Default::default(),
        128,
        128,
        128,
    );
    replace(&mut engine, 0);
    let frames: Vec<_> = engine
        .subscribe(
            "temporary".into(),
            Filter::match_all(),
            SubscribeOptions::default(),
            "s",
            None,
            None,
        )
        .unwrap()
        .into_iter()
        .map(|f| f.render().to_value())
        .collect();
    assert!(
        frames.iter().any(|v| v["op"] == "SNAPSHOT_END"),
        "{frames:?}"
    );
    assert!(
        frames
            .iter()
            .any(|v| v["rows"][0]["data"]["marker"] == "new"),
        "{frames:?}"
    );
    let epoch = frames.iter().find_map(|v| v["epoch"].as_u64()).unwrap();
    engine
        .unsubscribe("temporary", epoch.try_into().unwrap())
        .unwrap()
        .unwrap();
    replace(&mut engine, 2);
}
