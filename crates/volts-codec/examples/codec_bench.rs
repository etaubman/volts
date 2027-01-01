//! Isolated profile costs. Use the live workload for transport measurements.
use serde_json::{json, Value};
use std::{hint::black_box, sync::Arc, time::Instant};
use volts_codec::{Codec, Layout, Registry};
use volts_instrument::{measure_on_thread, MeasuredThreadAllocator};
use volts_policy::{Action, LiveAuth, PrincipalSpec};
use volts_schema::manifest::Compiled;

#[global_allocator]
static ALLOCATOR: MeasuredThreadAllocator = MeasuredThreadAllocator;

const MANIFEST: &str = include_str!("../../../spec/sbe/v1/quote.yaml");
const LAYOUT: &[u8] = include_bytes!("../../../spec/sbe/v1/quote.layout.json");
const JSON: &[u8] = include_bytes!("../../../spec/sbe/v1/quote.json");
const SBE: &[u8] = include_bytes!("../../../spec/sbe/v1/quote.sbe");
const PROTO: &[u8] = include_bytes!("../../../spec/sbe/v1/quote.pb");
const N: usize = 100_000;

#[path = "../../../bench/codec_cpu.rs"]
mod clock;
use clock::thread_ns;

fn measure<R>(phase: &str, arm: &str, n: usize, mut f: impl FnMut(usize) -> R) {
    for i in 0..n.min(512) {
        black_box(f(i));
    }
    let before = thread_ns();
    let start = Instant::now();
    let (_, heap) = measure_on_thread(|| {
        for i in 0..n {
            black_box(f(i));
        }
    });
    let wall = start.elapsed().as_nanos();
    let cpu = before
        .zip(thread_ns())
        .and_then(|(a, b)| b.checked_sub(a))
        .map(|ns| ns.to_string())
        .unwrap_or_default();
    println!(
        "{phase},{arm},{n},{wall},{cpu},{},{}",
        heap.allocations, heap.bytes_allocated
    );
}

fn registry(count: usize) {
    let principal: PrincipalSpec = serde_json::from_value(json!({
        "id":"observer","roles":["reader"],"topics":["quotes*"],"tokens":["fixture-only"]}))
    .unwrap();
    let auth = LiveAuth::from_principals(vec![principal]).unwrap();
    let credential = auth.authenticate(Some("fixture-only")).unwrap();
    let mut sidecar: Value = serde_json::from_slice(LAYOUT).unwrap();
    let layouts = Registry::new((1..=count).map(|id| {
        let name = format!("quotes{id}");
        let schema =
            Arc::new(Compiled::parse(MANIFEST.replace("quotes", &name).as_bytes()).unwrap());
        sidecar["topic"] = json!(name);
        sidecar["manifestHash"] = json!(schema.hash());
        sidecar["templateId"] = json!(id);
        Arc::new(Layout::compile(schema, sidecar.to_string().as_bytes()).unwrap())
    }))
    .unwrap();
    let keys: Vec<_> = layouts
        .iter()
        .map(|d| d.binding(Codec::Sbe).unwrap())
        .collect();
    let handles: Vec<_> = keys
        .iter()
        .map(|key| layouts.resolve(key).unwrap())
        .collect();
    let label = format!("registry-{count}");
    measure(&label, "bind-and-authorize", N, |i| {
        let key = black_box(&keys[(i * 7919) % count]);
        auth.authorize(&credential, Action::Subscribe, &key.topic)
            .unwrap();
        layouts.resolve(key).unwrap()
    });
    measure(&label, "cached-and-authorize", N, |i| {
        let handle = black_box(handles[(i * 7919) % count]);
        auth.authorize(&credential, Action::Subscribe, handle.topic())
            .unwrap();
        handle
    });
}

fn main() {
    let mut args = std::env::args().skip(1);
    let validations = match (args.next().as_deref(), args.next()) {
        (None, None) => N,
        (Some("--million"), None) => 1_000_000,
        _ => {
            eprintln!("usage: codec_bench [--million]");
            std::process::exit(2);
        }
    };
    let schema = Arc::new(Compiled::parse(MANIFEST.as_bytes()).unwrap());
    let layout = Layout::compile(schema.clone(), LAYOUT).unwrap();
    let data: Value = serde_json::from_slice(JSON).unwrap();
    for (codec, body) in [(Codec::Sbe, SBE), (Codec::Protobuf, PROTO)] {
        let view = layout.decode(codec, body).unwrap();
        assert_eq!(view.to_json(), data);
        assert_eq!(layout.from_json(codec, view.key(), &data).unwrap(), body);
    }
    println!("phase,arm,operations,wall_ns,thread_cpu_ns,allocations,bytes_allocated");
    // Measure a full schema validation and key extraction on every iteration.
    for (candidate, bytes) in [(Codec::Sbe, SBE), (Codec::Protobuf, PROTO)] {
        for (round, pair) in ["AA", "AB", "BA", "AB", "BA", "AB"].iter().enumerate() {
            let phase = format!("validate-{candidate:?}-{round}-{pair}");
            for arm in pair.chars() {
                if arm == 'A' {
                    measure(&phase, "json", validations, |_| {
                        let document: Value = serde_json::from_slice(black_box(JSON)).unwrap();
                        let key = document["symbol"].as_str().unwrap();
                        layout.schema().validate(key, &document, None).unwrap();
                        black_box(key.len())
                    });
                } else {
                    measure(&phase, &format!("{candidate:?}"), validations, |_| {
                        let view = layout.decode(candidate, black_box(bytes)).unwrap();
                        black_box(view.key().len())
                    });
                }
            }
        }
        let label = format!("{candidate:?}");
        let view = layout.decode(candidate, bytes).unwrap();
        let field = layout.field("price").unwrap();
        measure("bound-read", &label, 1_000_000, |_| {
            view.at(black_box(field))
        });
        measure("named-read", &label, 1_000_000, |_| {
            view.get(black_box("price"))
        });
        measure("owned-copy", &label, N, |_| black_box(view).shared_bytes());
        measure("to-json", &label, N, |_| black_box(view).to_json());
        measure("from-json", &label, N, |_| {
            layout
                .from_json(candidate, "ACME", black_box(&data))
                .unwrap()
        });
        for size in [0, 1, 39, 40, 41, 42, 43, 44, 64, 256, 1024, 4096, 65536] {
            let malformed = vec![0xff; size];
            measure(&format!("reject-{size}"), &label, N, |_| {
                layout.decode(candidate, black_box(&malformed)).unwrap_err()
            });
        }
    }
    measure("compile", "layout", 1_000, |_| {
        Layout::compile(schema.clone(), black_box(LAYOUT)).unwrap()
    });
    for count in [1, 100, 10_000] {
        registry(count);
    }
}
