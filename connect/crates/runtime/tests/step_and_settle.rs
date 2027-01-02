use connect_runtime::*;
use connect_store::{Store, StoreOptions};
use serde_json::json;

const ALL: Credits = Credits {
    records: usize::MAX,
    bytes: usize::MAX,
};
fn row(lane: &str, ordinal: u64, size: usize) -> Record {
    Record {
        lane: lane.into(),
        ordinal,
        key: "k".into(),
        bytes: vec![42; size],
        poison: false,
    }
}
fn runtime(n: usize) -> Runtime<MemorySource, MemorySink, MemoryCheckpoint> {
    Runtime::new(MemorySource::default(), MemoryCheckpoint::default(), n)
}

#[test]
fn q04_01_byte_share() {
    let mut rt = runtime(4);
    for (lane, size) in [("a", 64), ("b", 65536)] {
        rt.add_lane(lane, MemorySink::default(), 1, 2, 2 * size);
        for i in 1..=2 {
            rt.source.push(row(lane, i, size));
        }
        rt.admit_from_source(lane, ALL).unwrap();
    }
    let mut trace = String::new();
    let start = std::time::Instant::now();
    while trace.len() < 2048 || start.elapsed() < std::time::Duration::from_secs(10) {
        let lane = rt.step().unwrap().unwrap();
        if trace.len() < 2048 {
            trace.push_str(&lane);
        } else {
            // Pace the extended window to bound the fixture's retained payloads.
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        let n = rt.sink(&lane).unwrap().applied().len();
        rt.source.push(row(
            &lane,
            n as u64 + 2,
            if lane == "a" { 64 } else { 65536 },
        ));
        assert_eq!(rt.admit_from_source(&lane, ALL), Ok(1));
    }
    let bytes = |lane| {
        rt.sink(lane)
            .unwrap()
            .applied()
            .iter()
            .map(|r| r.bytes.len())
            .sum::<usize>()
    };
    let (a, b) = (bytes("a"), bytes("b"));
    eprintln!("trace={trace} bytes={a},{b}");
    assert!(a.abs_diff(b) <= 65536 + (a + b) / 20);
}

#[test]
fn q04_02_one_scan() {
    for stuck in [false, true] {
        let mut rt = runtime(64);
        for i in 0..64 {
            let lane = format!("{i:02}");
            let mut sink = MemorySink::default();
            sink.stuck = stuck && i < 63;
            rt.add_lane(&lane, sink, 1, 1, 64);
            if stuck || i == 63 {
                rt.source.push(row(&lane, 1, 64));
                rt.admit_from_source(&lane, ALL).unwrap();
            }
        }
        assert_eq!(rt.step(), Ok(Some("63".into())));
        assert_eq!(rt.sink("63").unwrap().applied().len(), 1);
        eprintln!("stuck={stuck} skipped=63");
    }
}

struct Over(bool);
impl Source for Over {
    fn poll(&mut self, l: &str, c: Credits) -> Result<Vec<Record>, RuntimeError> {
        Ok(if self.0 {
            (1..=c.records + 1).map(|i| row(l, i as u64, 1)).collect()
        } else {
            vec![row(l, 1, c.bytes + 1)]
        })
    }
    fn commit(&mut self, _: &str, _: &str) -> Result<(), RuntimeError> {
        unreachable!()
    }
}
fn over(records: bool) {
    let mut rt = Runtime::new(Over(records), MemoryCheckpoint::default(), 2);
    rt.add_lane("a", MemorySink::default(), 1, 2, 8);
    let result = rt.admit_from_source("a", ALL);
    eprintln!("charged={:?}", rt.high_water("a"));
    assert_eq!(rt.queued("a"), (0, 0));
    assert!(result.is_err());
}
#[test]
fn q04_03_records() {
    over(true)
}
#[test]
fn q04_03_bytes() {
    over(false)
}

#[test]
fn q04_04_delayed() {
    let mut rt = runtime(10);
    let mut sink = MemorySink::default();
    for i in 1..=4 {
        sink.delay(i);
        rt.source.push(row("a", i, 8));
    }
    rt.add_lane("a", sink, 1, 3, 16);
    assert_eq!(rt.admit_from_source("a", ALL), Ok(2));
    for _ in 0..2 {
        rt.step().unwrap();
    }
    assert_eq!(rt.queued("a"), (0, 0));
    assert_eq!(rt.sink("a").unwrap().applied().len(), 2);
    assert!(rt.admit_from_source("a", ALL).is_err());
    assert_eq!(rt.drain(1), Err(RuntimeError::Deadline));
    rt.sink_mut("a").unwrap().release(1);
    rt.step().unwrap();
    assert_eq!(rt.admit_from_source("a", ALL), Ok(1));
}

#[test]
fn q04_05_prefix_debt() {
    let mut rt = runtime(10000);
    let mut sink = MemorySink::default();
    sink.delay(5000);
    rt.add_lane("a", sink, 1, 10000, 10000);
    for i in 1..=10000 {
        rt.source.push(row("a", i, 1));
    }
    rt.admit_from_source("a", ALL).unwrap();
    for _ in 0..10000 {
        rt.step().unwrap();
    }
    assert_eq!(rt.sink("a").unwrap().applied().len(), 10000);
    assert_eq!(rt.prefix("a"), 4999);
    assert_eq!(rt.drain(2), Err(RuntimeError::Deadline));
    rt.sink_mut("a").unwrap().release(5000);
    rt.drain(1).unwrap();
    assert_eq!(rt.prefix("a"), 10000);
}
struct Fault(Result<Submit, RuntimeError>);
impl Sink for Fault {
    fn submit(&mut self, _: &Record) -> Result<Submit, RuntimeError> {
        self.0.clone()
    }
    fn confirm(&mut self) -> Result<Option<u64>, RuntimeError> {
        Err(RuntimeError::Ambiguous)
    }
}
fn fault(result: Result<Submit, RuntimeError>, expected: RuntimeError) {
    let mut rt = Runtime::new(MemorySource::default(), MemoryCheckpoint::default(), 1);
    rt.add_lane("a", Fault(result), 1, 1, 1);
    rt.source.push(row("a", 1, 1));
    rt.admit_from_source("a", ALL).unwrap();
    assert_eq!(rt.step(), Err(expected));
    assert_eq!(rt.prefix("a"), 0);
    assert!(rt.drain(1).is_err());
}
#[test]
fn q04_06_submit() {
    fault(Err(RuntimeError::Fenced), RuntimeError::Fenced)
}
#[test]
fn q04_06_confirm() {
    fault(Ok(Submit::Accepted), RuntimeError::Ambiguous)
}
#[test]
fn q04_06_poison() {
    fault(Ok(Submit::Poison), RuntimeError::Poison)
}

fn db(label: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!("q04-{label}-{}.sqlite", std::process::id()))
}
#[test]
fn q04_08_late() {
    let path = db("late");
    let mut store = Store::open(&path, StoreOptions::default()).unwrap();
    store.create_route("r", "g", "cfg").unwrap();
    let mut rt = runtime(2);
    let mut sink = MemorySink::default();
    sink.delay(1);
    rt.add_lane("a", sink, 1, 2, 16);
    let rec = row("a", 1, 8);
    persist_intent(&mut store, "r", "g", "a", &rec, 1).unwrap();
    rt.source.push(rec);
    rt.admit_from_source("a", ALL).unwrap();
    rt.step().unwrap();
    store.mark_sent("r", "g", "a", 1, 1).unwrap();
    let start = std::time::Instant::now();
    store.acquire_lease("r", 2).unwrap();
    rt.handoff("a", 2).unwrap();
    eprintln!("handoff={:?}", start.elapsed());
    rt.sink_mut("a").unwrap().release(1);
    let _ = rt.confirm_lane("a");
    let ack = json!({"op":"ACK","level":"APPLIED","offset":"1","achieved":"DURABLE"});
    assert!(settle_durable(&mut store, "r", "g", "a", 1, 1, &ack).is_err());
    drop(store);
    let store = Store::open(path, StoreOptions::default()).unwrap();
    assert_eq!(store.lane_progress("r", "g", "a").unwrap(), (1, 0));
    assert_eq!(rt.prefix("a"), 0);
    assert!(rt.drain(1).is_err());
}

#[test]
fn q04_10_lost_end() {
    let mut reader = connect_volts_io::Reader::new("s");
    reader
        .apply(&json!({"op":"ACCEPTED","sid":"s","epoch":1,"generation":"g1","partitions":[0]}))
        .unwrap();
    reader
        .apply(&json!({"op":"SNAPSHOT_BEGIN","sid":"s","epoch":1,"dseq":"1","cut":{"0":"4"}}))
        .unwrap();
    reader.apply(&json!({"op":"ROWS","sid":"s","epoch":1,"dseq":"2","rows":[{"key":"k","version":"1","data":{}}]})).unwrap();
    assert_eq!(reader.staging_len(), 1);
    reader.interrupt();
    assert!(reader
        .apply(&json!({"op":"ACCEPTED","sid":"s","epoch":2,"generation":"g2","partitions":[0]}))
        .is_err());
    assert!(reader.visible().is_empty());
    assert!(reader.confirm_sink(4).is_err());
    assert!(reader.reconnect_cut().is_err());
}

#[test]
fn q04_11_mixed_pressure() {
    use std::time::{Duration, Instant};
    let mut rt = runtime(32);
    let lanes = ["a", "b", "c", "d"];
    for lane in lanes {
        let mut sink = MemorySink::default();
        if lane == "a" {
            for n in 1..=8 {
                sink.delay(n);
            }
        }
        rt.add_lane(lane, sink, 1, 8, 512);
    }
    let mut offered = [0u64; 4];
    let mut admitted = [0u64; 4];
    let mut last = [0; 4];
    let mut gap = [0; 4];
    let mut turns = 0;
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(60) {
        for (i, lane) in lanes.iter().enumerate() {
            // Keep two windows offered without an unbounded upstream queue.
            while offered[i] < admitted[i] + 16 {
                offered[i] += 1;
                rt.source.push(row(lane, offered[i], 64));
            }
            match rt.admit_from_source(lane, ALL) {
                Ok(n) => admitted[i] += n as u64,
                Err(RuntimeError::Bound | RuntimeError::Admission) => {}
                other => panic!("{other:?}"),
            }
        }
        for _ in 0..8 {
            turns += 1;
            if let Some(lane) = rt.step().unwrap() {
                let i = lanes.iter().position(|&l| l == lane).unwrap();
                gap[i] = gap[i].max(turns - last[i]);
                last[i] = turns;
            }
        }
        for (i, lane) in lanes.iter().enumerate() {
            let sent = rt.sink(lane).unwrap().applied().len() as u64;
            let confirmed = if i == 0 { 0 } else { sent };
            assert_eq!(rt.prefix(lane), confirmed);
            assert_eq!(rt.queued(lane).1, (admitted[i] - sent) as usize * 64);
            assert!((admitted[i] - confirmed) * 64 <= 512);
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(admitted[0], 8);
    assert!(gap[1..].iter().all(|&n| n <= 4));
    eprintln!("offered={offered:?} admitted={admitted:?} max gap={gap:?} turns={turns}");
    for n in 1..=8 {
        rt.sink_mut("a").unwrap().release(n);
    }
    for _ in 0..96 {
        for lane in lanes {
            match rt.admit_from_source(lane, ALL) {
                Ok(_) | Err(RuntimeError::Bound | RuntimeError::Admission) => {}
                other => panic!("{other:?}"),
            }
        }
        rt.step().unwrap();
    }
    rt.drain(0).unwrap();
    for (i, lane) in lanes.iter().enumerate() {
        assert_eq!(rt.prefix(lane), offered[i]);
        let applied = rt.sink(lane).unwrap().applied();
        assert_eq!(applied.len() as u64, offered[i]);
        assert!(applied
            .iter()
            .enumerate()
            .all(|(j, r)| r.ordinal == j as u64 + 1));
    }
}
