use connect_runtime::{
    persist_intent, recover_successes, retry_delay_ms, settle_durable, Credits, FixtureSink,
    MemoryCheckpoint, MemorySink, MemorySource, Record, Runtime, RuntimeError, Submit,
};
use connect_store::{Store, StoreOptions};
use serde_json::json;

fn record(lane: &str, ordinal: u64) -> Record {
    Record {
        lane: lane.into(),
        ordinal,
        key: format!("k-{ordinal}"),
        bytes: format!("payload-{ordinal}").into_bytes(),
        poison: false,
    }
}

#[test]
fn twice_admitted_load_stays_inside_queue_bounds() {
    let mut source = MemorySource::default();
    for ordinal in 1..=128 {
        source.push(record("a", ordinal));
    }
    let mut runtime = Runtime::new(source, MemoryCheckpoint::default(), 64);
    runtime.add_lane("a", MemorySink::default(), 1, 64, 16 * 1024);
    let mut offered = 0usize;
    while offered < 128 {
        match runtime.admit_from_source(
            "a",
            Credits {
                records: 16,
                bytes: 4096,
            },
        ) {
            Ok(count) => offered += count,
            Err(RuntimeError::Bound | RuntimeError::Admission) => {
                let _ = runtime.dispatch_lane("a");
                let _ = runtime.confirm_lane("a");
            }
            Err(other) => panic!("{other:?}"),
        }
        let (queued, bytes) = runtime.queued("a");
        assert!(queued <= 64, "queue grew to {queued}");
        assert!(bytes <= 16 * 1024, "byte queue grew to {bytes}");
    }
    let (high_records, high_bytes) = runtime.high_water("a");
    assert!(high_records <= 64);
    assert!(high_bytes <= 16 * 1024);
}

#[test]
fn stuck_sink_does_not_stall_a_healthy_lane() {
    let mut source = MemorySource::default();
    for ordinal in 1..=8 {
        source.push(record("stuck", ordinal));
        source.push(record("healthy", ordinal));
    }
    let mut runtime = Runtime::new(source, MemoryCheckpoint::default(), 32);
    let mut stuck = MemorySink::default();
    stuck.stuck = true;
    runtime.add_lane("stuck", stuck, 1, 16, 4096);
    runtime.add_lane("healthy", MemorySink::default(), 1, 16, 4096);
    runtime
        .admit_from_source(
            "stuck",
            Credits {
                records: 8,
                bytes: 4096,
            },
        )
        .unwrap();
    runtime
        .admit_from_source(
            "healthy",
            Credits {
                records: 8,
                bytes: 4096,
            },
        )
        .unwrap();
    for _ in 0..8 {
        assert_eq!(runtime.dispatch_lane("stuck").unwrap(), Submit::Stuck);
        runtime.dispatch_lane("healthy").unwrap();
        runtime.confirm_lane("healthy").unwrap();
    }
    assert_eq!(runtime.sink("healthy").unwrap().applied().len(), 8);
    assert_eq!(runtime.queued("stuck").0, 8);
    assert_eq!(runtime.prefix("healthy"), 8);
}

#[test]
fn restart_does_not_report_unresolved_success() {
    let dir = std::env::temp_dir().join(format!("connect-f06-{}", std::process::id()));
    let _ = std::fs::create_dir_all(&dir);
    let path = dir.join("inbox.sqlite");
    let _ = std::fs::remove_file(&path);
    let mut store = Store::open(&path, StoreOptions::default()).unwrap();
    store.create_route("route-a", "gen-1", "cfg").unwrap();
    persist_intent(
        &mut store,
        "route-a",
        "gen-1",
        "lane-a",
        &record("lane-a", 1),
        1,
    )
    .unwrap();
    persist_intent(
        &mut store,
        "route-a",
        "gen-1",
        "lane-a",
        &record("lane-a", 2),
        1,
    )
    .unwrap();
    settle_durable(
        &mut store,
        "route-a",
        "gen-1",
        "lane-a",
        1,
        1,
        &json!({"op":"ACK","level":"APPLIED","offset":"1","achieved":"DURABLE"}),
    )
    .unwrap();
    drop(store);
    let store = Store::open(&path, StoreOptions::default()).unwrap();
    let successes = recover_successes(&store, "route-a", "gen-1", "lane-a").unwrap();
    assert_eq!(successes, vec![1]);
    assert_eq!(
        store.unresolved("route-a", "gen-1", "lane-a").unwrap(),
        vec![2]
    );
}

#[test]
fn delayed_middle_and_out_of_order_confirmations_hold_the_prefix() {
    let mut source = MemorySource::default();
    for ordinal in 1..=10_000 {
        source.push(record("lane-a", ordinal));
    }
    let mut sink = MemorySink::default();
    sink.delay(5_000);
    let mut runtime = Runtime::new(source, MemoryCheckpoint::default(), 10_000);
    runtime.add_lane("lane-a", sink, 1, 10_000, 2 * 1024 * 1024);
    runtime
        .admit_from_source(
            "lane-a",
            Credits {
                records: 10_000,
                bytes: 2 * 1024 * 1024,
            },
        )
        .unwrap();
    for _ in 0..10_000 {
        runtime.dispatch_lane("lane-a").unwrap();
    }
    for _ in 0..9_999 {
        runtime.confirm_lane("lane-a").unwrap();
        assert!(runtime.prefix("lane-a") <= 4_999);
    }
    assert_eq!(runtime.prefix("lane-a"), 4_999);
    runtime.sink_mut("lane-a").unwrap().release(5_000);
    runtime.confirm_lane("lane-a").unwrap();
    assert_eq!(runtime.prefix("lane-a"), 10_000);
}

#[test]
fn stale_owner_cannot_write_after_handoff() {
    let mut runtime = Runtime::new(MemorySource::default(), MemoryCheckpoint::default(), 8);
    runtime.add_lane("lane-a", MemorySink::default(), 1, 8, 1024);
    runtime.write_with_epoch("lane-a", 1).unwrap();
    runtime.handoff("lane-a", 2).unwrap();
    assert_eq!(
        runtime.write_with_epoch("lane-a", 1).unwrap_err(),
        RuntimeError::Fenced
    );
    runtime.write_with_epoch("lane-a", 2).unwrap();
}

#[test]
fn poison_and_ambiguous_outcomes_block_the_lane() {
    let mut source = MemorySource::default();
    source.push(Record {
        poison: true,
        ..record("lane-a", 1)
    });
    let mut runtime = Runtime::new(source, MemoryCheckpoint::default(), 4);
    runtime.add_lane("lane-a", MemorySink::default(), 1, 4, 1024);
    runtime
        .admit_from_source(
            "lane-a",
            Credits {
                records: 1,
                bytes: 128,
            },
        )
        .unwrap();
    assert_eq!(
        runtime.dispatch_lane("lane-a").unwrap_err(),
        RuntimeError::Poison
    );
    runtime.mark_ambiguous("lane-a", "k-1");
    assert_eq!(
        runtime
            .admit_from_source(
                "lane-a",
                Credits {
                    records: 1,
                    bytes: 128,
                },
            )
            .unwrap_err(),
        RuntimeError::Ambiguous
    );
}

#[test]
fn reader_cut_reaches_the_fixture_sink_only_after_snapshot_end() {
    use connect_volts_io::Reader;
    use serde_json::json;

    let mut reader = Reader::new("sid-1");
    reader
        .apply(&json!({"op":"ACCEPTED","sid":"sid-1","epoch":1,"generation":"g1","partitions":[0]}))
        .unwrap();
    reader
        .apply(&json!({"op":"SNAPSHOT_BEGIN","sid":"sid-1","epoch":1,"dseq":"1","cut":{"0":"4"}}))
        .unwrap();
    reader
        .apply(&json!({"op":"ROWS","sid":"sid-1","epoch":1,"dseq":"2","rows":[{"key":"o-1","version":"1","data":{"id":"o-1"}}]}))
        .unwrap();
    let mut sink = FixtureSink::default();
    for (key, row) in reader.visible() {
        sink.stage(key, row.data.to_string().as_bytes());
    }
    assert!(sink.get("o-1").is_none());
    reader
        .apply(&json!({"op":"SNAPSHOT_END","sid":"sid-1","epoch":1,"dseq":"3","cut":{"0":"4"},"count":"1"}))
        .unwrap();
    for (key, row) in reader.visible() {
        sink.stage(key, row.data.to_string().as_bytes());
    }
    sink.commit();
    reader.confirm_sink(4).unwrap();
    assert!(sink.get("o-1").is_some());
    assert_eq!(reader.progress().confirmed_cut, Some(4));
}

#[test]
fn fan_out_prefix_waits_for_every_leg() {
    let dir = std::env::temp_dir().join(format!("connect-f06-fan-{}", std::process::id()));
    let _ = std::fs::create_dir_all(&dir);
    let path = dir.join("inbox.sqlite");
    let _ = std::fs::remove_file(&path);
    let mut store = Store::open(&path, StoreOptions::default()).unwrap();
    store.create_route("route-a", "gen-1", "cfg").unwrap();
    store
        .admit(&connect_store::AdmitRequest {
            route_id: "route-a".into(),
            generation: "gen-1".into(),
            lane_id: "lane-a".into(),
            origin_tuple: "lane-a:1".into(),
            digest: "ab".into(),
            schema_ref: "orders.v1".into(),
            plan_fingerprint: "f06".into(),
            mapped_bytes: b"one".to_vec(),
            producer_id: "connect-lane-a".into(),
            legs: vec![
                connect_store::LegSpec {
                    destination: "volts".into(),
                    body: b"one".to_vec(),
                },
                connect_store::LegSpec {
                    destination: "audit".into(),
                    body: b"one".to_vec(),
                },
            ],
            epoch: 1,
        })
        .unwrap();
    store
        .settle_leg(connect_store::SettleLeg {
            route_id: "route-a",
            generation: "gen-1",
            lane_id: "lane-a",
            ordinal: 1,
            destination: "volts",
            leg_index: 0,
            receipt: "1",
            epoch: 1,
        })
        .unwrap();
    assert_eq!(
        store.lane_progress("route-a", "gen-1", "lane-a").unwrap().1,
        0
    );
    store
        .settle_leg(connect_store::SettleLeg {
            route_id: "route-a",
            generation: "gen-1",
            lane_id: "lane-a",
            ordinal: 1,
            destination: "audit",
            leg_index: 1,
            receipt: "ok",
            epoch: 1,
        })
        .unwrap();
    assert_eq!(
        store.lane_progress("route-a", "gen-1", "lane-a").unwrap().1,
        1
    );
}

#[test]
fn fixture_sink_commits_only_after_the_cut() {
    let mut sink = FixtureSink::default();
    sink.stage("o-1", b"row");
    assert!(sink.get("o-1").is_none());
    sink.abort();
    sink.stage("o-1", b"row");
    sink.commit();
    assert_eq!(sink.get("o-1"), Some(&b"row"[..]));
}

#[test]
fn retry_jitter_stays_inside_the_recorded_cap() {
    let delay = retry_delay_ms(20261231, 3);
    assert!(delay <= 30_000);
}
