use std::fs;
use std::path::PathBuf;

use connect_store::{
    AdmitRequest, CrashPoint, LegSpec, SettleLeg, Store, StoreError, StoreOptions,
};
use sha2::{Digest, Sha256};

fn temp_db(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("connect-f02-{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir.join("inbox.sqlite")
}

fn request(origin: &str, body: &[u8], epoch: i64) -> AdmitRequest {
    AdmitRequest {
        route_id: "lab".into(),
        generation: "g1".into(),
        lane_id: "p0".into(),
        origin_tuple: origin.into(),
        digest: hex::encode(Sha256::digest(body)),
        schema_ref: "order-v1".into(),
        plan_fingerprint: "plan-1".into(),
        mapped_bytes: body.to_vec(),
        producer_id: "connect-f02".into(),
        legs: vec![LegSpec {
            destination: "volts".into(),
            body: body.to_vec(),
        }],
        epoch,
    }
}

fn open_route(path: &PathBuf) -> Store {
    let store = Store::open(path, StoreOptions::default()).unwrap();
    let _ = store.create_route("lab", "g1", "hash");
    store.acquire_lease("lab", 1).unwrap();
    store
}

#[test]
fn thousand_seeded_crash_schedules_keep_prefix_and_identity() {
    for seed in 0..1000u64 {
        let path = temp_db(&format!("sched-{seed}"));
        let crash = match seed % 5 {
            0 => CrashPoint::BeforeT1,
            1 => CrashPoint::AfterT1,
            2 => CrashPoint::AfterSend,
            3 => CrashPoint::AfterT2,
            _ => CrashPoint::AfterT3,
        };
        {
            let mut store = Store::open(
                &path,
                StoreOptions {
                    crash_at: Some(crash),
                    ..StoreOptions::default()
                },
            )
            .unwrap();
            store.create_route("lab", "g1", "hash").unwrap();
            store.acquire_lease("lab", 1).unwrap();
            let first = request("evt-1", b"one", 1);
            let _ = store.admit(&first);
            let _ = store.mark_sent("lab", "g1", "p0", 1, 1);
            let _ = store.settle_leg(SettleLeg {
                route_id: "lab",
                generation: "g1",
                lane_id: "p0",
                ordinal: 1,
                destination: "volts",
                leg_index: 0,
                receipt: "ack-1",
                epoch: 1,
            });
            let _ = store.confirm_source("lab", "g1", "p0", "1", 1);
        }
        let mut store = open_route(&path);
        let retry = store.admit(&request("evt-1", b"one", 1)).unwrap();
        if crash == CrashPoint::BeforeT1 {
            assert_eq!(retry, 1);
        } else {
            assert_eq!(retry, 1, "retry must reuse ordinal for seed {seed}");
        }
        store.mark_sent("lab", "g1", "p0", 1, 1).ok();
        store
            .settle_leg(SettleLeg {
                route_id: "lab",
                generation: "g1",
                lane_id: "p0",
                ordinal: 1,
                destination: "volts",
                leg_index: 0,
                receipt: "ack-1",
                epoch: 1,
            })
            .unwrap();
        let second = store.admit(&request("evt-2", b"two", 1)).unwrap();
        assert_eq!(second, 2);
        let (admitted, safe) = store.lane_progress("lab", "g1", "p0").unwrap();
        assert_eq!(admitted, 2);
        assert!(safe <= 1, "safe prefix crossed a hole at seed {seed}");
        store
            .settle_leg(SettleLeg {
                route_id: "lab",
                generation: "g1",
                lane_id: "p0",
                ordinal: 2,
                destination: "volts",
                leg_index: 0,
                receipt: "ack-2",
                epoch: 1,
            })
            .unwrap();
        let (_, safe) = store.lane_progress("lab", "g1", "p0").unwrap();
        assert_eq!(safe, 2);
        let _ = fs::remove_file(&path);
    }
}

#[test]
fn hole_blocks_later_settlement() {
    let path = temp_db("hole");
    let mut store = open_route(&path);
    store.admit(&request("a", b"a", 1)).unwrap();
    store.admit(&request("b", b"b", 1)).unwrap();
    store.admit(&request("c", b"c", 1)).unwrap();
    store
        .settle_leg(SettleLeg {
            route_id: "lab",
            generation: "g1",
            lane_id: "p0",
            ordinal: 1,
            destination: "volts",
            leg_index: 0,
            receipt: "ack-a",
            epoch: 1,
        })
        .unwrap();
    store
        .settle_leg(SettleLeg {
            route_id: "lab",
            generation: "g1",
            lane_id: "p0",
            ordinal: 3,
            destination: "volts",
            leg_index: 0,
            receipt: "ack-c",
            epoch: 1,
        })
        .unwrap();
    let (_, safe) = store.lane_progress("lab", "g1", "p0").unwrap();
    assert_eq!(safe, 1);
}

#[test]
fn stale_lease_and_full_disk_stop_admission() {
    let path = temp_db("lease");
    let mut store = Store::open(
        &path,
        StoreOptions {
            quota_bytes: 1,
            ..StoreOptions::default()
        },
    )
    .unwrap();
    store.create_route("lab", "g1", "hash").unwrap();
    store.acquire_lease("lab", 2).unwrap();
    let stale = store.admit(&request("evt", b"one", 1));
    assert!(matches!(stale, Err(StoreError::Fenced)));

    store.acquire_lease("lab", 2).unwrap();
    let full = store.admit(&request("evt", b"one", 2));
    assert!(matches!(full, Err(StoreError::DiskFull)));
}

#[test]
fn independent_route_storage_survives_neighbour_failure() {
    let left = temp_db("left");
    let right = temp_db("right");
    let mut healthy = open_route(&right);
    {
        let mut failing = Store::open(
            &left,
            StoreOptions {
                quota_bytes: 1,
                ..StoreOptions::default()
            },
        )
        .unwrap();
        failing.create_route("lab", "g1", "hash").unwrap();
        failing.acquire_lease("lab", 1).unwrap();
        assert!(matches!(
            failing.admit(&request("evt", b"one", 1)),
            Err(StoreError::DiskFull)
        ));
    }
    healthy.admit(&request("evt", b"one", 1)).unwrap();
    healthy
        .settle_leg(SettleLeg {
            route_id: "lab",
            generation: "g1",
            lane_id: "p0",
            ordinal: 1,
            destination: "volts",
            leg_index: 0,
            receipt: "ack",
            epoch: 1,
        })
        .unwrap();
    let (_, safe) = healthy.lane_progress("lab", "g1", "p0").unwrap();
    assert_eq!(safe, 1);
}

#[test]
fn corrupt_backup_fails_integrity() {
    let path = temp_db("corrupt");
    fs::write(&path, b"not a sqlite database").unwrap();
    let err = Store::open(&path, StoreOptions::default());
    assert!(err.is_err());
}

#[test]
fn stale_backup_is_rejected() {
    let path = temp_db("backup");
    let store = open_route(&path);
    let backup = path.with_extension("bak");
    store.backup(&backup).unwrap();
    let dest = path.with_extension("restore");
    match Store::restore_checked(&backup, &dest, "g2") {
        Err(StoreError::StaleBackup) => {}
        other => panic!("expected stale backup, got {:?}", other.err()),
    }
}

#[test]
fn divergent_retry_blocks() {
    let path = temp_db("divergent");
    let mut store = open_route(&path);
    store.admit(&request("evt", b"one", 1)).unwrap();
    let err = store.admit(&request("evt", b"two", 1)).unwrap_err();
    assert!(matches!(err, StoreError::Divergent(_)));
}
