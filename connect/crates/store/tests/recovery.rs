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

#[test]
fn q04_07_duplicate_and_reordered_legs() {
    let path = temp_db("legs");
    let mut store = open_route(&path);
    for origin in ["one", "two"] {
        let mut req = request(origin, origin.as_bytes(), 1);
        req.legs.push(LegSpec {
            destination: "audit".into(),
            body: req.mapped_bytes.clone(),
        });
        store.admit(&req).unwrap();
    }
    let mut seen = std::collections::BTreeSet::new();
    for (ordinal, index) in [(2, 1), (1, 0), (1, 0), (2, 0), (2, 1), (1, 1), (1, 1)] {
        seen.insert((ordinal, index));
        let expected = (1..=2)
            .take_while(|&n| (0..2).all(|i| seen.contains(&(n, i))))
            .count() as i64;
        let safe = store
            .settle_leg(SettleLeg {
                route_id: "lab",
                generation: "g1",
                lane_id: "p0",
                ordinal,
                destination: ["volts", "audit"][index as usize],
                leg_index: index,
                receipt: "ok",
                epoch: 1,
            })
            .unwrap();
        assert_eq!(safe, expected);
    }
    drop(store);
    assert_eq!(
        open_route(&path).lane_progress("lab", "g1", "p0").unwrap(),
        (2, 2)
    );
}

#[test]
fn q04_09_reopen() {
    use std::process::{exit, Command};
    if let Ok(stage) = std::env::var("Q04_CRASH_STAGE") {
        let path = PathBuf::from(std::env::var_os("Q04_DB").unwrap());
        let mut store = open_route(&path);
        store.admit(&request("key:1", b"first", 1)).unwrap();
        if stage == "intent" {
            exit(70);
        }
        store.mark_sent("lab", "g1", "p0", 1, 1).unwrap();
        fs::write(path.with_extension("remote"), b"key:1 first").unwrap();
        if stage == "accepted" {
            exit(71);
        }
        assert_eq!(
            fs::read(path.with_extension("remote")).unwrap(),
            b"key:1 first"
        );
        exit(72);
    }
    for (stage, code) in [("intent", 70), ("accepted", 71), ("receipt", 72)] {
        let path = temp_db(stage);
        let status = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "q04_09_reopen"])
            .env("Q04_CRASH_STAGE", stage)
            .env("Q04_DB", &path)
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(code));
        let mut store = open_route(&path);
        assert_eq!(store.unresolved("lab", "g1", "p0").unwrap(), vec![1]);
        let conn = rusqlite::Connection::open(&path).unwrap();
        let original:(String,Vec<u8>,String,i64,Vec<u8>)=conn.query_row("SELECT origin_tuple,mapped_bytes,producer_id,producer_seq,body FROM event JOIN leg USING(route_id,source_generation,lane_id,ordinal)",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))).unwrap();
        assert_eq!(
            original,
            (
                "key:1".into(),
                b"first".to_vec(),
                "connect-f02".into(),
                1,
                b"first".to_vec()
            )
        );
        assert_eq!(store.admit(&request("key:1", b"first", 1)).unwrap(), 1);
        store.admit(&request("key:2", b"second", 1)).unwrap();
        assert!(
            store.mark_sent("lab", "g1", "p0", 2, 1).is_err(),
            "unresolved predecessor after {stage}"
        );
        let remote = path.with_extension("remote");
        if stage == "intent" {
            assert!(!remote.exists());
            store.mark_sent("lab", "g1", "p0", 1, 1).unwrap();
            fs::write(&remote, b"key:1 first").unwrap();
        }
        assert_eq!(fs::read(remote).unwrap(), b"key:1 first");
        store
            .settle_leg(SettleLeg {
                route_id: "lab",
                generation: "g1",
                lane_id: "p0",
                ordinal: 1,
                destination: "volts",
                leg_index: 0,
                receipt: "verified",
                epoch: 1,
            })
            .unwrap();
        store.mark_sent("lab", "g1", "p0", 2, 1).unwrap();
    }
}
