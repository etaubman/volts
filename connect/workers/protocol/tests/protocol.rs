use connect_worker::{
    rpc::{envelope::Op, settlement::Outcome, *},
    Session, Task, MAX_BYTES,
};
use prost::Message;
use std::path::PathBuf;
fn db(label: &str) -> PathBuf {
    std::env::temp_dir().join(format!("worker-{label}-{}.sqlite", std::process::id()))
}
fn hello() -> Envelope {
    Envelope {
        epoch: 0,
        op: Some(Op::Hello(Hello {
            principal: "orders".into(),
            major: 1,
            minor: 1,
            schema: "v1".into(),
            capabilities: vec![
                "credit".into(),
                "checkpoint".into(),
                "idempotent".into(),
                "optional".into(),
            ],
        })),
    }
}
fn frame(epoch: u64, op: Op) -> Envelope {
    Envelope {
        epoch,
        op: Some(op),
    }
}
fn credit(epoch: u64) -> Envelope {
    frame(
        epoch,
        Op::Credit(Credit {
            records: 1,
            bytes: MAX_BYTES as u32,
        }),
    )
}
fn ack(epoch: u64, outcome: Outcome) -> Envelope {
    frame(
        epoch,
        Op::Settle(Settlement {
            ordinal: 1,
            event_id: "source-1".into(),
            outcome: outcome as i32,
        }),
    )
}
fn sent(task: &mut Task, session: &mut Session, epoch: u64) -> Record {
    let Some(Op::Record(record)) = task.receive(session, credit(epoch)).unwrap().op else {
        panic!()
    };
    record
}
#[test]
fn reject_invalid_peer_version_schema_and_operations() {
    let path = db("deny");
    let mut task = Task::open(&path, "orders", "v1", true).unwrap();
    for i in 0..4 {
        let mut request = hello();
        if let Some(Op::Hello(h)) = &mut request.op {
            match i {
                0 => h.major += 1,
                1 => h.principal = "wrong".into(),
                2 => h.schema = "v2".into(),
                _ => h.capabilities.clear(),
            }
        }
        assert!(task.hello(request).is_err());
    }
    let (mut session, response) = task.hello(hello()).unwrap();
    assert_eq!(response.epoch, 1);
    let Some(Op::Hello(h)) = response.op else {
        panic!()
    };
    assert_eq!(h.capabilities, ["checkpoint", "credit", "idempotent"]);
    let unknown = Envelope::decode(&[8, 1, 0x9a, 6, 0][..]).unwrap();
    assert!(task.receive(&mut session, unknown).is_err());
    assert!(task.receive(&mut session, hello()).is_err());
    assert!(Task::open(&path, "orders", "v2", true).is_err());
    assert_eq!(task.prefix().unwrap(), 0);
}

#[test]
fn compatible_minor_versions_share_one_corpus() {
    for minor in [0, 1, 7] {
        let mut task = Task::open(&db(&format!("minor-{minor}")), "orders", "v1", true).unwrap();
        task.enqueue("source-1", b"body").unwrap();
        let mut request = hello();
        if let Some(Op::Hello(h)) = &mut request.op {
            h.minor = minor;
        }
        let (mut session, reply) = task.hello(request).unwrap();
        let Some(Op::Hello(negotiated)) = reply.op else {
            panic!()
        };
        assert_eq!(negotiated.minor, minor.min(1));
        let heartbeat = frame(1, Op::Heartbeat(Heartbeat { counter: 1 }));
        assert_eq!(
            task.receive(&mut session, heartbeat.clone()).unwrap(),
            heartbeat
        );
        assert!(task.receive(&mut session, heartbeat).is_err());
        assert_eq!(sent(&mut task, &mut session, 1).payload, b"body");
        assert!(task.receive(&mut session, credit(1)).is_err());
        let mut bytes = ack(1, Outcome::Confirmed).encode_to_vec();
        bytes.extend([0x98, 6, 1]); // optional unknown varint field 99
        let checkpoint = task
            .receive(&mut session, Envelope::decode(bytes.as_slice()).unwrap())
            .unwrap();
        assert_eq!(task.prefix().unwrap(), 1);
        assert!(task
            .receive(&mut session, ack(1, Outcome::Confirmed))
            .is_err());
        assert!(task
            .receive(
                &mut session,
                frame(1, Op::Checkpoint(Barrier { through: 2 }))
            )
            .is_err());
        task.receive(&mut session, checkpoint).unwrap();
        let drain = task.receive(&mut session, credit(1)).unwrap();
        task.receive(&mut session, drain).unwrap();
        assert!(session.closed());
    }
}
#[test]
fn takeover_rejects_stale_and_preserves_confirmed_event() {
    let path = db("takeover");
    let mut old = Task::open(&path, "orders", "v1", true).unwrap();
    old.enqueue("source-1", b"original").unwrap();
    let (mut previous, _) = old.hello(hello()).unwrap();
    let original = sent(&mut old, &mut previous, 1);
    let mut new = Task::open(&path, "orders", "v1", true).unwrap();
    let (mut session, _) = new.hello(hello()).unwrap();
    assert!(old
        .receive(&mut previous, ack(1, Outcome::Confirmed))
        .is_err());
    assert_eq!(sent(&mut new, &mut session, 2), original);
    assert!(new
        .receive(&mut session, ack(1, Outcome::Confirmed))
        .is_err());
    assert_eq!(new.prefix().unwrap(), 0);
    new.receive(&mut session, ack(2, Outcome::Confirmed))
        .unwrap();
    drop(new);
    let mut reopened = Task::open(&path, "orders", "v1", true).unwrap();
    assert_eq!(reopened.prefix().unwrap(), 1);
    reopened.enqueue("source-1", b"original").unwrap();
    assert!(reopened.enqueue("source-1", b"changed").is_err());
    let (mut latest, _) = reopened.hello(hello()).unwrap();
    assert!(reopened.checkpoint_pending().unwrap());
    let barrier = reopened.receive(&mut latest, credit(3)).unwrap();
    assert_eq!(barrier, frame(3, Op::Checkpoint(Barrier { through: 1 })));
    reopened.receive(&mut latest, barrier).unwrap();
    assert!(!reopened.checkpoint_pending().unwrap());
    assert!(matches!(
        reopened.receive(&mut latest, credit(3)).unwrap().op,
        Some(Op::Drain(_))
    ));
}
#[test]
fn uncertain_operations_require_reconciliation() {
    for replay in [true, false] {
        let path = db(&format!("uncertain-{replay}"));
        let mut task = Task::open(&path, "orders", "v1", replay).unwrap();
        task.enqueue("source-1", b"original").unwrap();
        let (mut session, _) = task.hello(hello()).unwrap();
        sent(&mut task, &mut session, 1);
        if replay {
            assert!(task
                .receive(&mut session, ack(1, Outcome::Uncertain))
                .is_err());
        }
        drop(task);
        let mut task = Task::open(&path, "orders", "v1", replay).unwrap();
        let (mut session, _) = task.hello(hello()).unwrap();
        assert!(task.receive(&mut session, credit(2)).is_err());
        assert_eq!(task.prefix().unwrap(), 0);
    }
}
#[test]
fn one_bounded_record_per_credit() {
    let mut task = Task::open(&db("pressure"), "orders", "v1", true).unwrap();
    assert!(task.enqueue("huge", &vec![0; MAX_BYTES + 1]).is_err());
    task.enqueue("source-1", &vec![0; MAX_BYTES]).unwrap();
    let (mut session, _) = task.hello(hello()).unwrap();
    for (records, bytes) in [(0, 1), (2, 65536), (1, 65537), (1, 65535)] {
        assert!(task
            .receive(
                &mut session,
                frame(1, Op::Credit(Credit { records, bytes }))
            )
            .is_err());
    }
    assert_eq!(sent(&mut task, &mut session, 1).payload.len(), MAX_BYTES);
    for _ in 0..1000 {
        assert!(task.receive(&mut session, credit(1)).is_err());
    }
    assert_eq!(task.prefix().unwrap(), 0);
}

#[test]
fn restart_replays_only_pending_barrier_before_more_credit() {
    let path = db("checkpoint");
    let open = || Task::open(&path, "orders", "v1", false).unwrap();
    let mut task = open();
    task.enqueue("source-1", b"first").unwrap();
    task.enqueue("source-2", b"second").unwrap();
    let (mut session, _) = task.hello(hello()).unwrap();
    sent(&mut task, &mut session, 1);
    let lost = task
        .receive(&mut session, ack(1, Outcome::Confirmed))
        .unwrap();
    drop(task);
    let mut task = open();
    let (mut session, _) = task.hello(hello()).unwrap();
    let barrier = task.receive(&mut session, credit(2)).unwrap();
    assert_eq!(barrier, frame(2, Op::Checkpoint(Barrier { through: 1 })));
    assert!(task.receive(&mut session, lost).is_err());
    assert!(task.receive(&mut session, credit(2)).is_err());
    assert!(task.checkpoint_pending().unwrap());
    task.receive(&mut session, barrier).unwrap();
    drop(task);
    let mut task = open();
    assert!(!task.checkpoint_pending().unwrap());
    let (mut session, _) = task.hello(hello()).unwrap();
    assert_eq!(sent(&mut task, &mut session, 3).event_id, "source-2");
}
