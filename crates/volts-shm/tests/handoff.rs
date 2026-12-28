#![cfg(target_os = "linux")]

use volts_shm::{HandoffError, HandoffSession, LocalPeer, SessionError};

#[test]
fn approved_local_peer_round_trips_through_ring() {
    let session =
        HandoffSession::bind_local("broker-worker", "orders/live", "ingest").expect("bind");
    let local = LocalPeer::current();
    let mut ring = volts_shm::ShmRing::create(4).unwrap();
    let gen = ring.generation();
    let payload = b"scoped-frame";
    session.push(&mut ring, &local, gen, payload).expect("push");
    let read = session.pop(&mut ring, &local, gen).expect("pop");
    assert_eq!(read, payload);
}

#[test]
fn unapproved_principal_or_scope_is_rejected_cleanly() {
    let session =
        HandoffSession::bind_local("broker-worker", "orders/live", "ingest").expect("bind");
    let local = LocalPeer::current();
    let mut ring = volts_shm::ShmRing::create(2).unwrap();
    let gen = ring.generation();

    let wrong_peer = LocalPeer {
        uid: local.uid.wrapping_add(1),
        gid: local.gid,
        pid: local.pid,
    };
    assert!(matches!(
        session.push(&mut ring, &wrong_peer, gen, b"x"),
        Err(HandoffError::Session(SessionError::DeniedPeer))
    ));

    assert!(matches!(
        session.verify(&local, "orders/archive", "ingest"),
        Err(SessionError::OutOfScopeTopic)
    ));

    assert!(matches!(
        session.verify(&local, "orders/live", "egress"),
        Err(SessionError::OutOfScopeAccess)
    ));

    session
        .verify(&local, "orders/live", "ingest")
        .expect("approved scope");
    session
        .push(&mut ring, &local, gen, b"ok")
        .expect("approved push");
}
