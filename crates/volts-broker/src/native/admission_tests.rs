//! The engine lock and the lane's byte permits place cancellation on opposite
//! sides of the queue send. No sleeps, socket buffer sizes or worker timing.
use super::*;
use crate::{
    ack::{Ack, AckLevel},
    engine::PreparedWrite,
    server::QueuedWrite,
    topic_commit::{TopicCommitLane, MAX_LANE_QUEUED_BYTES},
};
use std::{sync::atomic::AtomicBool, time::Duration};
use tokio::time::timeout;
use volts_protocol::native::{Change, Floor};

fn setup() -> (Topic, Arc<TopicCommitLane>) {
    let manifest = include_bytes!("../../../../spec/sbe/v1/quote.yaml");
    let mapping = include_bytes!("../../../../spec/sbe/v1/quote.layout.json");
    let config = BrokerConfig {
        topic_manifests: vec![Arc::new(
            volts_schema::manifest::Compiled::parse(manifest).unwrap(),
        )],
        codec_registry: true,
        codec_layouts: vec![mapping.to_vec()],
        ..Default::default()
    };
    let runtime = crate::BrokerRuntime::new(config).unwrap();
    let state = runtime.app_state(Arc::new(AtomicBool::new(true)), None);
    let topic = state.topics.native_topic("quotes").unwrap().clone();
    let lane = state.commit_lanes.lane(&Arc::from("quotes"));
    (topic, lane)
}

fn request(topic: &Topic, producer: &str, key: &str, expected: u64) -> QueuedWrite {
    let mut data: Value =
        serde_json::from_str(include_str!("../../../../spec/sbe/v1/quote.json")).unwrap();
    data["symbol"] = json!(key);
    data["size"] = json!(producer);
    let body = topic.layout.from_json(Codec::Sbe, key, &data).unwrap();
    let bytes = 128 + body.len() + key.len() + producer.len();
    let write = Write {
        layout: topic.layout.clone(),
        key: key.into(),
        body: Some(body.into()),
        expected: Some(expected),
        floor: Floor::Applied,
        trace: None,
    };
    let admission = topic.admissions.clone().try_read_owned().unwrap();
    QueuedWrite {
        rid: format!("request-{producer}"),
        write: Ok(PreparedWrite::native(write, admission)),
        receipt_floor: None,
        producer: Some((producer.into(), 1)),
        bytes,
        trace_token: None,
    }
}

async fn commit(lane: &TopicCommitLane, topic: &Topic, job: QueuedWrite) -> Ack {
    let rid = job.rid.clone();
    let reply = lane.commit(&topic.engine, vec![Some(job)]).await.unwrap();
    let [(id, result)] = reply.results.as_slice() else {
        panic!("expected one producer outcome");
    };
    assert_eq!(id, &rid);
    *result.as_ref().unwrap()
}

#[tokio::test]
async fn cancellation_before_and_after_native_lane_admission() {
    let (topic, lane) = setup();
    let mut guard = topic.engine.write().await;
    let owner = guard.native.as_mut().unwrap();
    let reader = Reader::new(
        &topic,
        Plan::bind(&topic.layout, None, None).unwrap(),
        Arc::default(),
        4,
        owner.hold_limit(),
        None,
    );
    assert_eq!(owner.subscribe(&reader, Start::Live).unwrap(), 0);

    // Charge the entire byte budget to the first run. Its queue is empty and
    // the uncontended admission awaits complete on the first poll. The owner
    // cannot commit (and release those permits) while we hold its engine.
    let mut first = request(&topic, "1", "ACME", 0);
    first.bytes = MAX_LANE_QUEUED_BYTES;
    let mut admitted = Box::pin(commit(&lane, &topic, first));
    assert!(futures_util::poll!(admitted.as_mut()).is_pending());
    let mut waiting = Box::pin(commit(&lane, &topic, request(&topic, "2", "BETA", 0)));
    assert!(futures_util::poll!(waiting.as_mut()).is_pending());
    drop(waiting); // Still waiting for byte credits.
    drop(admitted); // Lost the oneshot reply after sending the run.
    assert!(topic.admissions.try_write().is_err());
    assert_eq!(owner.head, 0);
    drop(guard);

    // The same admission barrier used by shutdown waits for the orphaned
    // write to finish even though neither publisher is polling a reply.
    drop(
        timeout(Duration::from_secs(10), topic.admissions.write())
            .await
            .unwrap(),
    );
    let guard = topic.engine.read().await;
    let owner = guard.native.as_ref().unwrap();
    assert_eq!((owner.head, owner.rows.len()), (1, 1));
    assert_eq!(owner.rows["ACME"].producer, Some(("1".into(), 1)));
    drop(guard);
    let retry = commit(&lane, &topic, request(&topic, "1", "ACME", 0)).await;
    assert_eq!((retry.duplicate, retry.applied_offset()), (true, Some(1)));
    let fresh = commit(&lane, &topic, request(&topic, "2", "BETA", 0)).await;
    assert_eq!((fresh.duplicate, fresh.applied_offset()), (false, Some(2)));
    for expected in [("ACME", 1), ("BETA", 2)] {
        let Some(Item::Row(Change::Upsert, row)) = reader.pop() else {
            panic!("missing update");
        };
        assert_eq!((row.key.as_str(), row.offset), expected);
    }
    assert!(reader.pop().is_none());
}

#[tokio::test]
async fn competing_native_versions_have_one_winner_across_independent_producers() {
    let (topic, lane) = setup();
    let initial = commit(&lane, &topic, request(&topic, "1", "ACME", 0)).await;
    assert_eq!(initial.applied_offset(), Some(1));

    // Both writes expect the same preimage. Distinct producer IDs ensure a
    // producer high-water check cannot masquerade as a version rejection.
    let guard = topic.engine.write().await;
    let mut left = Box::pin(commit(&lane, &topic, request(&topic, "2", "ACME", 1)));
    let mut right = Box::pin(commit(&lane, &topic, request(&topic, "3", "ACME", 1)));
    assert!(futures_util::poll!(left.as_mut()).is_pending());
    assert!(futures_util::poll!(right.as_mut()).is_pending());
    drop(guard);
    let (first, second) = tokio::join!(left, right);
    assert_eq!(first.applied_offset(), Some(2));
    assert_eq!(second.level, AckLevel::Rejected);
    assert_eq!(second.offset, 2);
    let guard = topic.engine.read().await;
    let owner = guard.native.as_ref().unwrap();
    let row = &owner.rows["ACME"];
    assert_eq!((owner.head, row.version), (2, 2));
    assert_eq!(row.producer, Some(("2".into(), 1)));
    let view = topic
        .layout
        .decode(Codec::Sbe, row.body.as_deref().unwrap())
        .unwrap();
    assert_eq!(view.to_json()["size"], "2");
}
