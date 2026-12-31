//! Compile-only snippets used by the v0.1.4 API reference.
#![allow(dead_code, unused_imports, unused_variables)]

use serde_json::json;
use std::time::Duration;
use volts_client::dx::{Position, Read, Row, Topic};
use volts_client::failover::{
    ClientError, Event, FailoverClient, FailoverConfig, PublishAck, Start, WriteOutcome,
};

fn types() {
    let _: Option<PublishAck> = None;
    let _: Option<FailoverConfig> = None;
    let _: Option<WriteOutcome> = None;
    let _: Option<FailoverClient> = None;
    let _: Option<ClientError> = None;
    let _: Option<Event> = None;
    let _: Option<Start> = None;
    let _: Option<Position> = None;
    let _: Option<Row> = None;
    let _: Option<Read<()>> = None;
    let _: Option<Topic<'_>> = None;
    let _ = volts_client::decode_golden_payload();
}

fn construct() {
    let _ = FailoverConfig::new(["ws://127.0.0.1:9000/v1/ws"]).with_token("token");
}

async fn session(client: &mut FailoverClient) {
    let _ = FailoverClient::connect(FailoverConfig::new(["ws://127.0.0.1:9000/v1/ws"])).await;
    let _ = FailoverClient::connect_dx(FailoverConfig::new(["ws://127.0.0.1:9000/v1/ws"])).await;
    let _ = client.supports("snapshot");
    let _ = client
        .read_request(json!({"op":"GET","rid":"g1","topic":"sensors","key":"S-1048"}))
        .await;
    let _ = client.leader();
    let _ = client.epoch();
    let _ = client.producer_id();
    let _ = client.delivered("online");
    let _ = client
        .subscribe("online", "sensors", Some("/status = 'ONLINE'"), Start::Now)
        .await;
    let _ = client
        .publish("sensors", "S-1048", json!({"status":"ONLINE","value":"0"}))
        .await;
    let _ = client.delete("sensors", "S-1048").await;
    let _ = client.next_event(Duration::from_secs(1)).await;
    let _ = client
        .submit("sensors", "S-1048", json!({"status":"ONLINE"}))
        .await;
    let _ = client.submit_delete("sensors", "S-1048").await;
    let _ = client
        .submit_many(vec![("sensors", "S-1048", json!({"status":"ONLINE"}))])
        .await;
    let _ = client.submit_many_delete(vec![("sensors", "S-1048")]).await;
    let _ = client.next_outcome(Duration::from_secs(1)).await;
    let _ = client.outstanding();
    let _ = client.abandon_outstanding();
}

async fn topic_reads(client: &mut FailoverClient) {
    let mut topic = client.topic("sensors");
    let _ = topic.get("S-1048").await;
    let _ = topic.get_after("S-1048", None).await;
    let _ = topic.get_many(&["S-1048"]).await;
    let _ = topic.count(None, json!({})).await;
    let _ = topic.describe().await;
    let _ = topic.explain(json!({}), json!({})).await;
    let _ = topic.query(json!({}), json!({}), 10, |_page| true).await;
    let (tx, _rx) = tokio::sync::mpsc::channel(1);
    let _ = topic.query_into(json!({}), json!({}), 10, tx).await;
    let position = Position {
        topic: "sensors".into(),
        generation: "g1".into(),
        offset: 1,
    };
    let _ = topic
        .as_of(&position, json!({}), json!({}), 10, |_page| true)
        .await;
}

fn main() {
    construct();
    types();
}
