//! Wave 6 broker hooks: AI metrics isolation, slow-consumer defaults, provenance on publish path.

use std::sync::Arc;

use serde_json::json;
use volts_agent::wave6;
use volts_broker::{
    ai_wiring::slow_client_for_topic, Counters, Engine, SlowClientAction, SlowClientPolicy,
};

fn test_engine(topic: &str, counters: Arc<Counters>) -> Engine {
    Engine::new(
        "g1".into(),
        topic.to_string(),
        format!("id-{topic}"),
        counters,
        10_000,
        64,
        64,
    )
}

#[tokio::test]
async fn ai_publish_metrics_do_not_require_trading_topics() {
    let counters = Arc::new(Counters::default());
    let mut ai = test_engine(wave6::COPILOT_RESPONSE, counters.clone());
    ai.publish(
        "agent:replay:demo:1".into(),
        Some(json!({
            "topic": wave6::COPILOT_RESPONSE,
            "seq": 1,
            "kind": "sow",
            "emitted_at_ms": 1,
            "data": {"answer": "ok"}
        })),
        false,
        None,
        "p1",
    )
    .unwrap();

    let mut orders = test_engine("td.orders", counters.clone());
    orders
        .publish(
            "ord-1".into(),
            Some(json!({"op": "order_offer"})),
            false,
            None,
            "p2",
        )
        .unwrap();

    let snap = counters.ai_topics.snapshot();
    assert_eq!(snap.publishes, 1, "only AI topic publishes counted");
    assert!(snap.bytes_published > 0);
}

#[tokio::test]
async fn ai_telemetry_default_conflate_orders_disconnect() {
    let ai_policy = slow_client_for_topic(wave6::ADVISORY, SlowClientPolicy::default());
    assert_eq!(ai_policy.action, SlowClientAction::Conflate);

    let order_policy = slow_client_for_topic("td.orders", SlowClientPolicy::default());
    assert_eq!(order_policy.action, SlowClientAction::Disconnect);
}

#[test]
fn metrics_snapshot_includes_ai_topics_field() {
    let counters = Counters::default();
    let snap = counters.snapshot_with_recovery("g", 0, "ready");
    assert_eq!(snap.ai_topics.publishes, 0);
}
