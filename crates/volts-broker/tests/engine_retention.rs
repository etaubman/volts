//! Regression: broker engine bounds keyed SOW + payload cache under retention.

use serde_json::json;
use volts_broker::{Counters, Engine};
#[test]
fn publish_enforces_sow_key_cap_and_payload_cache() {
    let counters = std::sync::Arc::new(Counters::default());
    let mut engine = Engine::new(
        "g1".into(),
        "td.quotes".into(),
        "test-quotes".into(),
        counters,
        4,
        16,
        64,
    );
    for i in 0..8_u64 {
        let key = format!("K{i}");
        let rid = format!("r{i}");
        engine
            .publish(
                key.clone(),
                Some(json!({"region":"EMEA","status":"WORKING","filled":"1"})),
                false,
                None,
                &rid,
            )
            .expect("publish");
    }
    assert!(
        engine.state.primary_key_count() <= 4,
        "expected capped SOW keys, got {}",
        engine.state.primary_key_count()
    );
    assert!(
        engine.payload_cache_len() <= 4,
        "payload cache should track live keys only, got {}",
        engine.payload_cache_len()
    );
    assert_eq!(engine.volatile_log.capacity(), 4);
    assert!(
        engine.volatile_log.retention_floor() > 0,
        "volatile retention floor should advance"
    );
}
