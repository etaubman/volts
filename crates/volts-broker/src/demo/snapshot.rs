//! Deterministic cold-start showcase rows for Trader Desktop + Agent Fleet SOW topics.

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

use serde_json::{json, Map, Value};
use volts_storage::extras::RowExtras;
use volts_types::VoltsError;

use volts_agent::{generate_offline_replay, wave6, OfflineReplayConfig};

use crate::engine::Engine;
use crate::topic_registry::TopicRegistry;

pub const DEMO_WS_BIND: &str = "127.0.0.1:19851";
pub const DEMO_ADMIN_BIND: &str = "127.0.0.1:19852";

pub fn ai_sow_topic_names() -> &'static [&'static str] {
    &[
        "agent.alerts",
        "agent.debates",
        "agent.proposals",
        "agent.decisions",
        "agent.roi",
        "agent.timeline",
        "agent.audit",
        "agent.handoffs",
        "agent.coordination",
        "agent.activity",
        "desk.state",
    ]
}

/// Wave 6 live AI channels seeded via deterministic offline replay (no LLM).
pub fn wave6_ai_topic_names() -> &'static [&'static str] {
    &[
        wave6::ADVISORY,
        wave6::ALERT_TRIAGE,
        wave6::COPILOT_QUERY,
        wave6::COPILOT_RESPONSE,
        wave6::SAFETY_TELEMETRY,
    ]
}

pub fn demo_td_topic_names() -> &'static [&'static str] {
    &[
        "td.quotes",
        "td.orders",
        "td.executions",
        "td.control",
        "stack.health",
    ]
}

#[derive(Debug)]
pub struct SeedReport {
    pub topics: usize,
    pub total_rows: u64,
    pub ai_rows: u64,
}

pub fn wipe_topic_volatile_state(engine: &mut Engine) -> Result<(), VoltsError> {
    let empty = volts_model::OwnerStore::default().without_history();
    engine.install_snapshot(empty, RowExtras::default())
}

pub async fn seed_showcase_snapshot(
    topics: &TopicRegistry,
    seed: u64,
) -> anyhow::Result<SeedReport> {
    let mut total_rows = 0u64;
    let mut ai_rows = 0u64;
    let topic_count =
        ai_sow_topic_names().len() + wave6_ai_topic_names().len() + demo_td_topic_names().len();

    let showcase_symbols = ["AAPL", "MSFT", "NVDA", "SPY"];
    for (i, sym) in showcase_symbols.iter().enumerate() {
        let px = seeded_f64(seed, i as u64, 180.0, 12.0);
        publish(
            topics,
            "td.quotes",
            sym,
            json!({
                "region": "DEMO",
                "status": "WORKING",
                "v": 1,
                "symbol": sym,
                "type": "QUOTE",
                "price": px,
                "bid": px - 0.02,
                "ask": px + 0.02,
                "synthetic": true,
                "seed": seed,
            }),
        )
        .await?;
        total_rows += 1;
    }

    for i in 0..3 {
        let oid = format!("PO-SEED-{seed}-{i}");
        publish(
            topics,
            "td.orders",
            &oid,
            json!({
                "region": "DEMO",
                "status": "WORKING",
                "op": "order_offer",
                "order": {
                    "orderId": oid,
                    "symbol": showcase_symbols[i % showcase_symbols.len()],
                    "side": "BUY",
                    "qty": 1000 + i as i64 * 100,
                    "synthetic": true,
                }
            }),
        )
        .await?;
        total_rows += 1;
    }

    publish(
        topics,
        "td.executions",
        &format!("EXEC-{seed}"),
        json!({
            "region": "DEMO",
            "status": "FILLED",
            "op": "execution_publish",
            "event": {
                "executionId": format!("EXEC-{seed}"),
                "fillQty": 250.0,
                "fillPx": 189.5,
                "synthetic": true,
            }
        }),
    )
    .await?;
    total_rows += 1;

    publish(
        topics,
        "td.control",
        "resume",
        json!({
            "region": "DEMO",
            "status": "WORKING",
            "op": "resume",
            "synthetic": true,
        }),
    )
    .await?;
    total_rows += 1;

    publish(
        topics,
        "stack.health",
        "stack",
        json!({
            "region": "DEMO",
            "status": "WORKING",
            "component": "execution-stack",
            "healthy": true,
            "seed": seed,
        }),
    )
    .await?;
    total_rows += 1;

    let replay_cfg = OfflineReplayConfig {
        seed,
        agent_id: format!("demo-fleet-{seed}"),
        base_correlation: format!("demo-wave6-{seed}"),
        ..OfflineReplayConfig::default()
    };
    for event in generate_offline_replay(&replay_cfg, wave6_ai_topic_names().len()) {
        let payload: Value = serde_json::from_str(&event.payload_json)?;
        publish(topics, &event.topic, &event.sow_key, payload).await?;
        ai_rows += 1;
        total_rows += 1;
    }

    for (ti, topic) in ai_sow_topic_names().iter().enumerate() {
        let key = format!("showcase-{seed}");
        let data = ai_envelope(topic, seed, ti as u64);
        publish(topics, topic, &key, data).await?;
        ai_rows += 1;
        total_rows += 1;
        if *topic == "agent.timeline" {
            publish(
                topics,
                topic,
                &format!("timeline-{seed}"),
                ai_envelope(topic, seed, ti as u64 + 100),
            )
            .await?;
            ai_rows += 1;
            total_rows += 1;
        }
    }

    Ok(SeedReport {
        topics: topic_count,
        total_rows,
        ai_rows,
    })
}

fn ai_envelope(topic: &str, seed: u64, salt: u64) -> Value {
    let emitted = demo_epoch_ms(seed, salt);
    let mut data = Map::new();
    data.insert("region".into(), json!("DEMO"));
    data.insert("status".into(), json!("WORKING"));
    data.insert("topic".into(), json!(topic));
    data.insert("seq".into(), json!(salt + 1));
    data.insert("kind".into(), json!("sow"));
    data.insert("emitted_at_ms".into(), json!(emitted));
    data.insert(
        "data".into(),
        match topic {
            "agent.alerts" => json!({
                "alert_id": format!("AL-{seed}"),
                "severity": "high",
                "headline": "Auction imbalance widening — review child slices",
                "synthetic": true,
            }),
            "agent.debates" => json!({
                "debate_id": format!("DB-{seed}"),
                "consensus": "amend_slices",
                "dissent": ["risk_officer"],
                "synthetic": true,
            }),
            "agent.proposals" => json!({
                "proposal_id": format!("PR-{seed}"),
                "action": "amend_child_qty",
                "autonomy": "hitl_required",
                "synthetic": true,
            }),
            "agent.decisions" => json!({
                "decision_id": format!("DC-{seed}"),
                "state": "pending_approval",
                "counterfactual_bps": 4.2,
                "synthetic": true,
            }),
            "agent.roi" => json!({
                "cumulative_bps_saved": 12.5,
                "cumulative_usd_saved": 48_000.0,
                "prevented_risk_breaches": 2,
                "synthetic": true,
            }),
            "agent.timeline" => json!({
                "entries": [{
                    "entry_id": format!("TL-{seed}"),
                    "at_ms": emitted,
                    "kind": "debate_consensus",
                    "summary": "Desk copilot consensus recorded",
                    "synthetic": true,
                }],
            }),
            "agent.audit" => json!({
                "mcp_tool": "desk_situational",
                "outcome": "ok",
                "synthetic": true,
            }),
            "agent.handoffs" => json!({
                "intent": "request_approval",
                "from_role": "risk",
                "to_role": "trader",
                "symbol": "SPY",
                "synthetic": true,
            }),
            "agent.coordination" => json!({
                "action": "subscribe",
                "coordination_topic": "incident.spy.spike",
                "synthetic": true,
            }),
            "agent.activity" => json!({
                "kind": "observation",
                "summary": "Wave 7 multi-agent incident lane armed",
                "correlation_id": format!("W7-{seed}"),
                "synthetic": true,
            }),
            "desk.state" => json!({
                "desk_id": "GLOBAL",
                "scenario": "flash_spread",
                "walkthrough_ready": true,
                "synthetic": true,
            }),
            _ => json!({"synthetic": true}),
        },
    );
    Value::Object(data)
}

async fn publish(
    topics: &TopicRegistry,
    topic: &str,
    key: &str,
    data: Value,
) -> Result<(), VoltsError> {
    let eng = topics.engine_for(Some(topic)).await?;
    let mut guard = eng.write().await;
    let _ = guard.publish_with_expiration(
        key.to_string(),
        Some(data),
        false,
        None,
        "demo-seed",
        None,
        None,
    )?;
    Ok(())
}

fn seeded_f64(seed: u64, salt: u64, base: f64, spread: f64) -> f64 {
    let mut h = DefaultHasher::new();
    seed.hash(&mut h);
    salt.hash(&mut h);
    let v = (h.finish() % 10_000) as f64 / 10_000.0;
    base + (v - 0.5) * spread
}

fn demo_epoch_ms(seed: u64, salt: u64) -> i64 {
    1_700_000_000_000i64 + (seed as i64) * 1_000 + salt as i64
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::Engine;
    use crate::metrics::Counters;
    use crate::topic_registry::TopicRegistry;
    use std::sync::Arc;
    use tokio::sync::RwLock;

    fn test_registry() -> TopicRegistry {
        let counters = Arc::new(Counters::default());
        let engine = Arc::new(RwLock::new(Engine::new(
            "g-test".into(),
            "orders".into(),
            "orders-test".into(),
            counters.clone(),
            10_000,
            32,
            32,
        )));
        TopicRegistry::new(
            "orders".into(),
            "orders-test".into(),
            "g-test".into(),
            counters,
            10_000,
            32,
            32,
            0,
            None,
            engine,
        )
    }

    #[tokio::test]
    async fn showcase_seed_is_stable_for_seed_42() {
        let topics = test_registry();
        let a = seed_showcase_snapshot(&topics, 42).await.unwrap();
        for name in ai_sow_topic_names() {
            let eng = topics.engine_for(Some(name)).await.unwrap();
            let mut guard = eng.write().await;
            wipe_topic_volatile_state(&mut guard).unwrap();
        }
        let b = seed_showcase_snapshot(&topics, 42).await.unwrap();
        assert_eq!(a.total_rows, b.total_rows);
        assert_eq!(a.ai_rows, b.ai_rows);
    }
}
