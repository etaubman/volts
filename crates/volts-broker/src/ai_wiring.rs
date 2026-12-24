//! Wave 6 cross-stack live AI wiring hooks (thin bridge to `volts-agent`).

use volts_agent::{
    default_ai_telemetry_slow_policy, is_ai_telemetry_topic, is_live_ai_topic,
    wave9::AgentDispatchScratch, AiSlowAction, AiTopicCounters,
};

use crate::metrics::Counters;
use crate::subscriber_delivery::{SlowClientAction, SlowClientPolicy};

pub fn map_ai_slow_policy(ai: volts_agent::AiSlowClientPolicy) -> SlowClientPolicy {
    let action = match ai.action {
        AiSlowAction::DropNewest => SlowClientAction::DropNewest,
        AiSlowAction::DropOldest => SlowClientAction::DropOldest,
        AiSlowAction::Disconnect => SlowClientAction::Disconnect,
        AiSlowAction::Conflate => SlowClientAction::Conflate,
    };
    SlowClientPolicy::new(action, Some(ai.backlog))
}

/// Subscriber slow-client defaults: AI telemetry conflates; protected topics unchanged.
pub fn slow_client_for_topic(topic: &str, requested: SlowClientPolicy) -> SlowClientPolicy {
    let mapped = if requested.action == SlowClientAction::DropNewest
        && requested.backlog == 0
        && is_ai_telemetry_topic(topic)
    {
        map_ai_slow_policy(default_ai_telemetry_slow_policy())
    } else {
        requested
    };
    mapped.for_topic(topic)
}

pub fn note_ai_publish(
    _counters: &Counters,
    ai: &AiTopicCounters,
    topic: &str,
    payload_bytes: u64,
    sow_rows: u64,
) {
    if !is_live_ai_topic(topic) {
        return;
    }
    ai.record_publish(payload_bytes, sow_rows);
}

pub fn note_ai_slow_drop(ai: &AiTopicCounters, topic: &str, frames: u64) {
    if is_ai_telemetry_topic(topic) {
        ai.record_slow_drop(frames);
    }
}

thread_local! {
    static AI_DISPATCH_SCRATCH: std::cell::RefCell<AgentDispatchScratch> =
        std::cell::RefCell::new(AgentDispatchScratch::with_capacity(1024));
}

/// Serialize an agent-bus payload using a thread-local scratch buffer (Wave 9 fast path).
pub fn encode_agent_bus_json<T: serde::Serialize>(
    envelope: &volts_agent::bus_schema::AgentEnvelope<T>,
) -> Result<String, serde_json::Error> {
    AI_DISPATCH_SCRATCH.with(|cell| {
        let mut scratch = cell.borrow_mut();
        scratch.encode_envelope(envelope).map(|s| s.to_string())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ai_topic_gets_conflate_default() {
        let p = slow_client_for_topic("agent.copilot.response", SlowClientPolicy::default());
        assert_eq!(p.action, SlowClientAction::Conflate);
    }

    #[test]
    fn orders_stay_protected() {
        let p = slow_client_for_topic("td.orders", SlowClientPolicy::default());
        assert_eq!(p.action, SlowClientAction::Disconnect);
    }

    #[test]
    fn wave9_agent_dispatch_scratch_reuses_buffer() {
        use volts_agent::bus_schema::{
            AgentEnvelope, AgentHeaders, AgentMessageKind, HeartbeatBody,
        };
        let headers = AgentHeaders {
            agent_id: "a".into(),
            correlation_id: "c".into(),
            emitted_at_ms: 1,
            ..Default::default()
        };
        let env = AgentEnvelope::new(
            AgentMessageKind::Heartbeat,
            headers,
            "agent:heartbeat:a:1".into(),
            HeartbeatBody {
                status: "ok".into(),
                detail: None,
            },
        );
        let s = encode_agent_bus_json(&env).expect("encode");
        assert!(s.contains("heartbeat"));
    }
}
