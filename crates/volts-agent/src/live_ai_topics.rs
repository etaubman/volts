//! Wave 6 canonical AI agent topic channels for cross-stack live wiring.
//!
//! These names are stable wire contracts for agent services, desktop consumers, and MCP consumers.
//! Core bus topics (`topics::ALL`) stay unchanged for backward compatibility; extended channels
//! are listed in [`wave6::ALL`].

use crate::bus_schema::topics as core;

/// Wave 6 extended AI topic namespace (additive; consumers may ignore unknown names).
pub mod wave6 {
    pub const COPILOT_QUERY: &str = "agent.copilot.query";
    pub const COPILOT_RESPONSE: &str = "agent.copilot.response";
    pub const ADVISORY: &str = "agent.advisory";
    pub const ALERT_TRIAGE: &str = "agent.triage";
    pub const SAFETY_TELEMETRY: &str = "agent.safety.telemetry";

    pub const DEBATES: &str = "agent.debates";
    pub const TIMELINE: &str = "agent.timeline";
    pub const ROI: &str = "agent.roi";
    pub const DESK_STATE: &str = "desk.state";

    /// Every Wave 6 channel in stable sorted order (for allowlists and tests).
    pub const ALL: &[&str] = &[
        ADVISORY,
        ALERT_TRIAGE,
        COPILOT_QUERY,
        COPILOT_RESPONSE,
        SAFETY_TELEMETRY,
        super::core::ALERTS,
        super::core::AUDIT,
        super::core::DECISIONS,
        DEBATES,
        super::core::HEARTBEAT,
        super::core::PROPOSALS,
        ROI,
        TIMELINE,
        DESK_STATE,
    ];
}

/// Current schema generation for Wave 6 envelopes (`headers.schemaVersion`).
pub const WAVE6_SCHEMA_VERSION: u32 = 2;

/// Minimum schema version a broker still accepts when validating publishes.
pub const WAVE6_SCHEMA_VERSION_MIN: u32 = 1;

/// Returns true when `topic` is any known AI live channel (core bus, demo extensions, or Wave 6).
pub fn is_live_ai_topic(topic: &str) -> bool {
    core::ALL.contains(&topic)
        || wave6::ALL.contains(&topic)
        || topic.starts_with("agent.")
        || topic == wave6::DESK_STATE
}

/// Telemetry-class topics: high-volume projections where slow consumers must conflate/drop
/// and never block order or execution publishers.
pub fn is_ai_telemetry_topic(topic: &str) -> bool {
    matches!(
        topic,
        wave6::ADVISORY
            | wave6::ALERT_TRIAGE
            | wave6::COPILOT_QUERY
            | wave6::COPILOT_RESPONSE
            | wave6::SAFETY_TELEMETRY
            | wave6::DEBATES
            | wave6::TIMELINE
            | wave6::ROI
            | core::ALERTS
            | core::HEARTBEAT
            | wave6::DESK_STATE
    ) || topic.starts_with("agent.copilot.")
        || topic.starts_with("agent.safety.")
}

/// Core trading SOW topics that must never wait on AI fan-out.
pub fn is_core_trading_hot_topic(topic: &str) -> bool {
    matches!(
        topic,
        "td.control" | "td.control_ack" | "td.orders" | "td.executions" | "orders" | "risk"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wave6_catalog_is_sorted_and_unique() {
        let mut sorted = wave6::ALL.to_vec();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(sorted.len(), wave6::ALL.len());
    }

    #[test]
    fn telemetry_never_includes_protected_td() {
        assert!(!is_ai_telemetry_topic("td.orders"));
        assert!(is_ai_telemetry_topic(wave6::COPILOT_RESPONSE));
    }
}
