//! Live agent-activity feed (`agent.activity`): ordered observations, proposals, and
//! approvals with correlation IDs (Wave 7).

use serde::{Deserialize, Serialize};
use std::cmp::Ordering;

use crate::bus_schema::AgentHeaders;

pub const ACTIVITY_TOPIC: &str = "agent.activity";

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActivityKind {
    Observation,
    Proposal,
    Approval,
    Rejection,
    Handoff,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ActivityFeedEvent {
    pub topic: String,
    pub sow_key: String,
    pub seq: u64,
    pub kind: ActivityKind,
    pub headers: AgentHeaders,
    pub summary: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub symbol: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub related_topic: Option<String>,
}

impl ActivityFeedEvent {
    pub fn new(
        seq: u64,
        kind: ActivityKind,
        headers: AgentHeaders,
        sow_key: impl Into<String>,
        summary: impl Into<String>,
    ) -> Self {
        Self {
            topic: ACTIVITY_TOPIC.to_string(),
            sow_key: sow_key.into(),
            seq,
            kind,
            headers,
            summary: summary.into(),
            symbol: None,
            related_topic: None,
        }
    }
}

/// In-memory deterministic feed for tooling, demos, and tests (not the hot-path broker).
#[derive(Debug, Default)]
pub struct ActivityFeedBuffer {
    next_seq: u64,
    events: Vec<ActivityFeedEvent>,
}

impl ActivityFeedBuffer {
    pub fn push(&mut self, mut event: ActivityFeedEvent) -> u64 {
        event.topic = ACTIVITY_TOPIC.to_string();
        self.events.push(event);
        self.events.sort_by(activity_ordering);
        for (i, e) in self.events.iter_mut().enumerate() {
            e.seq = (i as u64).saturating_add(1);
        }
        self.next_seq = self.events.len() as u64;
        self.next_seq
    }

    pub fn events(&self) -> &[ActivityFeedEvent] {
        &self.events
    }

    pub fn drain_sorted(&mut self) -> Vec<ActivityFeedEvent> {
        let mut out = std::mem::take(&mut self.events);
        out.sort_by(activity_ordering);
        self.next_seq = 0;
        out
    }
}

fn activity_ordering(a: &ActivityFeedEvent, b: &ActivityFeedEvent) -> Ordering {
    a.headers
        .emitted_at_ms
        .cmp(&b.headers.emitted_at_ms)
        .then_with(|| a.headers.correlation_id.cmp(&b.headers.correlation_id))
        .then_with(|| a.kind.cmp(&b.kind))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hdr(id: &str, ms: u64) -> AgentHeaders {
        AgentHeaders {
            correlation_id: id.into(),
            emitted_at_ms: ms,
            schema_version: 1,
            ..Default::default()
        }
    }

    #[test]
    fn feed_orders_by_time_then_correlation() {
        let mut buf = ActivityFeedBuffer::default();
        buf.push(ActivityFeedEvent::new(
            0,
            ActivityKind::Observation,
            hdr("b", 2),
            "k1",
            "late",
        ));
        buf.push(ActivityFeedEvent::new(
            0,
            ActivityKind::Proposal,
            hdr("a", 1),
            "k2",
            "early",
        ));
        let ev = buf.events();
        assert_eq!(ev[0].summary, "early");
        assert_eq!(ev[1].summary, "late");
    }
}
