//! Session-scoped publish authorization cache and hot-path routing handles (I4).

use std::collections::HashSet;
use std::sync::Arc;

use volts_policy::Action;

use crate::engine::SharedEngine;
use crate::topic_commit::TopicCommitLane;

/// Cap on cached positive `(action, topic)` grants per session.
pub const GRANT_CACHE_LIMIT: usize = 128;

#[derive(Clone, PartialEq, Eq, Hash)]
struct GrantKey {
    action: u8,
    topic: Arc<str>,
}

fn grant_key(action: Action, topic: &Arc<str>) -> GrantKey {
    GrantKey {
        action: action_tag(action),
        topic: topic.clone(),
    }
}

fn action_tag(action: Action) -> u8 {
    match action {
        Action::Read => 0,
        Action::Write => 1,
        Action::Subscribe => 2,
        Action::Query => 3,
        Action::Export => 4,
        Action::Join => 5,
        Action::Sort => 6,
        Action::Admin => 7,
        Action::QueueConsume => 8,
        Action::QueueAck => 9,
    }
}

/// Positive authorization hits only; denials are never cached.
#[derive(Default)]
pub struct PositiveGrantCache {
    pub hub_revision: u64,
    entries: HashSet<GrantKey>,
}

impl PositiveGrantCache {
    pub fn reset_if_stale(&mut self, revision: u64) {
        if self.hub_revision != revision {
            self.entries.clear();
            self.hub_revision = revision;
        }
    }

    pub fn contains(&self, action: Action, topic: &Arc<str>) -> bool {
        self.entries.contains(&grant_key(action, topic))
    }

    pub fn insert_positive(&mut self, action: Action, topic: Arc<str>) {
        if self.entries.len() >= GRANT_CACHE_LIMIT {
            self.entries.clear();
        }
        self.entries.insert(grant_key(action, &topic));
    }

    pub fn clear_entries(&mut self) {
        self.entries.clear();
    }
}

/// Cached publish handles for consecutive writes on one resolved topic key.
#[derive(Clone)]
pub struct PublishHotCache {
    pub topic: Arc<str>,
    pub engine: SharedEngine,
    pub lane: Arc<TopicCommitLane>,
    pub lane_fence: u64,
}
