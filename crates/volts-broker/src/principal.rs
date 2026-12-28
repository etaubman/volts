//! Session-scoped publish authorization cache and hot-path routing handles (I4).

use std::collections::HashSet;
use std::sync::Arc;

use volts_policy::Action;

use crate::engine::SharedEngine;
use crate::topic_commit::TopicCommitLane;

/// Cap on cached positive `(action, topic)` grants per session.
const GRANT_CACHE_LIMIT: usize = 128;

/// Positive authorization hits only; denials are never cached. A hit is good for the policy
/// revision it was made under, and the caller still checks the session's credential.
#[derive(Default)]
pub struct PositiveGrantCache {
    hub_revision: u64,
    entries: HashSet<(Action, Arc<str>)>,
}

impl PositiveGrantCache {
    pub fn reset_if_stale(&mut self, revision: u64) {
        if self.hub_revision != revision {
            self.entries.clear();
            self.hub_revision = revision;
        }
    }

    pub fn contains(&self, action: Action, topic: &Arc<str>) -> bool {
        self.entries.contains(&(action, topic.clone()))
    }

    pub fn insert_positive(&mut self, action: Action, topic: Arc<str>) {
        if self.entries.len() >= GRANT_CACHE_LIMIT {
            self.entries.clear();
        }
        self.entries.insert((action, topic));
    }

    pub fn clear_entries(&mut self) {
        self.entries.clear();
    }
}

/// Engine and commit lane of the topic this session published to last.
pub struct PublishHotCache {
    pub topic: Arc<str>,
    pub engine: SharedEngine,
    pub lane: Arc<TopicCommitLane>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grants_are_per_action_and_topic_bounded_and_end_with_the_revision() {
        let mut cache = PositiveGrantCache::default();
        let topic: Arc<str> = "orders".into();
        cache.reset_if_stale(1);
        cache.insert_positive(Action::Write, topic.clone());
        assert!(cache.contains(Action::Write, &Arc::from("orders")));
        assert!(!cache.contains(Action::Subscribe, &topic));
        assert!(!cache.contains(Action::Write, &Arc::from("fx")));
        cache.reset_if_stale(1);
        assert!(cache.contains(Action::Write, &topic));
        cache.reset_if_stale(2);
        assert!(!cache.contains(Action::Write, &topic));

        for i in 0..1_000 {
            cache.insert_positive(Action::Write, format!("t{i}").into());
            assert!(cache.entries.len() <= GRANT_CACHE_LIMIT);
        }
    }
}
