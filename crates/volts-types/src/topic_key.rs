//! Topic names shared across routing decisions. Clones share the name's
//! allocation and reuse the cached hash. Persist the name when a topic
//! must survive a restart because the hasher can change across Rust releases.

use std::hash::{Hash, Hasher};
use std::sync::Arc;

/// A shared topic name and its precomputed routing hash.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TopicKey {
    name: Arc<str>,
    route_hash: u64,
}

impl TopicKey {
    pub fn new(name: impl Into<Arc<str>>) -> Self {
        let name = name.into();
        let route_hash = fold_hash(name.as_ref());
        Self { name, route_hash }
    }

    pub fn as_str(&self) -> &str {
        &self.name
    }

    /// Select a shard in `0..shard_count` using the low bits of the hash.
    /// The count must be a nonzero power of two. Other counts leave shards
    /// unreachable and trip the assertion in debug builds.
    pub fn shard_index(&self, shard_count: usize) -> usize {
        debug_assert!(shard_count.is_power_of_two());
        (self.route_hash as usize) & (shard_count - 1)
    }

    pub fn route_hash(&self) -> u64 {
        self.route_hash
    }
}

impl AsRef<str> for TopicKey {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

fn fold_hash(s: &str) -> u64 {
    let mut h = std::collections::hash_map::DefaultHasher::new();
    s.hash(&mut h);
    h.finish()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shard_index_is_stable() {
        let k = TopicKey::new("orders");
        let a = k.shard_index(16);
        let b = k.shard_index(16);
        assert_eq!(a, b);
        assert!(a < 16);
    }
}
