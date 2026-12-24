//! Pre-parsed topic names for fast routing (Wave 9).
//!
//! [`TopicKey`] interns the topic string once and keeps a stable hash for sharded maps.

use std::hash::{Hash, Hasher};
use std::sync::Arc;

/// Interned topic identifier used on the publish/subscribe hot path.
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

    /// Shard selector in `0..shard_count` (power-of-two shard counts recommended).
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
