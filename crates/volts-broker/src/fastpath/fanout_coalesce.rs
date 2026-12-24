//! Batched SOW delta coalescing before fan-out (Wave 9).

use std::collections::HashMap;
use std::sync::Arc;

/// Latest keyed change within a coalesce window (value is pre-serialized body).
#[derive(Debug, Default)]
pub struct SowFanoutCoalescer {
    window: HashMap<Arc<str>, Arc<str>>,
    max_keys: usize,
}

impl SowFanoutCoalescer {
    pub fn new(max_keys: usize) -> Self {
        Self {
            window: HashMap::with_capacity(max_keys.min(4096)),
            max_keys: max_keys.max(1),
        }
    }

    pub fn offer(&mut self, key: Arc<str>, body: Arc<str>) -> bool {
        if !self.window.contains_key(&key) && self.window.len() >= self.max_keys {
            return false;
        }
        self.window.insert(key, body);
        true
    }

    pub fn len(&self) -> usize {
        self.window.len()
    }

    pub fn is_empty(&self) -> bool {
        self.window.is_empty()
    }

    pub fn drain(&mut self) -> std::collections::hash_map::Drain<'_, Arc<str>, Arc<str>> {
        self.window.drain()
    }

    pub fn flush_if_full(&mut self) -> bool {
        self.window.len() >= self.max_keys
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn coalescer_keeps_latest_per_key() {
        let mut c = SowFanoutCoalescer::new(4);
        let k: Arc<str> = Arc::from("ord-1");
        assert!(c.offer(k.clone(), Arc::from("v1")));
        assert!(c.offer(k.clone(), Arc::from("v2")));
        let drained: Vec<_> = c.drain().collect();
        assert_eq!(drained.len(), 1);
        assert_eq!(drained[0].1.as_ref(), "v2");
    }
}
