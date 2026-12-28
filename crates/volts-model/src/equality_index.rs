//! Equality field indexes with O(1) interned value lookup (T05a).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

#[derive(Debug, Clone)]
pub struct EqualityFieldIndex {
    pub path: Vec<String>,
    by_value: HashMap<Arc<str>, HashSet<Arc<str>>>,
    value_of: HashMap<Arc<str>, Arc<str>>,
    intern: HashMap<Arc<str>, ()>,
}

impl EqualityFieldIndex {
    pub fn new(path: Vec<String>) -> Self {
        Self {
            path,
            by_value: HashMap::new(),
            value_of: HashMap::new(),
            intern: HashMap::new(),
        }
    }

    pub fn path(&self) -> &[String] {
        &self.path
    }

    pub fn intern_value(&mut self, v: &str) -> Arc<str> {
        if let Some((existing, _)) = self.intern.get_key_value(v) {
            return existing.clone();
        }
        let arc: Arc<str> = Arc::from(v);
        self.intern.insert(arc.clone(), ());
        arc
    }

    pub fn set_from_document(&mut self, key: &str, doc: Option<&crate::typed_slots::DocStorage>) {
        let v = crate::typed_slots::equality_string(doc, &self.path);
        self.set(key, v.as_deref());
    }

    pub fn set(&mut self, key: &str, value: Option<&str>) {
        if let (Some(old), Some(new)) = (self.value_of.get(key), value) {
            if &**old == new {
                return;
            }
        }
        self.remove(key);
        if let Some(v) = value {
            let row_key: Arc<str> = Arc::from(key);
            let val = self.intern_value(v);
            self.by_value
                .entry(val.clone())
                .or_default()
                .insert(row_key.clone());
            self.value_of.insert(row_key, val);
        }
    }

    pub fn remove(&mut self, key: &str) {
        let Some(old) = self.value_of.remove(key) else {
            return;
        };
        if let Some(set) = self.by_value.get_mut(&old) {
            set.remove(key);
            if set.is_empty() {
                self.by_value.remove(&old);
                // Invariant: `value_of` holds each interned value at most once per key,
                // so an empty bucket means no row still references `old`.
                self.intern.remove(&old);
            }
        }
        #[cfg(debug_assertions)]
        debug_assert!(Self::check_invariant(self));
    }

    pub fn keys_for_value(&self, value: &str) -> Option<&HashSet<Arc<str>>> {
        self.by_value.get(value)
    }

    pub fn value_for_key(&self, key: &str) -> Option<&Arc<str>> {
        self.value_of.get(key)
    }

    #[cfg(any(test, debug_assertions))]
    pub fn check_invariant(index: &Self) -> bool {
        let mut counts: HashMap<*const str, usize> = HashMap::new();
        for v in index.value_of.values() {
            *counts.entry(Arc::as_ptr(v)).or_default() += 1;
        }
        for (value, keys) in &index.by_value {
            if keys.is_empty() {
                return false;
            }
            for k in keys {
                let Some(row_val) = index.value_of.get(k.as_ref()) else {
                    return false;
                };
                if !Arc::ptr_eq(row_val, value) {
                    return false;
                }
            }
            let ptr = Arc::as_ptr(value);
            let n = counts.get(&ptr).copied().unwrap_or(0);
            if n != keys.len() {
                return false;
            }
        }
        for k in index.value_of.keys() {
            let v = &index.value_of[k];
            let Some(set) = index.by_value.get(v.as_ref()) else {
                return false;
            };
            if !set.contains(k) {
                return false;
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn intern_reuses_arc_without_scanning_keys() {
        let mut idx = EqualityFieldIndex::new(vec!["sym".into()]);
        for i in 0..200 {
            idx.set(&format!("k{i:03}"), Some("SHARED"));
        }
        let ptr_first = Arc::as_ptr(idx.value_of.get("k000").unwrap());
        for i in 200..400 {
            idx.set(&format!("k{i:03}"), Some("SHARED"));
        }
        assert_eq!(idx.intern.len(), 1);
        assert_eq!(Arc::as_ptr(idx.value_of.get("k399").unwrap()), ptr_first);
        assert!(EqualityFieldIndex::check_invariant(&idx));
    }

    #[test]
    fn removal_drops_intern_when_bucket_empties() {
        let mut idx = EqualityFieldIndex::new(vec!["sym".into()]);
        idx.set("a", Some("X"));
        idx.set("b", Some("Y"));
        assert_eq!(idx.intern.len(), 2);
        idx.remove("a");
        assert_eq!(idx.intern.len(), 1);
        assert!(idx.intern.contains_key("Y"));
        assert!(!idx.intern.contains_key("X"));
        idx.set("c", Some("Y"));
        idx.remove("b");
        idx.remove("c");
        assert!(idx.intern.is_empty());
        assert!(EqualityFieldIndex::check_invariant(&idx));
    }
}
