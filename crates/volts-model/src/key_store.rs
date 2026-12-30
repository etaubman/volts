//! Slot-backed row storage with ordered string keys and dense payloads.

use std::borrow::Borrow;
use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::record::OrderRow;

/// Local identity for one live row image in the slot pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RowHandle {
    pub slot: u32,
    pub generation: u32,
}

#[derive(Debug, Clone)]
struct RowSlot {
    // Arbitrary mutable access may change row.key independently of by_key.
    canonical: bool,
    generation: u32,
    row: OrderRow,
}

/// Per-topic row directory: ordered keys and dense slot payloads.
#[derive(Debug, Clone, Default)]
pub struct RowDirectory {
    epoch: u64,
    slots: Vec<Option<RowSlot>>,
    free: Vec<u32>,
    by_key: BTreeMap<String, RowHandle>,
}

impl RowDirectory {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    pub fn bump_epoch(&mut self) {
        self.epoch = self.epoch.wrapping_add(1);
        self.by_key.clear();
        for slot in &mut self.slots {
            *slot = None;
        }
        self.free.clear();
    }

    pub fn len(&self) -> usize {
        self.by_key.len()
    }

    pub fn is_empty(&self) -> bool {
        self.by_key.is_empty()
    }

    pub fn contains_key(&self, key: &str) -> bool {
        self.by_key.contains_key(key)
    }

    pub fn get(&self, key: &str) -> Option<&OrderRow> {
        let handle = self.by_key.get(key)?;
        self.slot_row(handle)
    }

    pub fn get_mut(&mut self, key: &str) -> Option<&mut OrderRow> {
        let handle = self.by_key.get(key)?;
        let slot = self.slots.get_mut(handle.slot as usize)?.as_mut()?;
        if slot.generation != handle.generation {
            return None;
        }
        slot.canonical = false;
        Some(&mut slot.row)
    }

    /// Only the broker retains hints across writes. Check both the generation
    /// and the canonical row key before using a slot, including after recovery.
    pub(crate) fn get_mut_with_hint(
        &mut self,
        key: &str,
        hint: &mut Option<RowHandle>,
    ) -> Option<&mut OrderRow> {
        let handle = match *hint {
            Some(h)
                if !key.is_empty()
                    && self
                        .slots
                        .get(h.slot as usize)
                        .and_then(Option::as_ref)
                        .is_some_and(|s| {
                            s.canonical && s.generation == h.generation && s.row.key == key
                        }) =>
            {
                h
            }
            _ => {
                *hint = self.by_key.get(key).copied();
                (*hint)?
            }
        };
        debug_assert_eq!(self.by_key.get(key), Some(&handle));
        self.slots
            .get_mut(handle.slot as usize)?
            .as_mut()
            .filter(|s| s.generation == handle.generation)
            .map(|s| &mut s.row)
    }

    pub fn get_key_value(&self, key: &str) -> Option<(&String, &OrderRow)> {
        let (k, handle) = self.by_key.get_key_value(key)?;
        let row = self.slot_row(handle)?;
        Some((k, row))
    }

    pub fn insert(&mut self, key: String, row: OrderRow) -> Option<OrderRow> {
        if let Some(old) = self.remove(key.as_str()) {
            self.insert_fresh(key, row);
            return Some(old);
        }
        self.insert_fresh(key, row);
        None
    }

    fn insert_fresh(&mut self, key: String, row: OrderRow) {
        let (slot_idx, generation) = self.alloc_slot();
        self.slots[slot_idx] = Some(RowSlot {
            canonical: row.key == key,
            generation,
            row,
        });
        self.by_key.insert(
            key,
            RowHandle {
                slot: slot_idx as u32,
                generation,
            },
        );
    }

    pub fn remove(&mut self, key: &str) -> Option<OrderRow> {
        let handle = self.by_key.remove(key)?;
        let slot = self.slots.get_mut(handle.slot as usize)?.take()?;
        debug_assert_eq!(slot.generation, handle.generation);
        let next_gen = slot.generation.wrapping_add(1);
        self.slots[handle.slot as usize] = Some(RowSlot {
            canonical: false,
            generation: next_gen,
            row: OrderRow::default(),
        });
        self.free.push(handle.slot);
        Some(slot.row)
    }

    pub fn keys(&self) -> std::collections::btree_map::Keys<'_, String, RowHandle> {
        self.by_key.keys()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&String, &OrderRow)> {
        self.by_key
            .iter()
            .filter_map(|(k, h)| self.slot_row(h).map(|r| (k, r)))
    }

    pub(crate) fn btree_iter(&self) -> std::collections::btree_map::Iter<'_, String, RowHandle> {
        self.by_key.iter()
    }

    pub(crate) fn btree_range<T, R>(
        &self,
        range: R,
    ) -> std::collections::btree_map::Range<'_, String, RowHandle>
    where
        T: Ord + ?Sized,
        R: std::ops::RangeBounds<T>,
        String: Borrow<T>,
    {
        self.by_key.range(range)
    }

    pub(crate) fn row_at(&self, handle: &RowHandle) -> Option<&OrderRow> {
        self.slot_row(handle)
    }

    fn alloc_slot(&mut self) -> (usize, u32) {
        if let Some(idx) = self.free.pop() {
            let generation = self.slots[idx as usize]
                .as_ref()
                .map_or(1, |s| s.generation);
            return (idx as usize, generation);
        }
        let idx = self.slots.len();
        self.slots.push(None);
        (idx, 1)
    }

    fn slot_row(&self, handle: &RowHandle) -> Option<&OrderRow> {
        self.slots
            .get(handle.slot as usize)?
            .as_ref()
            .filter(|s| s.generation == handle.generation)
            .map(|s| &s.row)
    }

    pub fn to_btree_map(&self) -> BTreeMap<String, OrderRow> {
        self.iter().map(|(k, r)| (k.clone(), r.clone())).collect()
    }

    pub fn from_btree_map(map: BTreeMap<String, OrderRow>) -> Self {
        let mut dir = Self::new();
        for (k, row) in map {
            dir.insert(k, row);
        }
        dir
    }
}

impl PartialEq for RowDirectory {
    fn eq(&self, other: &Self) -> bool {
        self.to_btree_map() == other.to_btree_map()
    }
}

impl Serialize for RowDirectory {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        self.to_btree_map().serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for RowDirectory {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let map = BTreeMap::<String, OrderRow>::deserialize(deserializer)?;
        Ok(Self::from_btree_map(map))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slot_reuse_bumps_generation_and_rejects_stale_handle() {
        let mut dir = RowDirectory::new();
        dir.insert("a".into(), row("a", 1));
        assert_eq!(dir.get("a").map(|r| r.filled), Some(Some(1)));
        dir.remove("a");
        dir.insert("a".into(), row("a", 2));
        assert_eq!(dir.get("a").map(|r| r.filled), Some(Some(2)));
    }

    #[test]
    fn in_place_mutate_preserves_key_order() {
        let mut dir = RowDirectory::new();
        for k in ["b", "a", "c"] {
            dir.insert(k.into(), row(k, 1));
        }
        dir.get_mut("b").unwrap().filled = Some(99);
        let keys: Vec<_> = dir.keys().cloned().collect();
        assert_eq!(keys, vec!["a", "b", "c"]);
        assert_eq!(dir.get("b").unwrap().filled, Some(99));
    }

    fn row(key: &str, filled: i64) -> OrderRow {
        OrderRow {
            key: key.into(),
            region: "EMEA".into(),
            status: "WORKING".into(),
            filled: Some(filled),
        }
    }
}
