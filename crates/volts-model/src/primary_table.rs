//! Primary keyed row table with a slot-backed default and BTree reference backing.

use std::collections::BTreeMap;
use std::ops::RangeBounds;

use serde::{Deserialize, Serialize};

use crate::key_store::{RowDirectory, RowHandle};
use crate::record::OrderRow;

#[derive(Debug, Clone)]
enum PrimaryBacking {
    Reference(BTreeMap<String, OrderRow>),
    Slotted(RowDirectory),
}

impl Default for PrimaryBacking {
    fn default() -> Self {
        Self::Slotted(RowDirectory::new())
    }
}

/// Ordered live rows for [`crate::store::OwnerStore`].
#[derive(Debug, Clone, Default)]
pub struct PrimaryTable(PrimaryBacking);

impl PrimaryTable {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_reference_backing() -> Self {
        Self(PrimaryBacking::Reference(BTreeMap::new()))
    }

    pub fn is_slotted(&self) -> bool {
        matches!(self.0, PrimaryBacking::Slotted(_))
    }

    pub fn len(&self) -> usize {
        match &self.0 {
            PrimaryBacking::Reference(m) => m.len(),
            PrimaryBacking::Slotted(d) => d.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn contains_key(&self, key: &str) -> bool {
        match &self.0 {
            PrimaryBacking::Reference(m) => m.contains_key(key),
            PrimaryBacking::Slotted(d) => d.contains_key(key),
        }
    }

    pub fn get(&self, key: &str) -> Option<&OrderRow> {
        match &self.0 {
            PrimaryBacking::Reference(m) => m.get(key),
            PrimaryBacking::Slotted(d) => d.get(key),
        }
    }

    pub fn get_mut(&mut self, key: &str) -> Option<&mut OrderRow> {
        match &mut self.0 {
            PrimaryBacking::Reference(m) => m.get_mut(key),
            PrimaryBacking::Slotted(d) => d.get_mut(key),
        }
    }

    pub(crate) fn get_mut_with_hint(
        &mut self,
        key: &str,
        hint: &mut Option<RowHandle>,
    ) -> Option<&mut OrderRow> {
        match &mut self.0 {
            PrimaryBacking::Reference(m) => {
                *hint = None;
                m.get_mut(key)
            }
            PrimaryBacking::Slotted(d) => d.get_mut_with_hint(key, hint),
        }
    }

    pub fn get_key_value(&self, key: &str) -> Option<(&String, &OrderRow)> {
        match &self.0 {
            PrimaryBacking::Reference(m) => m.get_key_value(key),
            PrimaryBacking::Slotted(d) => d.get_key_value(key),
        }
    }

    pub fn insert(&mut self, key: String, row: OrderRow) -> Option<OrderRow> {
        match &mut self.0 {
            PrimaryBacking::Reference(m) => m.insert(key, row),
            PrimaryBacking::Slotted(d) => d.insert(key, row),
        }
    }

    pub fn remove(&mut self, key: &str) -> Option<OrderRow> {
        match &mut self.0 {
            PrimaryBacking::Reference(m) => m.remove(key),
            PrimaryBacking::Slotted(d) => d.remove(key),
        }
    }

    pub fn keys(&self) -> PrimaryKeys<'_> {
        match &self.0 {
            PrimaryBacking::Reference(m) => PrimaryKeys::Reference(m.keys()),
            PrimaryBacking::Slotted(d) => PrimaryKeys::Slotted(d.keys()),
        }
    }

    pub fn values<'a>(&'a self) -> PrimaryValues<'a> {
        match &self.0 {
            PrimaryBacking::Reference(m) => PrimaryValues::Reference(m.values()),
            PrimaryBacking::Slotted(d) => PrimaryValues::Slotted(RowValueIter {
                keys: d.keys(),
                dir: d,
            }),
        }
    }

    pub fn iter(&self) -> PrimaryIter<'_> {
        match &self.0 {
            PrimaryBacking::Reference(m) => PrimaryIter::Reference(m.iter()),
            PrimaryBacking::Slotted(d) => PrimaryIter::Slotted(SlottedTupleIter {
                inner: d.btree_iter(),
                dir: d,
            }),
        }
    }

    pub fn range<T, R>(&self, range: R) -> PrimaryRangeIter<'_>
    where
        T: Ord + ?Sized,
        R: RangeBounds<T>,
        String: std::borrow::Borrow<T>,
    {
        match &self.0 {
            PrimaryBacking::Reference(m) => PrimaryRangeIter::Reference(m.range(range)),
            PrimaryBacking::Slotted(d) => PrimaryRangeIter::Slotted(SlottedRangeIter {
                inner: d.btree_range(range),
                dir: d,
            }),
        }
    }

    pub fn as_btree_map(&self) -> BTreeMap<String, OrderRow> {
        self.iter().map(|(k, r)| (k.clone(), r.clone())).collect()
    }
}

impl PartialEq for PrimaryTable {
    fn eq(&self, other: &Self) -> bool {
        self.as_btree_map() == other.as_btree_map()
    }
}

impl Serialize for PrimaryTable {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        self.as_btree_map().serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for PrimaryTable {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let map = BTreeMap::<String, OrderRow>::deserialize(deserializer)?;
        let mut table = Self::new();
        for (k, row) in map {
            table.insert(k, row);
        }
        Ok(table)
    }
}

pub enum PrimaryIter<'a> {
    Reference(std::collections::btree_map::Iter<'a, String, OrderRow>),
    Slotted(SlottedTupleIter<'a>),
}

pub struct SlottedTupleIter<'a> {
    inner: std::collections::btree_map::Iter<'a, String, crate::key_store::RowHandle>,
    dir: &'a RowDirectory,
}

impl<'a> Iterator for SlottedTupleIter<'a> {
    type Item = (&'a String, &'a OrderRow);

    fn next(&mut self) -> Option<Self::Item> {
        let (k, h) = self.inner.next()?;
        self.dir.row_at(h).map(|r| (k, r))
    }
}

impl<'a> Iterator for PrimaryIter<'a> {
    type Item = (&'a String, &'a OrderRow);

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            PrimaryIter::Reference(it) => it.next(),
            PrimaryIter::Slotted(it) => it.next(),
        }
    }
}

pub enum PrimaryRangeIter<'a> {
    Reference(std::collections::btree_map::Range<'a, String, OrderRow>),
    Slotted(SlottedRangeIter<'a>),
}

pub struct SlottedRangeIter<'a> {
    inner: std::collections::btree_map::Range<'a, String, crate::key_store::RowHandle>,
    dir: &'a RowDirectory,
}

impl<'a> Iterator for SlottedRangeIter<'a> {
    type Item = (&'a String, &'a OrderRow);

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let (k, h) = self.inner.next()?;
            if let Some(row) = self.dir.row_at(h) {
                return Some((k, row));
            }
        }
    }
}

impl<'a> Iterator for PrimaryRangeIter<'a> {
    type Item = (&'a String, &'a OrderRow);

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            PrimaryRangeIter::Reference(it) => it.next(),
            PrimaryRangeIter::Slotted(it) => it.next(),
        }
    }
}

pub struct RowValueIter<'a> {
    keys: std::collections::btree_map::Keys<'a, String, crate::key_store::RowHandle>,
    dir: &'a RowDirectory,
}

pub enum PrimaryValues<'a> {
    Reference(std::collections::btree_map::Values<'a, String, OrderRow>),
    Slotted(RowValueIter<'a>),
}

impl<'a> Iterator for RowValueIter<'a> {
    type Item = &'a OrderRow;

    fn next(&mut self) -> Option<Self::Item> {
        let key = self.keys.next()?;
        self.dir.get(key)
    }
}

impl<'a> Iterator for PrimaryValues<'a> {
    type Item = &'a OrderRow;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            PrimaryValues::Reference(it) => it.next(),
            PrimaryValues::Slotted(it) => it.next(),
        }
    }
}

pub enum PrimaryKeys<'a> {
    Reference(std::collections::btree_map::Keys<'a, String, OrderRow>),
    Slotted(std::collections::btree_map::Keys<'a, String, crate::key_store::RowHandle>),
}

impl<'a> Iterator for PrimaryKeys<'a> {
    type Item = &'a String;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            PrimaryKeys::Reference(it) => it.next(),
            PrimaryKeys::Slotted(it) => it.next(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slotted_matches_reference_for_random_ops() {
        let mut reference = PrimaryTable::with_reference_backing();
        let mut slotted = PrimaryTable::new();
        for i in 0..500u64 {
            let key = format!("k{}", i % 40);
            let row = OrderRow {
                key: key.clone(),
                region: ["EMEA", "AMER"][(i % 2) as usize].into(),
                status: "WORKING".into(),
                filled: Some(i as i64),
            };
            if i % 9 == 0 {
                reference.remove(&key);
                slotted.remove(&key);
            } else {
                reference.insert(key.clone(), row.clone());
                slotted.insert(key, row);
            }
        }
        assert_eq!(reference, slotted);
        assert!(slotted.is_slotted());
    }
}
