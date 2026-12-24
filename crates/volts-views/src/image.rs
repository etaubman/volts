//! A frozen copy of the grouped view that costs a commit only what it changed.
//!
//! Groups sit in small sorted chunks shared between images. Changing a group copies its
//! chunk if an older image still holds it, so a digest can be computed later, elsewhere.

use std::sync::Arc;

use sha2::{Digest, Sha256};

use crate::record::{GroupAgg, GroupKey};

pub(crate) const CHUNK_GROUPS: usize = 32;

type Entry = (Arc<GroupKey>, GroupAgg);

#[derive(Debug, Clone, Default)]
pub struct GroupImage {
    chunks: Vec<Arc<Vec<Entry>>>,
}

impl GroupImage {
    /// `groups` must be sorted by key.
    pub(crate) fn new(groups: impl Iterator<Item = (GroupKey, GroupAgg)>) -> Self {
        let entries: Vec<Entry> = groups.map(|(k, a)| (Arc::new(k), a)).collect();
        Self {
            chunks: entries
                .chunks(CHUNK_GROUPS)
                .map(|c| Arc::new(c.to_vec()))
                .collect(),
        }
    }

    /// Set `key` to `agg`, or remove it.
    pub(crate) fn set(&mut self, key: &GroupKey, agg: Option<GroupAgg>) {
        let after = self
            .chunks
            .partition_point(|c| c.first().is_some_and(|(first, _)| **first <= *key));
        let at = after.saturating_sub(1);
        if self.chunks.is_empty() {
            self.chunks.push(Arc::default());
        }
        let chunk = &mut self.chunks[at];
        match (chunk.binary_search_by(|(k, _)| (**k).cmp(key)), agg) {
            (Ok(i), Some(agg)) => Arc::make_mut(chunk)[i].1 = agg,
            (Ok(i), None) => {
                Arc::make_mut(chunk).remove(i);
            }
            (Err(i), Some(agg)) => {
                Arc::make_mut(chunk).insert(i, (Arc::new(key.clone()), agg));
            }
            (Err(_), None) => {}
        }
        if chunk.len() > 2 * CHUNK_GROUPS {
            let upper = Arc::make_mut(chunk).split_off(CHUNK_GROUPS);
            self.chunks.insert(at + 1, Arc::new(upper));
        } else if chunk.is_empty() {
            self.chunks.remove(at);
        }
    }

    /// The same digest as [`crate::GroupedView::digest`] when the image was taken.
    pub fn digest(&self) -> String {
        digest_groups(
            self.chunks
                .iter()
                .flat_map(|c| c.iter())
                .map(|(k, a)| (&**k, a)),
        )
    }
}

pub(crate) fn digest_groups<'a>(
    groups: impl Iterator<Item = (&'a GroupKey, &'a GroupAgg)>,
) -> String {
    let mut h = Sha256::new();
    for (k, agg) in groups {
        h.update(k.desk.as_bytes());
        h.update(k.currency.as_bytes());
        h.update(agg.count.to_le_bytes());
        h.update(agg.sum_qty.to_le_bytes());
        if let Some(mn) = agg.min_qty {
            h.update(mn.to_le_bytes());
        }
        if let Some(mx) = agg.max_qty {
            h.update(mx.to_le_bytes());
        }
    }
    hex::encode(h.finalize())
}

/// Checksum of a grouped view whose groups digest to `groups`, at `cut`.
pub fn view_checksum(cut: u64, groups: &str) -> String {
    let mut h = Sha256::new();
    h.update(cut.to_le_bytes());
    h.update(groups.as_bytes());
    hex::encode(h.finalize())
}

#[cfg(test)]
mod tests {
    use crate::{GroupedView, TradeOrder};

    #[test]
    fn an_image_keeps_the_digest_of_its_moment() {
        let mut view = GroupedView::default();
        let mut taken = Vec::new();
        let mut state = 7u64;
        for offset in 1..=4_000u64 {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let order = TradeOrder {
                order_key: format!("o{}", (state >> 33) % 700),
                desk: format!("d{}", (state >> 21) % 400),
                currency: "USD".into(),
                instrument_id: String::new(),
                quantity: ((state >> 45) % 90) as i64,
                deleted: (state >> 55) % 3 == 0,
            };
            view.apply_order(offset, &order).unwrap();
            let image = view.image();
            assert!(image.chunks.iter().all(|c| !c.is_empty()));
            if offset % 97 == 0 {
                taken.push((image, view.digest()));
            }
        }
        for (image, digest) in taken {
            assert_eq!(image.digest(), digest);
        }
    }
}
