//! A frozen copy of the grouped view that costs a commit only what it changed.
//!
//! Groups sit in small sorted chunks shared between images. Changing a group copies its
//! chunk if an older image still holds it, so a digest can be computed later, elsewhere.
//! Each chunk caches the exact bytes fed to the cut digest so egress need not rescan fields.

use std::sync::Arc;

use sha2::{Digest, Sha256};

use crate::record::{GroupAgg, GroupKey};

pub(crate) const CHUNK_GROUPS: usize = 32;

type Entry = (Arc<GroupKey>, GroupAgg);

#[derive(Debug, Clone)]
struct ChunkSlot {
    entries: Arc<Vec<Entry>>,
    preimage: Arc<[u8]>,
}

#[derive(Debug, Clone, Default)]
pub struct GroupImage {
    chunks: Vec<ChunkSlot>,
}

impl GroupImage {
    /// `groups` must be sorted by key.
    pub(crate) fn new(groups: impl Iterator<Item = (GroupKey, GroupAgg)>) -> Self {
        let entries: Vec<Entry> = groups.map(|(k, a)| (Arc::new(k), a)).collect();
        Self {
            chunks: entries
                .chunks(CHUNK_GROUPS)
                .map(|c| {
                    let v = Arc::new(c.to_vec());
                    ChunkSlot {
                        entries: v.clone(),
                        preimage: Arc::from(chunk_preimage(&v).into_boxed_slice()),
                    }
                })
                .collect(),
        }
    }

    /// Set `key` to `agg`, or remove it.
    pub(crate) fn set(&mut self, key: &GroupKey, agg: Option<GroupAgg>) {
        let after = self
            .chunks
            .partition_point(|c| c.entries.first().is_some_and(|(first, _)| **first <= *key));
        let at = after.saturating_sub(1);
        if self.chunks.is_empty() {
            let empty = Arc::<Vec<Entry>>::default();
            self.chunks.push(ChunkSlot {
                entries: empty.clone(),
                preimage: Arc::default(),
            });
        }
        let slot = &mut self.chunks[at];
        let chunk = &mut slot.entries;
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
            slot.preimage = Arc::from(chunk_preimage(chunk).into_boxed_slice());
            let upper_arc = Arc::new(upper);
            self.chunks.insert(
                at + 1,
                ChunkSlot {
                    entries: upper_arc.clone(),
                    preimage: Arc::from(chunk_preimage(&upper_arc).into_boxed_slice()),
                },
            );
        } else if chunk.is_empty() {
            self.chunks.remove(at);
        } else {
            slot.preimage = Arc::from(chunk_preimage(chunk).into_boxed_slice());
        }
    }

    /// The same digest as [`crate::GroupedView::digest`] when the image was taken.
    pub fn digest(&self) -> String {
        let mut h = Sha256::new();
        for slot in &self.chunks {
            h.update(slot.preimage.as_ref());
        }
        hex::encode(h.finalize())
    }
}

fn chunk_preimage(chunk: &[Entry]) -> Vec<u8> {
    let mut buf = Vec::new();
    for (k, a) in chunk {
        append_group_digest_bytes(&mut buf, k, a);
    }
    buf
}

pub(crate) fn append_group_digest_bytes(buf: &mut Vec<u8>, k: &GroupKey, agg: &GroupAgg) {
    buf.extend_from_slice(k.desk.as_bytes());
    buf.extend_from_slice(k.currency.as_bytes());
    buf.extend_from_slice(&agg.count.to_le_bytes());
    buf.extend_from_slice(&agg.sum_qty.to_le_bytes());
    if let Some(mn) = agg.min_qty {
        buf.extend_from_slice(&mn.to_le_bytes());
    }
    if let Some(mx) = agg.max_qty {
        buf.extend_from_slice(&mx.to_le_bytes());
    }
}

pub(crate) fn digest_groups<'a>(
    groups: impl Iterator<Item = (&'a GroupKey, &'a GroupAgg)>,
) -> String {
    let mut h = Sha256::new();
    let mut buf = Vec::new();
    for (k, agg) in groups {
        append_group_digest_bytes(&mut buf, k, agg);
        h.update(&buf);
        buf.clear();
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
            assert!(image.chunks.iter().all(|c| !c.entries.is_empty()));
            if offset % 97 == 0 {
                taken.push((image, view.digest()));
            }
        }
        for (image, digest) in taken {
            assert_eq!(image.digest(), digest);
        }
    }
}
