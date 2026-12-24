//! FIFO log storage that never reallocates its elements.
//!
//! A `VecDeque` holding millions of retained entries doubles by copying the whole
//! buffer (tens of MB) while the topic lock is held; `mremap` hides that on glibc, but
//! not on Windows or with other allocators. Fixed-size chunks keep every append O(1)
//! with no large copies, and offset-indexed reads stay O(1).

use std::collections::VecDeque;
use std::fmt;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

const CHUNK: usize = 4_096;

/// Chunked FIFO: push at the back, pop at the front, index from the front.
///
/// Invariant: every chunk except the first and the last holds exactly `CHUNK` items.
pub struct ChunkedDeque<T> {
    chunks: VecDeque<VecDeque<T>>,
    len: usize,
    spare: Option<VecDeque<T>>,
}

impl<T> Default for ChunkedDeque<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> ChunkedDeque<T> {
    pub fn new() -> Self {
        Self {
            chunks: VecDeque::new(),
            len: 0,
            spare: None,
        }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn front(&self) -> Option<&T> {
        self.chunks.front().and_then(|c| c.front())
    }

    pub fn back(&self) -> Option<&T> {
        self.chunks.back().and_then(|c| c.back())
    }

    pub fn push_back(&mut self, value: T) {
        if self.chunks.back().is_none_or(|c| c.len() == CHUNK) {
            let chunk = self
                .spare
                .take()
                .unwrap_or_else(|| VecDeque::with_capacity(CHUNK));
            self.chunks.push_back(chunk);
        }
        if let Some(last) = self.chunks.back_mut() {
            last.push_back(value);
        }
        self.len += 1;
    }

    pub fn pop_front(&mut self) -> Option<T> {
        let first = self.chunks.front_mut()?;
        let value = first.pop_front()?;
        if first.is_empty() {
            if let Some(empty) = self.chunks.pop_front() {
                if empty.capacity() >= CHUNK {
                    self.spare = Some(empty);
                }
            }
        }
        self.len -= 1;
        Some(value)
    }

    pub fn iter(&self) -> impl DoubleEndedIterator<Item = &T> + '_ {
        self.chunks.iter().flat_map(|c| c.iter())
    }

    /// Items from position `start` (0 = front) to the back.
    pub fn iter_from(&self, start: usize) -> impl Iterator<Item = &T> + '_ {
        let (chunk, within) = match self.chunks.front() {
            Some(first) if start >= first.len() => {
                let rest = start - first.len();
                (1 + rest / CHUNK, rest % CHUNK)
            }
            _ => (0, start),
        };
        self.chunks
            .range(chunk.min(self.chunks.len())..)
            .enumerate()
            .flat_map(move |(i, c)| c.range(if i == 0 { within.min(c.len()) } else { 0 }..))
    }
}

impl<'a, T> IntoIterator for &'a ChunkedDeque<T> {
    type Item = &'a T;
    type IntoIter = Box<dyn Iterator<Item = &'a T> + 'a>;

    fn into_iter(self) -> Self::IntoIter {
        Box::new(self.iter())
    }
}

impl<T> FromIterator<T> for ChunkedDeque<T> {
    fn from_iter<I: IntoIterator<Item = T>>(iter: I) -> Self {
        let mut out = Self::new();
        for v in iter {
            out.push_back(v);
        }
        out
    }
}

impl<T: Clone> Clone for ChunkedDeque<T> {
    fn clone(&self) -> Self {
        self.iter().cloned().collect()
    }
}

impl<T: fmt::Debug> fmt::Debug for ChunkedDeque<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list().entries(self.iter()).finish()
    }
}

impl<T: PartialEq> PartialEq for ChunkedDeque<T> {
    fn eq(&self, other: &Self) -> bool {
        self.len == other.len && self.iter().eq(other.iter())
    }
}

impl<T: Serialize> Serialize for ChunkedDeque<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.iter())
    }
}

impl<'de, T: Deserialize<'de>> Deserialize<'de> for ChunkedDeque<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Ok(Vec::<T>::deserialize(deserializer)?.into_iter().collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fifo_and_indexed_reads_across_chunks() {
        let mut d = ChunkedDeque::new();
        for i in 0..(CHUNK * 3 + 17) {
            d.push_back(i);
        }
        for i in 0..(CHUNK + 5) {
            assert_eq!(d.pop_front(), Some(i));
        }
        let front = CHUNK + 5;
        assert_eq!(d.len(), CHUNK * 2 + 12);
        assert_eq!(d.front(), Some(&front));
        assert_eq!(d.back(), Some(&(CHUNK * 3 + 16)));
        for start in [
            0,
            1,
            CHUNK - 6,
            CHUNK - 5,
            CHUNK,
            CHUNK * 2 + 11,
            CHUNK * 2 + 12,
            99_999,
        ] {
            let got: Vec<usize> = d.iter_from(start).copied().collect();
            let want: Vec<usize> = d.iter().skip(start).copied().collect();
            assert_eq!(got, want, "start {start}");
        }
        for i in 0..50 {
            d.push_back(100_000 + i);
        }
        let all: Vec<usize> = d.iter().copied().collect();
        assert_eq!(all.len(), d.len());
        assert!(all.windows(2).all(|w| w[0] < w[1]));
        while d.pop_front().is_some() {}
        assert!(d.is_empty() && d.front().is_none());
        d.push_back(7);
        assert_eq!(d.iter_from(0).copied().collect::<Vec<_>>(), vec![7]);
    }

    #[test]
    fn serde_roundtrip() {
        let d: ChunkedDeque<u32> = (0..10_000).collect();
        let text = serde_json::to_string(&d).unwrap();
        let back: ChunkedDeque<u32> = serde_json::from_str(&text).unwrap();
        assert_eq!(d, back);
    }
}
