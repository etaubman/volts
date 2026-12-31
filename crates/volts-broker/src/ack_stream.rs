//! Stream-qualified replication acknowledgments (data partition vs bookmarks).

use std::hash::{Hash, Hasher};

use volts_storage::ReceiptLevel;

pub type PartitionId = u32;

/// Identity of an acknowledgment stream; data and bookmarks keep separate watermarks.
#[derive(Debug, Clone)]
pub enum AckStream {
    Data {
        topic: String,
        partition: PartitionId,
    },
    Bookmarks,
}

impl PartialEq for AckStream {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (
                Self::Data {
                    topic: a,
                    partition: p,
                },
                Self::Data {
                    topic: b,
                    partition: q,
                },
            ) => a == b && p == q,
            (Self::Bookmarks, Self::Bookmarks) => true,
            _ => false,
        }
    }
}

impl Eq for AckStream {}

impl Hash for AckStream {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            Self::Data { topic, partition } => {
                0u8.hash(state);
                topic.hash(state);
                partition.hash(state);
            }
            Self::Bookmarks => 1u8.hash(state),
        }
    }
}

impl AckStream {
    pub fn data_topic(topic: impl Into<String>) -> Self {
        let mut topic = topic.into();
        // One-release alias: replica acks for `orders` confirm the default `events` topic.
        if topic == "orders" {
            topic = "events".into();
        }
        Self::Data {
            topic,
            partition: 0,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamReceipt {
    pub offset: u64,
    pub level: ReceiptLevel,
}

impl StreamReceipt {
    pub fn satisfies(&self, need_offset: u64, need_level: ReceiptLevel) -> bool {
        self.offset >= need_offset && ReceiptLevel::satisfies(self.level, need_level)
    }
}
