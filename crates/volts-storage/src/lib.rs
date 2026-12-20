#![forbid(unsafe_code)]

pub mod checkpoint;
pub mod failpoint;
pub mod format;
pub mod gates;
pub mod history;
pub mod journal;
pub mod observability;
pub mod partition;
pub mod producer;
pub mod queue;
pub mod recovery;
pub mod replay;
pub mod work_queue;

pub use checkpoint::{count_checkpoints, prune_checkpoints};
pub use format::{golden_segment_header_bytes, golden_wrapped_empty_entry, FORMAT_VERSION};
pub use gates::{
    verify_p05, verify_v17, verify_v18, verify_v19, verify_v21, verify_x06, verify_x08,
};
pub use partition::{DurablePartition, LatestCheckpoint, ReceiptLevel};
pub use work_queue::{AckOutcome, WorkQueue, WorkQueueConfig, WorkQueueStats};
