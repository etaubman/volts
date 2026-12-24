//! Durable partition format: WAL journal, checkpoints, recovery, replay, and work queues (R2+).
//!
//! Gate entry points live in [`gates`] (`verify_v17`–`verify_v19`, `verify_p05`, `verify_v21`, `verify_x06`, `verify_x08`).
//! Binary layout constants: [`format::FORMAT_VERSION`].
//!
//! [`gates`]: crate::gates
//! [`format::FORMAT_VERSION`]: crate::format::FORMAT_VERSION

#![forbid(unsafe_code)]

pub mod checkpoint;
pub mod extras;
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
pub mod time_index;
pub mod work_queue;

pub use checkpoint::{count_checkpoints, prune_checkpoints};
pub use format::{golden_segment_header_bytes, golden_wrapped_empty_entry, FORMAT_VERSION};
pub use gates::{
    verify_p05, verify_v17, verify_v18, verify_v19, verify_v21, verify_x06, verify_x08,
};
pub use partition::{DurablePartition, LatestCheckpoint, ReceiptLevel};
pub use work_queue::{AckOutcome, WorkQueue, WorkQueueConfig, WorkQueueStats};
