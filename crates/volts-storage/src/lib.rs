//! A partition's write-ahead log (WAL), checkpoints and replay readers.
//!
//! Start with [`DurablePartition::open`]. Recovery restores the newest readable
//! checkpoint, replays later records and reopens the active segment for append.
//! Check the partition's recovery status before serving the recovered rows.
//!
//! Choose a reader according to what the caller needs to establish.
//!
//! - [`journal::replay_dir_visit`] rebuilds state and reports gaps and damage.
//! - [`journal::scan_entries_after`] reads a bounded range, for example to
//!   advance a checkpoint shadow while the live writer continues.
//! - [`journal::WalTailer`] keeps a byte position across polls and rotations.
//!
//! [`format`](mod@format) defines the on-disk bytes. [`gates`] exercises recovery, replay
//! and queue behavior under controlled failures.

#![forbid(unsafe_code)]

pub mod checkpoint;
pub mod extras;
pub mod failpoint;
#[cfg(test)]
mod faults;
pub mod format;
pub mod gates;
pub mod history;
pub mod journal;
pub mod native;
pub mod observability;
pub mod partition;
pub mod producer;
#[cfg(test)]
mod qualification;
pub mod queue;
pub mod recovery;
pub mod replay;
#[cfg(feature = "route-counters")]
pub mod routes;
pub mod time_index;
mod transaction;
pub mod work_queue;

pub use checkpoint::{count_checkpoints, prune_checkpoints};
pub use format::{golden_segment_header_bytes, golden_wrapped_empty_entry, FORMAT_VERSION};
pub use gates::{
    verify_p05, verify_v17, verify_v18, verify_v19, verify_v21, verify_x06, verify_x08,
};
pub use partition::{DurablePartition, LatestCheckpoint, ReceiptLevel};
pub use producer::{PreparedProducerWrite, ProducerLedger};
pub use work_queue::{AckOutcome, WorkQueue, WorkQueueConfig, WorkQueueStats};
