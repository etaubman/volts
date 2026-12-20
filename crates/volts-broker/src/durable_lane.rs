//! Durable partition lane attached to the live broker engine.

use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use volts_storage::partition::{generation_from_str, DurablePartition};

#[derive(Debug)]
pub(crate) struct LaneCheckpointState {
    pub last_at: Instant,
    pub commits_since: u64,
}

pub struct DurableLane {
    pub partition_dir: PathBuf,
    pub partition: Mutex<DurablePartition>,
    pub service_snapshot_path: PathBuf,
    pub producer_seq: AtomicU64,
    pub(crate) checkpoint: Mutex<LaneCheckpointState>,
}

impl DurableLane {
    pub fn open(
        data_dir: &std::path::Path,
        generation: &str,
    ) -> Result<Arc<Self>, volts_storage::partition::DurableError> {
        std::fs::create_dir_all(data_dir)?;
        let part_dir = data_dir.join("partition");
        let gen = generation_from_str(generation);
        let partition = DurablePartition::open(&part_dir, gen)?;
        Ok(Arc::new(Self {
            partition_dir: part_dir,
            partition: Mutex::new(partition),
            service_snapshot_path: data_dir.join("service_snapshot.json"),
            producer_seq: AtomicU64::new(1),
            checkpoint: Mutex::new(LaneCheckpointState {
                last_at: Instant::now(),
                commits_since: 0,
            }),
        }))
    }

    pub fn now_ns() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0)
    }
}
