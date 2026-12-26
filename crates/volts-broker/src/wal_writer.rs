//! Dedicated WAL install task: `write_buffered` off the topic owner (W1–W3).

use std::sync::{Arc, OnceLock};

use tokio::sync::{mpsc, oneshot};
use volts_storage::journal::WalReceiptProgress;
use volts_types::{ErrorCode, VoltsError};
use volts_wal::{coalesce_installs, dedicated_wal_writer_enabled, InstallTarget};

use crate::durable_lane::DurableLane;

static WRITER: OnceLock<Arc<DedicatedWalWriter>> = OnceLock::new();

pub(crate) fn install_service() -> Option<&'static Arc<DedicatedWalWriter>> {
    if dedicated_wal_writer_enabled() {
        Some(WRITER.get_or_init(|| Arc::new(DedicatedWalWriter::spawn())))
    } else {
        WRITER.get()
    }
}

/// Ensure the background install task is running (durable brokers only).
pub(crate) fn ensure_started() {
    let _ = install_service();
}

struct InstallReply {
    lane: Arc<DurableLane>,
    through: u64,
    reply: oneshot::Sender<Result<WalReceiptProgress, VoltsError>>,
}

pub(crate) struct WalInstallHandle {
    lane: Arc<DurableLane>,
    _through: u64,
    wait: Option<oneshot::Receiver<Result<WalReceiptProgress, VoltsError>>>,
}

impl WalInstallHandle {
    pub(crate) fn new_inline(lane: Arc<DurableLane>) -> Self {
        Self {
            lane,
            _through: 0,
            wait: None,
        }
    }

    pub(crate) fn new_async(
        lane: Arc<DurableLane>,
        through: u64,
        wait: oneshot::Receiver<Result<WalReceiptProgress, VoltsError>>,
    ) -> Self {
        Self {
            lane,
            _through: through,
            wait: Some(wait),
        }
    }

    pub(crate) async fn finish(self) -> Result<Option<WalReceiptProgress>, VoltsError> {
        if let Some(wait) = self.wait {
            Ok(Some(wait.await.map_err(|_| {
                durable_write_error("wal install dropped".into())
            })??))
        } else {
            Ok(Some(inline_install(&self.lane)?))
        }
    }

}

#[cfg(test)]
impl WalInstallHandle {
    pub(crate) fn finish_blocking(self) -> Result<Option<WalReceiptProgress>, VoltsError> {
        if let Some(wait) = self.wait {
            Ok(Some(wait.blocking_recv().map_err(|_| {
                durable_write_error("wal install dropped".into())
            })??))
        } else {
            Ok(Some(inline_install(&self.lane)?))
        }
    }
}

pub(crate) struct DedicatedWalWriter {
    tx: mpsc::Sender<InstallReply>,
}

impl DedicatedWalWriter {
    fn spawn() -> Self {
        let (tx, mut rx) = mpsc::channel::<InstallReply>(4096);
        tokio::spawn(async move {
            loop {
                let first = match rx.recv().await {
                    Some(m) => m,
                    None => break,
                };
                let mut batch = vec![first];
                while let Ok(more) = rx.try_recv() {
                    batch.push(more);
                }
                let _ = tokio::task::spawn_blocking(move || {
                    let progress = install_batch_sync(&batch);
                    complete_install_batch(batch, progress);
                })
                .await;
            }
        });
        Self { tx }
    }

    pub(crate) fn submit(
        &self,
        lane: Arc<DurableLane>,
        through: u64,
    ) -> oneshot::Receiver<Result<WalReceiptProgress, VoltsError>> {
        let (reply_tx, reply_rx) = oneshot::channel();
        let msg = InstallReply {
            lane,
            through,
            reply: reply_tx,
        };
        if let Err(e) = self.tx.try_send(msg) {
            let returned = match e {
                tokio::sync::mpsc::error::TrySendError::Full(r)
                | tokio::sync::mpsc::error::TrySendError::Closed(r) => r,
            };
            let _ = returned.reply.send(inline_install(&returned.lane));
        }
        reply_rx
    }
}

fn install_batch_sync(
    batch: &[InstallReply],
) -> std::collections::HashMap<u64, Result<WalReceiptProgress, VoltsError>> {
    let targets: Vec<InstallTarget> = batch
        .iter()
        .map(|j| InstallTarget {
            lane_id: j.lane.lane_install_id(),
            through: j.through,
        })
        .collect();
    let coalesced = coalesce_installs(&targets);
    let mut by_lane: std::collections::HashMap<u64, Arc<DurableLane>> =
        std::collections::HashMap::new();
    for job in batch {
        by_lane
            .entry(job.lane.lane_install_id())
            .or_insert_with(|| job.lane.clone());
    }
    let mut progress: std::collections::HashMap<u64, Result<WalReceiptProgress, VoltsError>> =
        std::collections::HashMap::new();
    for target in coalesced {
        let Some(lane) = by_lane.get(&target.lane_id) else {
            continue;
        };
        let result = inline_install(lane);
        progress.insert(target.lane_id, result);
    }
    progress
}

fn complete_install_batch(
    batch: Vec<InstallReply>,
    progress: std::collections::HashMap<u64, Result<WalReceiptProgress, VoltsError>>,
) {
    for job in batch {
        let id = job.lane.lane_install_id();
        let result = progress
            .get(&id)
            .cloned()
            .unwrap_or_else(|| Err(durable_write_error("wal install batch missing lane".into())));
        let _ = job.reply.send(result);
    }
}

fn inline_install(lane: &Arc<DurableLane>) -> Result<WalReceiptProgress, VoltsError> {
    lane.install_buffered_writes().map_err(|e| {
        let msg = e.to_string();
        durable_write_error(msg)
    })
}

fn durable_write_error(message: String) -> VoltsError {
    VoltsError::Coded {
        code: ErrorCode::CorruptLog,
        message,
        retryable: false,
    }
}

pub(crate) fn queue_install(lane: Arc<DurableLane>, through: u64) -> WalInstallHandle {
    let on_runtime = tokio::runtime::Handle::try_current().is_ok();
    if dedicated_wal_writer_enabled() && on_runtime {
        if let Some(svc) = install_service() {
            let wait = svc.submit(lane.clone(), through);
            return WalInstallHandle::new_async(lane, through, wait);
        }
    }
    WalInstallHandle::new_inline(lane)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;
    use volts_storage::partition::ReceiptLevel;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dedicated_install_moves_written_watermark() {
        std::env::set_var("VOLTS_DEDICATED_WAL_WRITER", "1");
        let dir = TempDir::new().unwrap();
        let lane = DurableLane::open(dir.path(), "g", 1 << 20).unwrap();
        ensure_started();
        {
            let mut part = crate::sync::lock_unpoisoned(&lane.partition);
            part.set_deferred_writes(true).unwrap();
        }
        let handle = queue_install(lane.clone(), 0);
        let progress = handle.finish().await.unwrap().unwrap();
        assert_eq!(
            progress.stats.written_through,
            progress.stats.appended_through
        );
        std::env::remove_var("VOLTS_DEDICATED_WAL_WRITER");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dedicated_path_matches_inline_after_engine_batch() {
        use crate::engine::Engine;
        use std::sync::Arc;
        for dedicated in [false, true] {
            std::env::set_var(
                "VOLTS_DEDICATED_WAL_WRITER",
                if dedicated { "1" } else { "0" },
            );
            if dedicated {
                ensure_started();
            }
            let dir = TempDir::new().unwrap();
            let mut eng = Engine::new(
                "g".into(),
                "orders".into(),
                "t".into(),
                Arc::new(crate::metrics::Counters::default()),
                256,
                1024,
                512,
            );
            eng.attach_durable(DurableLane::open(dir.path(), "g", 1 << 20).unwrap());
            eng.begin_wal_batch();
            eng.publish("k".into(), Some(serde_json::json!({})), false, None, "r")
                .unwrap();
            let install = eng.end_wal_batch().unwrap();
            let progress = Engine::finish_wal_install(install).await.unwrap().unwrap();
            assert_eq!(progress.stats.written_through, 1);
            assert_eq!(
                ReceiptLevel::for_wal_offset(&progress.stats, 1),
                ReceiptLevel::Written
            );
        }
        std::env::remove_var("VOLTS_DEDICATED_WAL_WRITER");
    }
}
