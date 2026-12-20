//! Persist service + derived state after durable commits.

use crate::checkpoint_policy::{maybe_checkpoint_lane, CheckpointPolicy};
use crate::durable_service::{persist_service_snapshot, service_snapshot_path};
use crate::engine::SharedEngine;
use crate::server::AppState;

/// Durability relative to client ACK:
/// - `APPLIED` ACK is sent only after in-memory commit and subscription fan-out for the offset.
/// - With `--data-dir`, journal append happens before the ACK; service snapshot runs
///   asynchronously immediately after. Full SOW checkpoints are throttled by [`CheckpointPolicy`].
pub async fn persist_app_state(state: &AppState, engine: &SharedEngine) -> std::io::Result<()> {
    let Some(ref data_dir) = state.data_dir else {
        return Ok(());
    };
    let (cut, checksum, lane) = {
        let eng = engine.read().await;
        let cut = eng.committed_offset();
        let checksum = eng.restore_live_views_checksum(cut);
        if eng.durable_lane().is_some() {
            let mut d = state.service.derived.lock().expect("derived");
            d.source_cursor = cut;
            d.published_watermark = eng.live_views.join.published_watermark();
            d.plan_revision = state.service.policy.lock().expect("policy").revision();
        }
        let lane = eng.durable_lane().cloned();
        (cut, checksum, lane)
    };
    let snap = state.service.to_snapshot(&checksum);
    persist_service_snapshot(&service_snapshot_path(data_dir), &snap)?;
    if let Some(lane) = lane {
        maybe_checkpoint_lane(&lane, &state.checkpoint_policy, false)?;
    }
    let _ = cut;
    Ok(())
}

/// Force a checkpoint on the engine's durable lane (graceful shutdown / explicit persist).
pub fn force_checkpoint_engine(
    engine: &crate::engine::Engine,
    policy: &CheckpointPolicy,
) -> std::io::Result<()> {
    if let Some(lane) = engine.durable_lane() {
        maybe_checkpoint_lane(lane, policy, true)?;
    }
    Ok(())
}
