//! Persist service + derived state after durable commits.

use crate::durable_service::{persist_service_snapshot, service_snapshot_path};
use crate::engine::SharedEngine;
use crate::server::AppState;

/// Durability relative to client ACK:
/// - `APPLIED` ACK is sent only after in-memory commit and subscription fan-out for the offset.
/// - With `--data-dir`, journal append happens before the ACK; service snapshot + checkpoint run
///   asynchronously immediately after (same task, before the next publish is awaited).
pub async fn persist_app_state(state: &AppState, engine: &SharedEngine) -> std::io::Result<()> {
    let Some(ref data_dir) = state.data_dir else {
        return Ok(());
    };
    let (cut, checksum, checkpoint) = {
        let eng = engine.read().await;
        let cut = eng.committed_offset();
        let checksum = eng.restore_live_views_checksum(cut);
        if let Some(lane) = eng.durable_lane() {
            let mut d = state.service.derived.lock().expect("derived");
            d.source_cursor = cut;
            d.published_watermark = eng.live_views.join.published_watermark();
            d.plan_revision = state.service.policy.lock().expect("policy").revision();
            let _ = lane;
        }
        let checkpoint = eng.durable_lane().cloned();
        (cut, checksum, checkpoint)
    };
    let snap = state.service.to_snapshot(&checksum);
    if let Some(lane) = checkpoint {
        let mut part = lane.partition.lock().expect("partition");
        let _ = part.checkpoint();
        let _ = cut;
    }
    persist_service_snapshot(&service_snapshot_path(data_dir), &snap)
}
