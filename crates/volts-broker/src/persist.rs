//! Persist service + derived state after durable commits.

use crate::durable_service::{persist_service_snapshot, service_snapshot_path};
use crate::server::AppState;

pub fn persist_app_state(state: &AppState) -> std::io::Result<()> {
    let Some(ref data_dir) = state.data_dir else {
        return Ok(());
    };
    let engine = state.engine.blocking_read();
    let cut = engine.committed_offset();
    let checksum = engine.restore_live_views_checksum(cut);
    if let Some(lane) = engine.durable_lane() {
        let mut d = state.service.derived.lock().expect("derived");
        d.source_cursor = cut;
        d.published_watermark = engine.live_views.join.published_watermark();
        d.plan_revision = state.service.policy.lock().expect("policy").revision();
        let _ = lane;
    }
    let snap = state.service.to_snapshot(&checksum);
    if let Some(lane) = engine.durable_lane() {
        let mut part = lane.partition.lock().expect("partition");
        let _ = part.checkpoint();
    }
    persist_service_snapshot(&service_snapshot_path(data_dir), &snap)
}
