//! Throttled SOW checkpoint scheduling (decoupled from per-publish journal append).

use std::sync::Arc;
use std::time::Duration;

use crate::durable_lane::DurableLane;

#[derive(Debug, Clone)]
pub struct CheckpointPolicy {
    pub interval_secs: u64,
    pub every_commits: u64,
    pub retain: usize,
}

impl Default for CheckpointPolicy {
    fn default() -> Self {
        Self {
            interval_secs: 30,
            every_commits: 5000,
            retain: 2,
        }
    }
}

/// After a successful durable publish, maybe take a full SOW checkpoint per policy.
pub fn maybe_checkpoint_lane(
    lane: &Arc<DurableLane>,
    policy: &CheckpointPolicy,
    force: bool,
) -> std::io::Result<()> {
    let due = {
        let mut st = lane
            .checkpoint
            .lock()
            .map_err(|e| std::io::Error::other(e.to_string()))?;
        st.commits_since = st.commits_since.saturating_add(1);
        force
            || st.commits_since >= policy.every_commits
            || st.last_at.elapsed() >= Duration::from_secs(policy.interval_secs)
    };
    if !due {
        return Ok(());
    }
    let mut part = lane
        .partition
        .lock()
        .map_err(|e| std::io::Error::other(e.to_string()))?;
    part.checkpoint(policy.retain)
        .map_err(|e| std::io::Error::other(e.to_string()))?;
    let mut st = lane
        .checkpoint
        .lock()
        .map_err(|e| std::io::Error::other(e.to_string()))?;
    st.commits_since = 0;
    st.last_at = std::time::Instant::now();
    Ok(())
}
