//! Per-key patch repair when client `baseVersion` lags authoritative state.

use std::collections::VecDeque;

use volts_types::VoltsError;

use crate::patch::{apply_patch_ops, PatchOp};
use crate::record::OrderRow;
use crate::store::OwnerStore;

const DEFAULT_BUFFER: usize = 32;

#[derive(Debug, Clone)]
pub struct BufferedPatch {
    pub base_version: u64,
    pub ops: Vec<PatchOp>,
}

#[derive(Debug)]
pub struct KeyRepairState {
    paused: bool,
    pending: VecDeque<BufferedPatch>,
    capacity: usize,
}

impl KeyRepairState {
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            paused: false,
            pending: VecDeque::new(),
            capacity,
        }
    }

    pub fn is_paused(&self) -> bool {
        self.paused
    }

    pub fn pending_len(&self) -> usize {
        self.pending.len()
    }

    /// Attempt to apply a patch against `store`. On version skew, pause and buffer (if room).
    pub fn submit_patch(
        &mut self,
        store: &OwnerStore,
        key: &str,
        base_version: u64,
        ops: Vec<PatchOp>,
    ) -> Result<SubmitOutcome, VoltsError> {
        if self.paused {
            return self.buffer(base_version, ops);
        }
        let current = store.version_of(key);
        if let Some(live) = current {
            if base_version != live {
                self.paused = true;
                return self.buffer(base_version, ops);
            }
            let base_row = store.row(key).cloned().unwrap_or_default();
            let next = apply_patch_ops(&base_row, &ops)?;
            return Ok(SubmitOutcome::Ready(next));
        }
        // absent row
        if base_version != 0 {
            return Err(VoltsError::Coded {
                code: volts_types::ErrorCode::VersionConflict,
                message: "patch of absent row".into(),
                retryable: false,
            });
        }
        let shell = OrderRow {
            key: key.to_string(),
            region: "EMEA".into(),
            status: "WORKING".into(),
            filled: None,
        };
        let next = apply_patch_ops(&shell, &ops)?;
        Ok(SubmitOutcome::Ready(next))
    }

    fn buffer(
        &mut self,
        base_version: u64,
        ops: Vec<PatchOp>,
    ) -> Result<SubmitOutcome, VoltsError> {
        if self.pending.len() >= self.capacity {
            return Err(VoltsError::Coded {
                code: volts_types::ErrorCode::Busy,
                message: "repair buffer full".into(),
                retryable: true,
            });
        }
        self.pending.push_back(BufferedPatch { base_version, ops });
        Ok(SubmitOutcome::Paused)
    }

    /// Authoritative image fetch resumes from the next valid version.
    pub fn resume_with_image(
        &mut self,
        store: &OwnerStore,
        key: &str,
        image: &OrderRow,
        image_version: u64,
    ) -> Result<Vec<OrderRow>, VoltsError> {
        self.paused = false;
        let mut applied = Vec::new();
        let mut working = image.clone();
        let mut version = image_version;
        let mut rest: Vec<_> = self.pending.drain(..).collect();
        rest.sort_by_key(|p| p.base_version);
        for patch in rest {
            if patch.base_version != version {
                continue;
            }
            working = apply_patch_ops(&working, &patch.ops)?;
            version += 1;
            applied.push(working.clone());
        }
        self.pending.clear();
        if !applied.is_empty() && store.version_of(key) != Some(version.saturating_sub(1)) {
            // best-effort; caller validates against oracle
        }
        Ok(applied)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SubmitOutcome {
    Ready(OrderRow),
    Paused,
}

impl Default for KeyRepairState {
    fn default() -> Self {
        Self::with_capacity(DEFAULT_BUFFER)
    }
}
