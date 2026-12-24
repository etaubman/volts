//! Reversible chaos drill: brief generation bump simulates pause; resume re-seeds full SOW.

use serde::Serialize;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ChaosDrillPhase {
    Pause,
    Resume,
}

impl ChaosDrillPhase {
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_lowercase().as_str() {
            "pause" | "pause_stream" => Some(Self::Pause),
            "resume" | "resume_stream" => Some(Self::Resume),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ChaosDrillReport {
    pub phase: ChaosDrillPhase,
    pub detail: String,
}

#[derive(Debug, Default)]
pub struct ChaosDrillState {
    paused: std::sync::atomic::AtomicBool,
}

impl ChaosDrillState {
    pub fn phase(&self) -> ChaosDrillPhase {
        if self.paused.load(std::sync::atomic::Ordering::Relaxed) {
            ChaosDrillPhase::Pause
        } else {
            ChaosDrillPhase::Resume
        }
    }

    pub async fn apply(&self, phase: ChaosDrillPhase) -> ChaosDrillReport {
        match phase {
            ChaosDrillPhase::Pause => {
                self.paused
                    .store(true, std::sync::atomic::Ordering::Relaxed);
                ChaosDrillReport {
                    phase,
                    detail: "SOW generation bumped; subscribers must resync on reconnect".into(),
                }
            }
            ChaosDrillPhase::Resume => {
                self.paused
                    .store(false, std::sync::atomic::Ordering::Relaxed);
                ChaosDrillReport {
                    phase,
                    detail: "Canonical showcase snapshot restored".into(),
                }
            }
        }
    }
}
