use serde::{Deserialize, Serialize};

pub type NodeId = u32;
pub type Term = u64;

fn is_zero_u64(value: &u64) -> bool {
    *value == 0
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LogEntry {
    pub term: Term,
    pub index: u64,
    pub command: Command,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum Command {
    /// Replicated state-machine payload (opaque to raft).
    Apply {
        payload: Vec<u8>,
        #[serde(default, skip_serializing_if = "String::is_empty")]
        client_id: String,
        #[serde(default, skip_serializing_if = "is_zero_u64")]
        idempotency_key: u64,
    },
    /// Joint-config change marker.
    ConfigChange {
        old_voters: Vec<NodeId>,
        new_voters: Vec<NodeId>,
    },
    /// No-op for leader establishment.
    Noop,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestVote {
    pub term: Term,
    pub candidate_id: NodeId,
    pub last_log_index: u64,
    pub last_log_term: Term,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestVoteResponse {
    pub term: Term,
    pub vote_granted: bool,
    /// Responder identity. Candidates count grants per voter in this term only.
    pub voter_id: NodeId,
}

/// Durable election state restored after a node restart.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct RaftPersistedState {
    pub current_term: Term,
    pub voted_for: Option<NodeId>,
}

/// One replication probe. `prev_log_index` and `prev_log_term` identify
/// the prefix the follower must already have or install. An empty suffix
/// serves as a heartbeat. `leader_commit` can extend beyond this message.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppendEntries {
    pub term: Term,
    pub leader_id: NodeId,
    pub leader_epoch: u64,
    pub prev_log_index: u64,
    pub prev_log_term: Term,
    pub entries: Vec<LogEntry>,
    pub leader_commit: u64,
    pub snapshot_digest: Option<String>,
}

/// On success, `match_index` is the last index this request verified.
/// On failure the field is a hint and must never count toward a majority.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppendEntriesResponse {
    pub term: Term,
    pub success: bool,
    pub match_index: u64,
}

/// A proposal fenced by the client's last observed leadership. Keep the
/// payload stable across retries of the same client and idempotency key.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientWrite {
    pub client_id: String,
    pub idempotency_key: u64,
    pub payload: Vec<u8>,
    pub observed_term: Term,
    pub observed_leader_epoch: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum ClientRedirect {
    Ok {
        log_index: u64,
        term: Term,
    },
    NotLeader {
        leader_id: Option<NodeId>,
        term: Term,
        leader_epoch: u64,
    },
    StaleEpoch {
        current_term: Term,
        current_leader_epoch: u64,
    },
}
