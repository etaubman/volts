//! In-memory Raft model used by the Volts cluster simulations (ADR 0005).
//!
//! A driver calls [`RaftNode::tick`], routes the requested messages, and
//! feeds responses back into the node. Log indices name proposals. Only
//! entries through `commit_index` are eligible for application, and
//! `last_applied` tracks how far the model has actually applied them.
//!
//! Vote responses carry voter IDs; candidates count distinct grants per
//! term. [`RaftPersistedState`] records `current_term` and `voted_for`
//! across restarts. The harness represents snapshot state with a digest.
//! Election timing, message transport and full persistence in a running
//! broker have separate implementations. Results here describe the simulated
//! state transitions and their configured fault schedules.

mod log;
mod node;
mod persist;
mod quorum_commit;
mod types;

pub use log::RaftLog;
pub use node::{NodeAction, RaftNode, RaftRole};
pub use persist::FileVoteStore;
pub use types::{
    AppendEntries, AppendEntriesResponse, ClientRedirect, ClientWrite, Command, LogEntry, NodeId,
    RaftPersistedState, RequestVote, RequestVoteResponse, Term,
};
