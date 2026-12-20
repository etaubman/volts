//! Minimal deterministic Raft for Volts F10 (see ADR 0005).

mod log;
mod node;
mod types;

pub use log::RaftLog;
pub use node::{NodeAction, RaftNode, RaftRole};
pub use types::{
    AppendEntries, AppendEntriesResponse, ClientRedirect, ClientWrite, Command, LogEntry, NodeId,
    RequestVote, RequestVoteResponse, Term,
};
