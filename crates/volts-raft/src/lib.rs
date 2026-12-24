//! In-memory Raft model used by the Volts cluster simulations (ADR 0005).
//!
//! A driver calls [`RaftNode::tick`], routes the requested messages, and
//! feeds responses back into the node. Log indices name proposals. Only
//! entries through `commit_index` are eligible for application, and
//! `last_applied` tracks how far the model has actually applied them.
//!
//! The harness uses a synthetic vote tally and represents snapshot state
//! with a digest. Election timing, message transport and persistence in a
//! running broker have separate implementations. Results here describe
//! the simulated state transitions and their configured fault schedules.

mod log;
mod node;
mod types;

pub use log::RaftLog;
pub use node::{NodeAction, RaftNode, RaftRole};
pub use types::{
    AppendEntries, AppendEntriesResponse, ClientRedirect, ClientWrite, Command, LogEntry, NodeId,
    RequestVote, RequestVoteResponse, Term,
};
