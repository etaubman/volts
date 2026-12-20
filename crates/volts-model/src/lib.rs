//! Pure sequential oracle: maps, filters, snapshot/resume, idempotency.

mod filter;
mod oracle;
mod record;
mod trace;

pub use filter::{Filter, FilterError};
pub use oracle::{
    apply_mutation_to_store, transitions_for_mutation, AppliedTransition, MaterializedRow,
    OracleState, PartitionOracle, RemovalReason, ReplayResult, SnapshotResult,
};
pub use record::{OrderRow, StateMutation};
pub use trace::run_hand_worked_f0_trace;
