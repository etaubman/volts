//! Pure sequential oracle: maps, filters, snapshot/resume, idempotency.

mod analytics;
mod apply;
mod filter;
mod filter_expr;
mod gates;
mod inspector;
mod oracle;
mod record;
mod snapshot;
mod store;
mod trace;
mod volatile_log;

pub use analytics::{section12_fixture, window_stats, EventType, MarketEvent, WindowStats};
pub use apply::apply_mutations;
pub use filter::{order_row_json, Filter, FilterError};
pub use filter_expr::{eval_expr, parse_expr, Expr, ParseError};
pub use gates::{
    verify_v04, verify_v05, verify_v06, verify_v07, verify_v08, verify_v09, verify_v10, verify_v11,
    verify_v12,
};
pub use inspector::InspectorRing;
pub use oracle::{
    apply_mutation_to_store, transitions_for_mutation, AppliedTransition, MaterializedRow,
    OracleState, PartitionOracle, RemovalReason, ReplayResult, SnapshotResult,
};
pub use record::{checked_add_i64, OrderRow, StateMutation};
pub use snapshot::{SnapshotHandoff, SnapshotReplayer};
pub use store::{digest_state, EventKind, EventRecord, OwnerStore};
pub use trace::run_hand_worked_f0_trace;
pub use volatile_log::{AppliedCursor, RetainedEntry, VolatilePartitionLog};
