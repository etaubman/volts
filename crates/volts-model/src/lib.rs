//! Pure sequential oracle: maps, filters, snapshot/resume, idempotency.

mod analytics;
mod apply;
mod bench;
mod chunked;
mod compiled;
mod conflate;
mod filter;
mod filter_expr;
mod gaps_perf;
mod gates;
mod inspector;
mod like;
mod memory_profile;
mod oracle;
mod ordering;
mod partition;
mod patch;
mod query;
mod record;
mod repair;
mod snapshot;
mod store;
mod trace;
mod value;
mod volatile_log;

pub use analytics::{section12_fixture, window_stats, EventType, MarketEvent, WindowStats};
pub use apply::apply_mutations;
pub use bench::{filter_eval_bench, run_bench};
pub use chunked::ChunkedDeque;
pub use compiled::{verify_x04, CompiledFilter, CompiledPlan};
pub use conflate::{ConflationEngine, DeliveryMode, VirtualClock};
pub use filter::{order_row_json, EqualityHint, Filter, FilterError, RowDoc};
pub use filter_expr::{
    eval_expr, eval_expr_src, json_field, parse_expr, ArithOp, CmpOp, Expr, FieldRef, FieldSource,
    Func, LikePattern, Literal, ParseError, ValueExpr,
};
pub use gaps_perf::{
    verify_g04, verify_g05, verify_g06, IndexedEvalStats, NestedDoc, SnapshotPool,
    SubscriptionIndex,
};
pub use gates::{
    verify_v04, verify_v05, verify_v06, verify_v07, verify_v08, verify_v09, verify_v10, verify_v11,
    verify_v12, verify_v13, verify_v14,
};
pub use inspector::InspectorRing;
pub use memory_profile::{VoltsMemoryProfile, DEFAULT_SNAPSHOT_CATCHUP_BYTES};
pub use oracle::{
    apply_mutation_to_store, transitions_for_mutation, AppliedTransition, MaterializedRow,
    OracleState, PartitionOracle, RemovalReason, ReplayResult, SnapshotResult,
};
pub use ordering::{verify_x14, StrongGroupSequencer};
pub use partition::PartitionScheduler;
pub use patch::{apply_patch_ops, PatchOp, RecordPatch};
pub use query::{
    verify_v05_indexed, verify_v16, verify_x05, ExplainPlan, IndexedStore, PlanFamily,
};
pub use record::{checked_add_i64, OrderRow, StateMutation};
pub use repair::{KeyRepairState, SubmitOutcome};
pub use snapshot::{SnapshotHandoff, SnapshotReplayer};
pub use store::{
    digest_state, transitions_for_mutation as owner_transitions_for_mutation, EventKind,
    EventRecord, OwnerStore, PreparedMutation,
};
pub use trace::{f0_mutations, run_hand_worked_f0_trace};
pub use volatile_log::{AppliedCursor, RetainedEntry, VolatilePartitionLog};
