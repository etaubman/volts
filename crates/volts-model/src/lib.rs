//! Sequential model of keyed state and subscriber-visible changes.
//!
//! [`OwnerStore`] holds the latest row and version per key. A write advances
//! the partition offset once, even if the row matches several subscribers.
//! [`PartitionOracle`] describes what one filtered subscriber should observe.
//! Use it to compare a delivery trace with a deterministic execution.
//!
//! # Following one order
//!
//! The second write takes the order out of the working set. It remains in
//! the underlying store, so a reader with a different filter can still see it.
//!
//! ```
//! use volts_model::{AppliedTransition, Filter, OrderRow, PartitionOracle,
//!                   RemovalReason, StateMutation};
//!
//! let working = Filter::parse("/status = 'WORKING'").unwrap();
//! let mut partition = PartitionOracle::new(working);
//! let order = |status: &str| StateMutation::Replace(OrderRow {
//!     key: "P-1048".into(),
//!     region: "EMEA".into(),
//!     status: status.into(),
//!     filled: None,
//! });
//! partition.commit(1, order("WORKING")).unwrap();
//! let changes = partition.commit(2, order("FILLED")).unwrap();
//! assert!(matches!(changes.as_slice(), [
//!     AppliedTransition::Remove { reason: RemovalReason::FilterExit, .. }
//! ]));
//! assert!(partition.materialized_visible().is_empty());
//! assert_eq!(partition.state().row("P-1048").unwrap().status, "FILLED");
//! ```
//!
//! To exercise a reader that starts during a write stream, use
//! [`SnapshotHandoff`] to capture a cut and buffer later transitions. For
//! recovery from an existing cursor, use [`VolatilePartitionLog::replay_after`].

mod analytics;
mod apply;
mod bench;
mod chunked;
mod compiled;
mod conflate;
mod equality_index;
mod filter;
mod filter_cache;
mod filter_expr;
mod gaps_perf;
mod gates;
mod inspector;
mod key_store;
mod like;
mod memory_profile;
mod oracle;
mod ordering;
mod partition;
mod patch;
mod prepared_doc;
mod primary_table;
mod query;
mod record;
mod repair;
mod snapshot;
mod store;
#[cfg(test)]
mod t01_parity;
#[cfg(test)]
mod t03_parity;
#[cfg(test)]
mod t05_parity;
mod trace;
mod typed_slots;
mod value;
mod volatile_log;

pub use analytics::{section12_fixture, window_stats, EventType, MarketEvent, WindowStats};
pub use apply::apply_mutations;
pub use bench::{filter_eval_bench, run_bench};
pub use chunked::ChunkedDeque;
pub use compiled::{verify_x04, CompiledFilter, CompiledPlan};
pub use conflate::{ConflationEngine, DeliveryMode, VirtualClock};
pub use equality_index::EqualityFieldIndex;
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
pub use key_store::{RowDirectory, RowHandle};
pub use memory_profile::{VoltsMemoryProfile, DEFAULT_SNAPSHOT_CATCHUP_BYTES};
pub use oracle::{
    apply_mutation_to_store, transitions_for_mutation, AppliedTransition, MaterializedRow,
    OracleState, PartitionOracle, RemovalReason, ReplayResult, SnapshotResult,
};
pub use ordering::{verify_x14, StrongGroupSequencer};
pub use partition::PartitionScheduler;
pub use patch::{apply_patch_ops, PatchOp, RecordPatch};
pub use prepared_doc::{
    encode_compact_json, encode_compact_object, encode_reference, is_flat_json_object,
    PreparedDocument,
};
pub use primary_table::PrimaryTable;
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
pub use typed_slots::{
    equality_string, ingest_flat_object, DocStorage, DocumentTable, FieldLayout, ShapeRegistry,
    SlotValue, StoredRowDoc, TypedSlotConfig, TypedSlots,
};
pub use volatile_log::{AppliedCursor, RetainedEntry, VolatilePartitionLog};
