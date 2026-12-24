//! Incremental views, joins and bounded SQL (F8).

mod aggregate;
mod gaps;
mod gates;
mod image;
mod join;
mod live_view;
mod record;
mod sql;

pub use aggregate::{scan_aggregate, GroupedView};
pub use gaps::{verify_g01, verify_g02, verify_g03, DerivedStreamJournal, MultiSourceSession};
pub use gates::{verify_p06, verify_v20};
pub use image::{view_checksum, GroupImage};
pub use join::{scan_join, JoinEngine};
pub use live_view::{LiveViewStack, ViewChanges, DEFAULT_TOMBSTONE_CAP};
pub use record::{GroupAgg, GroupKey, JoinedOrder, SecurityRef, TradeOrder};
pub use sql::{
    execute, explain, parse_sql, QueryBudget, SnapshotReader, SqlExplain, SqlRow, SqlStmt,
};
