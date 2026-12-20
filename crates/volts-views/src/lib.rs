//! Incremental views, joins and bounded SQL (F8).

mod aggregate;
mod gates;
mod join;
mod live_view;
mod record;
mod sql;

pub use aggregate::{scan_aggregate, GroupedView};
pub use gates::{verify_p06, verify_v20};
pub use join::{scan_join, JoinEngine};
pub use live_view::LiveViewStack;
pub use record::{GroupAgg, GroupKey, JoinedOrder, SecurityRef, TradeOrder};
pub use sql::{
    execute, explain, parse_sql, QueryBudget, SnapshotReader, SqlExplain, SqlRow, SqlStmt,
};
