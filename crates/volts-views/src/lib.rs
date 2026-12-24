//! Derived rows over an order stream and a security reference stream.
//!
//! [`LiveViewStack`] updates a [`GroupedView`] and a [`JoinEngine`] together.
//! An order update touches a bounded set of output keys. A security update
//! can affect every order for that instrument, so callers can spread the
//! rejoin over several calls to [`LiveViewStack::fan_out_securities`].
//!
//! A reader that needs a consistent cut should use the published watermark.
//! The source watermark can advance before all dependent rows are current.
//! [`scan_aggregate`] and [`scan_join`] recompute the result from a snapshot
//! for comparison with the incremental state.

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
