//! SQLite inbox with a single fenced writer per route shard.

mod error;
mod schema;
mod store;

pub use error::StoreError;
pub use store::{AdmitRequest, CrashPoint, LegSpec, SettleLeg, Store, StoreOptions};
