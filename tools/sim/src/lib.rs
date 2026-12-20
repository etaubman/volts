//! Deterministic synthetic generator: one state topic and one stream.

mod generator;

pub use generator::{
    canonical_logical_digest, generate_logical_records, golden_rows, LogicalRecord, SynthConfig,
};
