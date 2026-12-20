//! Deterministic synthetic generator: one state topic and one stream.

mod generator;
mod mutations;
pub mod stream;

pub use generator::{
    canonical_logical_digest, generate_logical_records, golden_rows, LogicalRecord, SynthConfig,
};
pub use mutations::{generate_state_mutation_at, generate_state_mutations};
