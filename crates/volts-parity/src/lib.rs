//! R5 comparative parity: differential harness (C02), decision (C03), perf lab (C04), stats (C05).

pub mod adapter;
pub mod coverage;
pub mod decision;
pub mod differential;
pub mod perf_lab;
pub mod scenarios;
pub mod stats;
pub mod x15;

pub use adapter::{
    AdapterAttach, ExternalReferenceAdapter, ParityAdapter, ReferenceOracleAdapter, VoltsAdapter,
};
pub use coverage::{load_coverage_matrix, CoverageMatrix, MATRIX_PATH};
pub use decision::{generate_parity_decision, ParityDecision};
pub use differential::{run_differential_suite, DifferentialReport};
pub use perf_lab::{run_perf_lab, PerfLabReport};
pub use stats::{validate_claims, ClaimRequest, ClaimValidationReport};

pub fn verify_c01() -> anyhow::Result<()> {
    coverage::verify_c01()
}

pub fn verify_c02() -> anyhow::Result<()> {
    differential::verify_c02()
}

pub fn verify_c03() -> anyhow::Result<()> {
    decision::verify_c03()
}

pub fn verify_c04() -> anyhow::Result<()> {
    perf_lab::verify_c04()
}

pub fn verify_c05() -> anyhow::Result<()> {
    stats::verify_c05()
}

pub fn verify_x15() -> anyhow::Result<()> {
    x15::verify_x15()
}
