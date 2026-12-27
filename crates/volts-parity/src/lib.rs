//! Compare deterministic scenario observations and record gaps in evidence.
//!
//! [`run_differential_suite`] compares locally generated traces. The external
//! adapter records whether an endpoint was configured. An external runner
//! still has to produce the measurements needed for comparative claims.
//! Inspect the individual verdicts in [`ClaimValidationReport`] before
//! quoting a result.

pub mod adapter;
pub mod c07;
pub mod coverage;
pub mod decision;
pub mod differential;
pub mod g_gates;
pub mod manifest;
pub mod perf_lab;
pub mod qualification;
pub mod scenarios;
pub mod stats;
pub mod u08;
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

pub fn verify_c06() -> anyhow::Result<()> {
    g_gates::verify_c06()
}

pub fn verify_g01() -> anyhow::Result<()> {
    g_gates::verify_g01()
}

pub fn verify_g02() -> anyhow::Result<()> {
    g_gates::verify_g02()
}

pub fn verify_g03() -> anyhow::Result<()> {
    g_gates::verify_g03()
}

pub fn verify_g04() -> anyhow::Result<()> {
    g_gates::verify_g04()
}

pub fn verify_g05() -> anyhow::Result<()> {
    g_gates::verify_g05()
}

pub fn verify_g06() -> anyhow::Result<()> {
    g_gates::verify_g06()
}

pub fn verify_c07() -> anyhow::Result<()> {
    c07::verify_c07()
}

pub fn verify_u08() -> anyhow::Result<()> {
    u08::verify_u08()
}

pub fn write_r5_evidence() -> anyhow::Result<()> {
    c07::write_r5_evidence()
}

pub fn verify_x15() -> anyhow::Result<()> {
    x15::verify_x15()
}

pub fn ci_r5_batch_complete() -> anyhow::Result<bool> {
    c07::ci_r5_batch_complete()
}
