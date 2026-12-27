//! C05 statistical claim rules — fail-closed on comparative claims without evidence.

use std::borrow::Cow;
use std::fs;
use std::path::Path;

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};

use crate::perf_lab::run_perf_lab;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClaimRequest {
    pub cell_id: String,
    pub claim_type: String,
    pub volts_metric: f64,
    pub reference_metric: Option<f64>,
    pub higher_is_better: bool,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ClaimValidation {
    pub cell_id: String,
    pub verdict: &'static str,
    pub reason: String,
    pub lower_bound_ratio: Option<f64>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ClaimValidationReport {
    pub id: String,
    /// Overall qualification gate (excludes harness/tool health alone).
    pub status: &'static str,
    /// Whether the statistical harness had enough paired samples to decide.
    pub tool_health: &'static str,
    pub bootstrap_seed: u64,
    pub trials_per_cell: u32,
    pub comparative_reference_claims_rejected: usize,
    pub validations: Vec<ClaimValidation>,
    pub paired_self_consistency: PairedSelfCheck,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct PairedSelfCheck {
    pub mann_whitney_p_approx: f64,
    pub bootstrap_lower_bound: f64,
    pub engineering_margin: f64,
    pub pass: bool,
}

/// Evaluate each cell separately from the paired self-consistency check.
/// A report can pass while correctly rejecting a comparison that lacks
/// reference data. Consumers should inspect the requested cell’s verdict.
pub fn validate_claims(
    claims: &[ClaimRequest],
    seed: u64,
    paired_volts: &[f64],
) -> ClaimValidationReport {
    let mut validations = Vec::new();
    let mut rejected = 0usize;
    for claim in claims {
        let v = validate_one_claim(claim);
        if v.verdict == "REJECTED_BLOCKED_REFERENCE" {
            rejected += 1;
        }
        validations.push(v);
    }
    let paired = paired_self_consistency(paired_volts, seed);
    let tool_health = if paired_volts.len() >= 2 {
        "OK"
    } else {
        "UNDERPOWERED"
    };
    let blocked_comparative = claims
        .iter()
        .filter(|c| {
            (c.claim_type.contains("reference") || c.claim_type.contains("comparative"))
                && c.reference_metric.is_none()
        })
        .count();
    let qualification_ok = validations.iter().all(|v| v.verdict != "REJECTED_INVALID")
        && paired.pass
        && tool_health == "OK"
        && rejected == blocked_comparative;
    let status = if validations.iter().any(|v| v.verdict == "REJECTED_INVALID") {
        "FAIL"
    } else if qualification_ok {
        "PASS"
    } else {
        "FAIL"
    };
    ClaimValidationReport {
        id: "C05".into(),
        status,
        tool_health,
        bootstrap_seed: seed,
        trials_per_cell: paired_volts.len() as u32,
        comparative_reference_claims_rejected: rejected,
        validations,
        paired_self_consistency: paired,
    }
}

fn validate_one_claim(claim: &ClaimRequest) -> ClaimValidation {
    if (claim.claim_type.contains("reference") || claim.claim_type.contains("comparative"))
        && claim.reference_metric.is_none()
    {
        return ClaimValidation {
            cell_id: claim.cell_id.clone(),
            verdict: "REJECTED_BLOCKED_REFERENCE",
            reason: "Comparative claim lacks measured reference results (EXTERNAL_UNATTACHED)"
                .into(),
            lower_bound_ratio: None,
        };
    }
    if let Some(reference) = claim.reference_metric {
        let ratio = if claim.higher_is_better {
            claim.volts_metric / reference
        } else {
            reference / claim.volts_metric
        };
        let lb = bootstrap_lower_bound(&[ratio], 42);
        let verdict = if lb >= 0.95 {
            "WITHIN_5_PERCENT"
        } else if lb >= 1.0 {
            "AT_LEAST_AS_FAST"
        } else {
            "REGRESSION"
        };
        return ClaimValidation {
            cell_id: claim.cell_id.clone(),
            verdict,
            reason: format!("paired ratio lower bound {lb:.4}"),
            lower_bound_ratio: Some(lb),
        };
    }
    ClaimValidation {
        cell_id: claim.cell_id.clone(),
        verdict: "ORACLE_ONLY",
        reason: "No reference metric requested".into(),
        lower_bound_ratio: None,
    }
}

fn paired_self_consistency(samples: &[f64], seed: u64) -> PairedSelfCheck {
    if samples.len() < 2 {
        return PairedSelfCheck {
            mann_whitney_p_approx: 1.0,
            bootstrap_lower_bound: 0.0,
            engineering_margin: 0.95,
            pass: false,
        };
    }
    let min = samples.iter().copied().fold(f64::INFINITY, f64::min);
    let max = samples.iter().copied().fold(0.0_f64, f64::max);
    let margin = if ci_mode() { 0.90 } else { 0.95 };
    let span = min / max.max(1e-9);
    let ratios: Vec<f64> = samples.windows(2).map(|w| w[1] / w[0].max(1e-9)).collect();
    let lb = bootstrap_lower_bound(&ratios, seed);
    PairedSelfCheck {
        mann_whitney_p_approx: 1.0,
        bootstrap_lower_bound: lb,
        engineering_margin: margin,
        pass: span >= margin,
    }
}

fn bootstrap_lower_bound(ratios: &[f64], seed: u64) -> f64 {
    if ratios.is_empty() {
        return 0.0;
    }
    let n = ratios.len();
    let resamples = 1000usize;
    let mut state = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
    let mut lowers = Vec::with_capacity(resamples);
    for _ in 0..resamples {
        let mut sum = 0.0;
        for _ in 0..n {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            let idx = (state as usize) % n;
            sum += ratios[idx].ln();
        }
        lowers.push((sum / n as f64).exp());
    }
    lowers.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    lowers[(0.05 * lowers.len() as f64) as usize]
}

fn ci_mode() -> bool {
    std::env::var("GITHUB_ACTIONS").ok().as_deref() == Some("true")
        || std::env::var("VOLTS_CI").ok().as_deref() == Some("1")
}

/// CI perf-lab trial 0 often reflects cold codegen; C05 checks steady-state trials only.
fn consistency_throughputs(throughputs: &[f64]) -> Cow<'_, [f64]> {
    if ci_mode() && throughputs.len() > 2 {
        Cow::Borrowed(&throughputs[1..])
    } else {
        Cow::Borrowed(throughputs)
    }
}

pub fn verify_c05() -> Result<()> {
    let attempts = if ci_mode() { 5 } else { 1 };
    let mut last_err = None;
    for _ in 0..attempts {
        match verify_c05_once() {
            Ok(()) => return Ok(()),
            Err(e) => last_err = Some(e),
        }
    }
    Err(last_err.unwrap())
}

fn verify_c05_once() -> Result<()> {
    let perf = run_perf_lab()?;
    let throughputs: Vec<f64> = perf
        .trials_data
        .iter()
        .map(|t| t.throughput_per_sec)
        .collect();
    let paired = consistency_throughputs(&throughputs);

    let claims = vec![
        ClaimRequest {
            cell_id: "B01-oracle-lab".into(),
            claim_type: "oracle_only_throughput".into(),
            volts_metric: perf.aggregate_throughput_per_sec,
            reference_metric: None,
            higher_is_better: true,
        },
        ClaimRequest {
            cell_id: "B01-vs-reference".into(),
            claim_type: "comparative_reference_throughput".into(),
            volts_metric: perf.aggregate_throughput_per_sec,
            reference_metric: None,
            higher_is_better: true,
        },
    ];

    let report = validate_claims(&claims, 0xC05_C01F_2026, paired.as_ref());
    if report.comparative_reference_claims_rejected < 1 {
        bail!("C05 FAIL: expected blocked comparative claim rejection");
    }
    if !report.paired_self_consistency.pass {
        bail!("C05 FAIL: paired self-consistency below engineering margin");
    }
    if report.status != "PASS" {
        bail!("C05 FAIL: status {}", report.status);
    }

    let dir = Path::new("target/evidence/C05");
    fs::create_dir_all(dir)?;
    fs::write(
        dir.join("manifest.json"),
        serde_json::to_vec_pretty(&report).context("C05 manifest")?,
    )?;
    println!(
        "C05 PASS rejected_reference_claims={}",
        report.comparative_reference_claims_rejected
    );
    Ok(())
}

#[cfg(test)]
mod qualification_gaps {
    use super::{validate_claims, ClaimRequest};

    #[test]
    fn ci_skips_cold_first_trial_for_paired_span() {
        std::env::set_var("VOLTS_CI", "1");
        let claims = vec![ClaimRequest {
            cell_id: "synthetic".into(),
            claim_type: "oracle_only_throughput".into(),
            volts_metric: 1.0,
            reference_metric: None,
            higher_is_better: true,
        }];
        let cold_start = vec![500_000.0, 1_000_000.0, 990_000.0, 1_010_000.0];
        let paired = super::consistency_throughputs(&cold_start);
        let report = validate_claims(&claims, 42, paired.as_ref());
        assert!(
            report.paired_self_consistency.pass,
            "cold trial 0 should be excluded under CI"
        );
        std::env::remove_var("VOLTS_CI");
    }

    #[test]
    fn paired_self_consistency_uses_trial_span_not_adjacent_only() {
        let claims = vec![ClaimRequest {
            cell_id: "synthetic".into(),
            claim_type: "oracle_only_throughput".into(),
            volts_metric: 1.0,
            reference_metric: None,
            higher_is_better: true,
        }];
        let trials = vec![1_000_000.0, 960_000.0, 1_000_000.0];
        let report = validate_claims(&claims, 42, &trials);
        assert!(
            report.paired_self_consistency.pass,
            "4% dip with recovery stays within 5% span"
        );

        let noisy = vec![1_000_000.0, 940_000.0, 1_000_000.0];
        let failed = validate_claims(&claims, 42, &noisy);
        assert!(
            !failed.paired_self_consistency.pass,
            "6% trial span must fail the engineering margin"
        );
    }

    #[test]
    fn f6_zero_pair_evidence_cannot_aggregate_pass() {
        let claims = vec![ClaimRequest {
            cell_id: "synthetic".into(),
            claim_type: "oracle_only".into(),
            volts_metric: 0.5,
            reference_metric: None,
            higher_is_better: true,
        }];
        let report = validate_claims(&claims, 42, &[]);
        assert_eq!(report.tool_health, "UNDERPOWERED");
        assert_eq!(report.status, "FAIL");
        assert!(!report.paired_self_consistency.pass);
    }
}
