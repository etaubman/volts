//! X15 release qualification accounting (oracle-only batch; reference broker comparative blocked).

use anyhow::{bail, Result};

use crate::coverage::load_coverage_matrix;
use crate::qualification::verify_qualification_ledger;
use crate::stats::{validate_claims, ClaimRequest};

pub fn verify_x15() -> Result<()> {
    let matrix = load_coverage_matrix()?;
    if matrix.reference.attach_status != "EXTERNAL_UNATTACHED" {
        bail!(
            "X15 FAIL: unexpected reference broker attach {}",
            matrix.reference.attach_status
        );
    }
    for gate in ["C01", "C02", "C03", "C04", "C05", "C06"] {
        let manifest = std::path::Path::new("target/evidence")
            .join(gate)
            .join("manifest.json");
        if !manifest.exists() {
            bail!("X15 FAIL: missing evidence {manifest:?}; run verify --id {gate}");
        }
    }
    let blocked = validate_claims(
        &[ClaimRequest {
            cell_id: "x15-blocked".into(),
            claim_type: "comparative_reference_marketing".into(),
            volts_metric: 1.0,
            reference_metric: None,
            higher_is_better: true,
        }],
        0x0015_1520_2026,
        &[1.0, 1.0, 1.0],
    );
    if blocked.comparative_reference_claims_rejected != 1 {
        bail!("X15 FAIL: fail-closed reference broker claim rule not enforced");
    }
    verify_qualification_ledger()?;
    println!("X15 PASS qualification accounting (oracle-verified; reference broker comparative blocked)");
    Ok(())
}
