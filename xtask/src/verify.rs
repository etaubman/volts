use anyhow::{bail, Context, Result};
use volts_model::{
    run_hand_worked_f0_trace, verify_v04, verify_v05, verify_v06, verify_v07, verify_v13,
    verify_v14,
};
use volts_sim::{canonical_logical_digest, generate_logical_records, golden_rows, SynthConfig};

/// Dispatch an exact gate ID. Keep unknown IDs on the error path so a typo
/// in a workflow cannot produce a successful run without executing a check.
pub fn run(id: &str) -> Result<()> {
    if let Some(rest) = id.strip_prefix('X') {
        if rest.len() == 2 && rest.chars().all(|c| c.is_ascii_digit()) {
            return crate::x_cases::run(id);
        }
    }
    match id {
        "V01" => crate::v01::verify_v01(),
        "V02" => verify_v02(),
        "V03" => {
            let status = std::process::Command::new("cargo")
                .args([
                    "test",
                    "-p",
                    "volts-broker",
                    "v03",
                    "--release",
                    "--",
                    "--nocapture",
                ])
                .status()
                .context("cargo test v03_verify")?;
            if !status.success() {
                bail!("V03 FAIL (see test output)");
            }
            println!("V03 PASS");
            Ok(())
        }
        "V04" => verify_v04(),
        "V05" => verify_v05(),
        "V06" => verify_v06(),
        "V07" => verify_v07(),
        "V13" => verify_v13(),
        "V14" => verify_v14(),
        "V15" | "V16" | "P04" | "B01" | "B02" | "B03" | "B04" | "B05" | "B06" | "B07" | "B08" => {
            crate::f5_gates::verify_gate(id)
        }
        "V17" | "V18" | "V19" | "P05" => crate::f6_gates::verify_gate(id),
        "V20" | "P06" => crate::f8_gates::verify_gate(id),
        "V21" | "V22" | "U06" => crate::f9_gates::verify_gate(id),
        "V23" => crate::f10_gates::verify_gate(id),
        "V24" | "P07" => crate::f11_gates::verify_gate(id),
        "C01" | "C02" | "C03" | "C04" | "C05" | "C06" | "C07" => crate::c_gates::verify_gate(id),
        "G01" | "G02" | "G03" | "G04" | "G05" | "G06" => crate::c_gates::verify_g_gate(id),
        "U08" => crate::c_gates::verify_u08(),
        "V08" | "V09" | "V10" | "V11" | "V12" | "P01" | "P02" | "P03" | "U01" | "U02" | "U03"
        | "U04" | "U05" => crate::r1_gates::verify_gate(id),
        "R6_E2E" => crate::r6_gates::verify_r6_e2e(),
        "R6_TAIL" => crate::r6_gates::verify_r6_tail(),
        "R6_CHAOS" => crate::r6_gates::verify_r6_chaos(),
        "R6_SOAK" => crate::r6_gates::verify_r6_soak(),
        "R6_SDK" => crate::r6_gates::verify_r6_sdk(),
        "DESKTOP_ACCEPT" => crate::r6_gates::verify_desktop_accept(),
        "W9_HOTPATH" => crate::wave9_gates::verify_wave9_hotpath(),
        "W10_TURNKEY" => crate::wave10_gates::verify_wave10_turnkey(),
        other => {
            bail!(
                "verification {other} is not implemented; supported: V01–V24, P01–P07, B01–B08, U01–U08, C01–C07, G01–G06, R6_E2E, R6_TAIL, R6_CHAOS, R6_SOAK, R6_SDK, W9_HOTPATH, W10_TURNKEY, X01–X15 (fail-closed)"
            )
        }
    }
}

fn verify_v02() -> Result<()> {
    let cfg_a = SynthConfig {
        seed: 42,
        ..Default::default()
    };
    let cfg_b = SynthConfig {
        seed: 42,
        ..Default::default()
    };
    let cfg_c = SynthConfig {
        seed: 43,
        ..Default::default()
    };

    let run_a = generate_logical_records(&cfg_a, 1_000_000);
    let run_b = generate_logical_records(&cfg_b, 1_000_000);
    let run_c = generate_logical_records(&cfg_c, 1_000_000);

    let digest_a = canonical_logical_digest(&run_a);
    let digest_b = canonical_logical_digest(&run_b);
    let digest_c = canonical_logical_digest(&run_c);

    if digest_a != digest_b {
        bail!("V02 FAIL: identical seeds produced different digests");
    }
    if digest_a == digest_c {
        bail!("V02 FAIL: different seeds produced identical digests");
    }

    for (i, rec) in run_a.iter().enumerate() {
        if rec.seq != (i as u64) + 1 {
            bail!("V02 FAIL: non-contiguous seq at index {i}");
        }
    }

    let golden_a = golden_rows(&run_a, 100);
    let golden_b = golden_rows(&run_b, 100);
    if golden_a != golden_b {
        bail!("V02 FAIL: golden rows differ for same seed");
    }

    let _hw = run_hand_worked_f0_trace();

    println!("V02 PASS");
    println!("digest_seed_42={digest_a}");
    println!("digest_seed_43={digest_c}");
    Ok(())
}
