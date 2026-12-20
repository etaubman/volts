use anyhow::{bail, Context, Result};
use volts_model::run_hand_worked_f0_trace;
use volts_sim::{canonical_logical_digest, generate_logical_records, golden_rows, SynthConfig};

pub fn run(id: &str) -> Result<()> {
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
        other => {
            bail!("verification {other} is not implemented; supported: V01, V02, V03")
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

    // Hand-worked trace oracle sanity (F0 acceptance).
    let _hw = run_hand_worked_f0_trace();

    println!("V02 PASS");
    println!("digest_seed_42={digest_a}");
    println!("digest_seed_43={digest_c}");
    Ok(())
}
