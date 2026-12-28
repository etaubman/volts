//! Verification gate X11 — WASM extension isolation.

use std::path::Path;

use anyhow::{bail, Result};
use serde_json::json;

use crate::sandbox::{wat_module, SandboxConfig, SandboxError, TransformSandbox};

const VALID_TRANSFORM: &str = r#"
(module
  (func (export "transform") (param $x i32) (result i32)
    local.get $x
    i32.const 2
    i32.mul))
"#;

const INFINITE_LOOP: &str = r#"
(module
  (func (export "transform") (param $x i32) (result i32)
    (loop $l
      br $l)
    local.get $x))
"#;

const TRAP: &str = r#"
(module
  (func (export "transform") (param $x i32) (result i32)
    unreachable
    local.get $x))
"#;

const ALLOC_HOG: &str = r#"
(module
  (memory 4096)
  (func (export "transform") (param $x i32) (result i32)
    local.get $x))
"#;

const IMPORT_FS: &str = r#"
(module
  (import "env" "read" (func $read (param i32 i32) (result i32)))
  (func (export "transform") (param $x i32) (result i32)
    local.get $x))
"#;

fn write_evidence(body: serde_json::Value) -> Result<()> {
    let dir = Path::new("target/evidence/X11");
    std::fs::create_dir_all(dir)?;
    std::fs::write(dir.join("manifest.json"), serde_json::to_vec_pretty(&body)?)?;
    Ok(())
}

pub fn verify_x11() -> Result<()> {
    let cfg = SandboxConfig {
        max_memory_bytes: 256 * 1024,
        fuel: 50_000,
        ..SandboxConfig::default()
    };
    let sandbox = TransformSandbox::new(cfg)?;

    let valid = sandbox
        .run_transform(&wat_module(VALID_TRANSFORM), 21)
        .map_err(|e| anyhow::anyhow!("{e:?}"))?;
    if valid != 42 {
        bail!("X11 FAIL: valid transform expected 42 got {valid}");
    }

    match sandbox.run_transform(&wat_module(INFINITE_LOOP), 1) {
        Err(SandboxError::FuelExhausted)
        | Err(SandboxError::WallTimeout)
        | Err(SandboxError::Trap(_)) => {}
        other => bail!("X11 FAIL: infinite loop must fail closed, got {other:?}"),
    }

    if !matches!(
        sandbox.run_transform(&wat_module(TRAP), 1),
        Err(SandboxError::Trap(_))
    ) {
        bail!("X11 FAIL: trap must fail closed");
    }

    if sandbox.try_link(&wat_module(IMPORT_FS)).is_ok() {
        bail!("X11 FAIL: prohibited import must not link");
    }

    let alloc_cfg = SandboxConfig {
        max_memory_bytes: 128 * 1024,
        fuel: 10_000_000,
        ..SandboxConfig::default()
    };
    let alloc_box = TransformSandbox::new(alloc_cfg)?;
    match alloc_box.run_transform(&wat_module(ALLOC_HOG), 1) {
        Err(SandboxError::Trap(_))
        | Err(SandboxError::FuelExhausted)
        | Err(SandboxError::Link(_))
        | Err(SandboxError::Compile(_)) => {}
        other => bail!("X11 FAIL: alloc hog expected resource failure got {other:?}"),
    }

    let big_cfg = SandboxConfig {
        max_output_bytes: 4,
        ..SandboxConfig::default()
    };
    let big = TransformSandbox::new(big_cfg)?;
    if big.run_transform(&wat_module(VALID_TRANSFORM), 1_000_000)
        != Err(SandboxError::OutputTooLarge)
    {
        bail!("X11 FAIL: oversized output not rejected");
    }

    write_evidence(json!({
        "status": "PASS",
        "cases": ["valid", "infinite_loop", "trap", "import_denied", "alloc_hog", "output_cap"]
    }))?;
    println!("X11 PASS");
    Ok(())
}
