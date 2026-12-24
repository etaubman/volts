//! G01–G06 gap verification gates (oracle-backed; external comparisons require a reference broker).

use std::fs;
use std::path::Path;

use anyhow::Result;
use serde_json::Value;

pub fn verify_g01() -> Result<()> {
    let body = volts_views::verify_g01()?;
    write_manifest("G01", &body)?;
    println!("G01 PASS");
    Ok(())
}

pub fn verify_g02() -> Result<()> {
    let body = volts_views::verify_g02()?;
    write_manifest("G02", &body)?;
    println!("G02 PASS");
    Ok(())
}

pub fn verify_g03() -> Result<()> {
    let body = volts_views::verify_g03()?;
    write_manifest("G03", &body)?;
    println!("G03 PASS");
    Ok(())
}

pub fn verify_g04() -> Result<()> {
    let body = volts_model::verify_g04()?;
    write_manifest("G04", &body)?;
    println!("G04 PASS");
    Ok(())
}

pub fn verify_g05() -> Result<()> {
    let body = volts_model::verify_g05()?;
    write_manifest("G05", &body)?;
    println!("G05 PASS");
    Ok(())
}

pub fn verify_g06() -> Result<()> {
    let body = volts_model::verify_g06()?;
    write_manifest("G06", &body)?;
    println!("G06 PASS");
    Ok(())
}

pub fn verify_c06() -> Result<()> {
    verify_g01()?;
    verify_g02()?;
    verify_g03()?;
    verify_g04()?;
    verify_g05()?;
    verify_g06()?;
    let dir = Path::new("target/evidence/C06");
    fs::create_dir_all(dir)?;
    fs::write(
        dir.join("manifest.json"),
        serde_json::to_vec_pretty(&serde_json::json!({
            "id": "C06",
            "status": "PASS",
            "gaps": ["G01", "G02", "G03", "G04", "G05", "G06"],
        }))?,
    )?;
    println!("C06 PASS");
    Ok(())
}

fn write_manifest(id: &str, body: &Value) -> Result<()> {
    let dir = Path::new("target/evidence").join(id);
    fs::create_dir_all(&dir)?;
    fs::write(dir.join("manifest.json"), serde_json::to_vec_pretty(body)?)?;
    Ok(())
}
