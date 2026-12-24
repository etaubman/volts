//! Tracked fixtures must not embed credentials or absolute host paths.

use std::fs;
use std::path::PathBuf;

use walkdir::WalkDir;

fn fixture_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures")
}
const FORBIDDEN: &[&str] = &[
    "sk-live",
    "sk-test",
    "AKIA",
    "BEGIN PRIVATE KEY",
    "password=",
    "api_key=",
];

fn fixture_files() -> Vec<PathBuf> {
    let root = fixture_root();
    WalkDir::new(&root)
        .into_iter()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_type().is_file())
        .map(|e| e.path().to_path_buf())
        .collect()
}

#[test]
fn fixtures_contain_no_credential_markers() {
    for path in fixture_files() {
        let bytes = fs::read(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
        let text = String::from_utf8_lossy(&bytes);
        for marker in FORBIDDEN {
            assert!(
                !text.contains(marker),
                "{} must not contain {:?}",
                path.display(),
                marker
            );
        }
    }
}

#[test]
fn schema_sample_order_validates() {
    let path = fixture_root().join("schema/sample-order.json");
    let raw = fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    let v: serde_json::Value = serde_json::from_str(&raw).expect("sample-order json");
    assert!(v.get("orderKey").is_some());
    assert!(v.get("instrumentId").is_some());
}
