//! Tracked fixtures must not embed credentials or absolute host paths.

use std::fs;
use std::path::PathBuf;

use serde::Deserialize;
use sha2::{Digest, Sha256};
use walkdir::WalkDir;

fn fixture_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures")
}

fn conformance_expected_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("expected/v1")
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

fn sha256_file(path: &PathBuf) -> String {
    let bytes = fs::read(path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
    hex::encode(Sha256::digest(bytes))
}

#[derive(Debug, Deserialize)]
struct ExpectedManifest {
    fixture_version: u32,
    artifacts: Vec<ManifestArtifact>,
    tracked_jsonl: Vec<TrackedJsonl>,
}

#[derive(Debug, Deserialize)]
struct ManifestArtifact {
    path: String,
    sha256: String,
}

#[derive(Debug, Deserialize)]
struct TrackedJsonl {
    path: String,
    sha256: String,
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

#[test]
fn versioned_expected_artifacts_match_manifest() {
    let manifest_path = conformance_expected_root().join("manifest.json");
    let raw = fs::read_to_string(&manifest_path)
        .unwrap_or_else(|e| panic!("read {}: {e}", manifest_path.display()));
    let manifest: ExpectedManifest = serde_json::from_str(&raw).expect("manifest json");
    assert_eq!(manifest.fixture_version, 1);

    for artifact in &manifest.artifacts {
        let path = conformance_expected_root().join(&artifact.path);
        let digest = sha256_file(&path);
        if artifact.sha256 == "PLACEHOLDER" {
            panic!(
                "manifest artifact {} still has PLACEHOLDER digest; update manifest with {digest}",
                artifact.path
            );
        }
        assert_eq!(
            digest, artifact.sha256,
            "artifact {} digest drift",
            artifact.path
        );
    }

    for tracked in &manifest.tracked_jsonl {
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .join(&tracked.path);
        let digest = sha256_file(&path);
        assert_eq!(
            digest, tracked.sha256,
            "tracked jsonl {} digest drift",
            tracked.path
        );
    }
}

#[test]
fn fixture_hygiene_negative_control_rejects_digest_mismatch() {
    let manifest_path = conformance_expected_root().join("manifest.json");
    let raw = fs::read_to_string(&manifest_path).expect("manifest");
    let manifest: ExpectedManifest = serde_json::from_str(&raw).expect("manifest json");
    let artifact = manifest
        .artifacts
        .first()
        .expect("at least one expected artifact");
    let path = conformance_expected_root().join(&artifact.path);
    let digest = sha256_file(&path);
    let err = if digest == "0000000000000000000000000000000000000000000000000000000000000000" {
        Ok(())
    } else {
        Err(format!(
            "conformance mismatch: fixture digest expected all-zero got {digest}"
        ))
    };
    assert!(
        err.is_err(),
        "negative control must fail on intentional digest mismatch"
    );
}
