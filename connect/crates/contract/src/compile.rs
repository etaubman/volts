use sha2::{Digest, Sha256};

use crate::diagnostic::Diagnostic;
use crate::manifest::{
    parse_manifest, Adapter, Direction, GapPolicy, Profile, Receipt, RouteManifest,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompiledRoute {
    pub manifest: RouteManifest,
    pub signature: String,
}

pub fn compile_route(text: &str) -> Result<CompiledRoute, Vec<Diagnostic>> {
    compile_plan(&[("route", text)]).map(|mut routes| routes.remove(0))
}

pub fn compile_plan(inputs: &[(&str, &str)]) -> Result<Vec<CompiledRoute>, Vec<Diagnostic>> {
    let mut diagnostics = Vec::new();
    let mut compiled = Vec::new();
    for (path, text) in inputs {
        match parse_manifest(text) {
            Ok(manifest) => {
                diagnostics.extend(validate_manifest(path, text, &manifest));
                compiled.push(CompiledRoute {
                    signature: signature(&manifest),
                    manifest,
                });
            }
            Err(mut diagnostic) => {
                diagnostic.path = format!("{path}.{}", diagnostic.path);
                diagnostics.push(diagnostic);
            }
        }
    }
    diagnostics.extend(overlap_diagnostics(&compiled));
    if diagnostics.is_empty() {
        Ok(compiled)
    } else {
        Err(diagnostics)
    }
}

fn validate_manifest(path: &str, raw: &str, manifest: &RouteManifest) -> Vec<Diagnostic> {
    let mut out = Vec::new();
    let prefix = |field: &str| format!("{path}.{field}");

    if manifest.id.trim().is_empty() {
        out.push(Diagnostic::new(
            prefix("id"),
            "EMPTY_ID",
            "route id is required",
        ));
    }
    if looks_like_secret_literal(raw) || looks_like_secret_literal(&manifest.external_ref) {
        out.push(Diagnostic::new(
            prefix("credentials_ref"),
            "SECRET_LITERAL",
            "credentials must be a secret:// reference, never an inline secret",
        ));
    }
    if !manifest.credentials_ref.starts_with("secret://")
        || manifest.credentials_ref.len() <= "secret://".len()
    {
        out.push(Diagnostic::new(
            prefix("credentials_ref"),
            "SECRET_REF",
            "credentials_ref must match secret://…",
        ));
    }
    let missing_key =
        manifest.mapping.key.is_empty() || manifest.mapping.key.iter().any(|part| part.is_empty());
    let has_null_rule = matches!(
        manifest.mapping.null_key.as_deref(),
        Some("reject" | "quarantine")
    );
    if missing_key && !has_null_rule {
        out.push(Diagnostic::new(
            prefix("mapping.key"),
            "NULL_KEY",
            "a null or empty key needs an explicit reject or quarantine rule",
        ));
    }
    if manifest.limits.records == 0
        || manifest.limits.bytes == 0
        || manifest.limits.spool_bytes == 0
    {
        out.push(Diagnostic::new(
            prefix("limits"),
            "INVALID_LIMIT",
            "record, byte and spool limits must be positive",
        ));
    }
    if manifest.recovery.on_unknown != "reconcile_then_block" {
        out.push(Diagnostic::new(
            prefix("recovery.on_unknown"),
            "UNKNOWN_POLICY",
            "on_unknown must be reconcile_then_block",
        ));
    }
    match manifest.direction {
        Direction::I => {
            if !manifest.adapter.allows_inbound() {
                out.push(Diagnostic::new(
                    prefix("adapter"),
                    "DIRECTION",
                    format!("{} cannot run inbound", manifest.adapter.as_str()),
                ));
            }
            if matches!(manifest.profile, Profile::Events | Profile::State)
                && manifest.volts.receipt != Receipt::DURABLE
            {
                out.push(Diagnostic::new(
                    prefix("volts.receipt"),
                    "LOSSY_RELIABLE",
                    "reliable inbound profiles require receipt DURABLE",
                ));
            }
            if manifest.volts.receipt == Receipt::SOURCE_READ {
                out.push(Diagnostic::new(
                    prefix("volts.receipt"),
                    "DIRECTION",
                    "SOURCE_READ is outbound only",
                ));
            }
        }
        Direction::O => {
            if !manifest.adapter.allows_outbound() {
                out.push(Diagnostic::new(
                    prefix("adapter"),
                    "DIRECTION",
                    format!("{} cannot run outbound", manifest.adapter.as_str()),
                ));
            }
            if manifest.volts.receipt != Receipt::SOURCE_READ {
                out.push(Diagnostic::new(
                    prefix("volts.receipt"),
                    "DIRECTION",
                    "outbound routes must use SOURCE_READ",
                ));
            }
        }
    }
    if manifest.profile == Profile::Events && manifest.recovery.on_gap != GapPolicy::Block {
        out.push(Diagnostic::new(
            prefix("recovery.on_gap"),
            "EVENT_GAP",
            "event profiles must block on a gap",
        ));
    }
    if manifest.allow_lossy && matches!(manifest.profile, Profile::Events | Profile::State) {
        out.push(Diagnostic::new(
            prefix("allow_lossy"),
            "LOSSY_RELIABLE",
            "reliable profiles cannot enable a lossy option",
        ));
    }
    if manifest.adapter == Adapter::Aeron {
        out.push(Diagnostic::new(
            prefix("adapter"),
            "BLOCKED",
            "Aeron remains blocked until the SBE profile is available",
        ));
    }
    out
}

fn overlap_diagnostics(routes: &[CompiledRoute]) -> Vec<Diagnostic> {
    let mut out = Vec::new();
    for (i, left) in routes.iter().enumerate() {
        for right in routes.iter().skip(i + 1) {
            if topics_overlap(&left.manifest.volts.topic, &right.manifest.volts.topic)
                && left.manifest.direction != right.manifest.direction
            {
                out.push(Diagnostic::new(
                    format!("{}.volts.topic", left.manifest.id),
                    "TOPIC_OVERLAP",
                    format!(
                        "bidirectional topics {} and {} overlap",
                        left.manifest.volts.topic, right.manifest.volts.topic
                    ),
                ));
            }
        }
    }
    out
}

pub fn topics_overlap(left: &str, right: &str) -> bool {
    left == right || wildcard_match(left, right) || wildcard_match(right, left)
}

fn wildcard_match(pattern: &str, value: &str) -> bool {
    if let Some(prefix) = pattern.strip_suffix(".*") {
        value == prefix || value.starts_with(&format!("{prefix}."))
    } else {
        pattern == "*"
    }
}

fn looks_like_secret_literal(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    lower.contains("password=")
        || lower.contains("secret=")
        || lower.contains("api_key=")
        || lower.contains("-----begin ")
}

fn signature(manifest: &RouteManifest) -> String {
    let encoded = serde_json::to_vec(manifest).expect("manifest serializes");
    hex::encode(Sha256::digest(encoded))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::identity::canonical_key;
    use std::fs;
    use std::path::PathBuf;

    fn fixture(name: &str) -> String {
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../fixtures")
            .join(name);
        fs::read_to_string(path).unwrap()
    }

    fn codes(err: Vec<Diagnostic>) -> Vec<String> {
        err.into_iter().map(|d| d.code).collect()
    }

    #[test]
    fn positive_fixtures_compile_offline() {
        compile_route(&fixture("kafka_inbound.json")).unwrap();
        compile_route(&fixture("clickhouse_outbound.json")).unwrap();
    }

    #[test]
    fn unknown_version_fails_before_use() {
        let err = compile_route(&fixture("reject_unknown_version.json")).unwrap_err();
        assert!(codes(err).iter().any(|code| code == "UNKNOWN_VERSION"));
    }

    #[test]
    fn null_key_without_rule_fails() {
        let err = compile_route(&fixture("reject_null_key.json")).unwrap_err();
        assert!(codes(err).iter().any(|code| code == "NULL_KEY"));
    }

    #[test]
    fn secret_literal_fails() {
        let err = compile_route(&fixture("reject_secret_literal.json")).unwrap_err();
        assert!(codes(err).iter().any(|code| code == "SECRET_LITERAL"));
    }

    #[test]
    fn lossy_reliable_option_fails() {
        let err = compile_route(&fixture("reject_lossy_reliable.json")).unwrap_err();
        let codes = codes(err);
        assert!(codes.iter().any(|code| code == "LOSSY_RELIABLE"));
    }

    #[test]
    fn overlapping_bidirectional_topics_fail() {
        let inbound = fixture("overlap_inbound.json");
        let outbound = fixture("overlap_outbound.json");
        let err = compile_plan(&[("in", &inbound), ("out", &outbound)]).unwrap_err();
        assert!(codes(err).iter().any(|code| code == "TOPIC_OVERLAP"));
    }

    #[test]
    fn composite_keys_stay_distinct() {
        assert_ne!(canonical_key(&["AB", "C"]), canonical_key(&["A", "BC"]));
    }

    #[test]
    fn unknown_fields_are_rejected() {
        let mut value: serde_json::Value =
            serde_json::from_str(&fixture("kafka_inbound.json")).unwrap();
        value["unexpected"] = serde_json::json!(true);
        let err = compile_route(&value.to_string()).unwrap_err();
        assert!(codes(err).iter().any(|code| code == "INVALID_MANIFEST"));
    }
}
