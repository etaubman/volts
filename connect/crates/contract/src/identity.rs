use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Length-prefixed key so `["AB","C"]` stays distinct from `["A","BC"]`.
pub fn canonical_key(parts: &[impl AsRef<str>]) -> Vec<u8> {
    let mut out = Vec::new();
    for part in parts {
        let bytes = part.as_ref().as_bytes();
        out.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
        out.extend_from_slice(bytes);
    }
    out
}

pub fn origin_digest(origin: &Origin) -> String {
    let mut hasher = Sha256::new();
    hasher.update(origin.provider.as_bytes());
    hasher.update([0]);
    hasher.update(origin.incarnation.as_bytes());
    hasher.update([0]);
    hasher.update(origin.scope.as_bytes());
    hasher.update([0]);
    hasher.update(origin.token.as_bytes());
    hasher.update([0]);
    hasher.update(origin.event_id.as_bytes());
    hasher.update(origin.subindex.to_be_bytes());
    hex::encode(hasher.finalize())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LaneId {
    pub route: String,
    pub generation: String,
    pub lane: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Origin {
    pub provider: String,
    pub incarnation: String,
    pub scope: String,
    pub token: String,
    pub event_id: String,
    pub subindex: u32,
}
