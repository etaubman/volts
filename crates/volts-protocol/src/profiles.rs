//! Capability and ordering negotiation for the X14 profile model.
//!
//! The live JSON handshake checks wire version separately. An echoed
//! capability list in WELCOME does not imply this negotiation ran.

use serde::{Deserialize, Serialize};
use volts_types::VoltsError;

/// Delivery ordering scope negotiated per subscription or topic policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum OrderingProfile {
    PerKey,
    PerPartition,
    GlobalSequenced,
}

/// Frozen capability bundles for HELLO negotiation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum CompatibilityProfile {
    VoltsV1,
    /// Per-key or per-partition delivery with basic filters and volatile topics.
    BasicV1,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CapabilityMatrix {
    pub profile: CompatibilityProfile,
    pub wire_versions: Vec<u32>,
    pub ordering_modes: Vec<OrderingProfile>,
    pub filter_sow: Vec<String>,
    pub durable_topics: bool,
    pub ordered_groups: bool,
}

impl CompatibilityProfile {
    pub fn matrix(self) -> CapabilityMatrix {
        match self {
            CompatibilityProfile::VoltsV1 => CapabilityMatrix {
                profile: self,
                wire_versions: vec![1],
                ordering_modes: vec![
                    OrderingProfile::PerKey,
                    OrderingProfile::PerPartition,
                    OrderingProfile::GlobalSequenced,
                ],
                filter_sow: vec![
                    "eq".into(),
                    "and".into(),
                    "or".into(),
                    "not".into(),
                    "is-null".into(),
                    "in-set".into(),
                ],
                durable_topics: true,
                ordered_groups: true,
            },
            CompatibilityProfile::BasicV1 => CapabilityMatrix {
                profile: self,
                wire_versions: vec![1],
                ordering_modes: vec![OrderingProfile::PerKey, OrderingProfile::PerPartition],
                filter_sow: vec!["eq".into(), "and".into(), "or".into(), "not".into()],
                durable_topics: false,
                ordered_groups: false,
            },
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NegotiationRequest {
    pub client_versions: Vec<u32>,
    pub capabilities: Vec<String>,
    pub ordering: Option<OrderingProfile>,
    pub compatibility: Option<CompatibilityProfile>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NegotiationResult {
    pub wire_version: u32,
    pub compatibility: CompatibilityProfile,
    pub ordering: OrderingProfile,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NegotiationError {
    UnsupportedWireVersion,
    UnsupportedCompatibility(CompatibilityProfile),
    UnsupportedOrdering(OrderingProfile),
    UnsupportedCapability(String),
    IncompatibleGroupCombination,
}

impl std::fmt::Display for NegotiationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::UnsupportedWireVersion => write!(f, "unsupported wire version"),
            Self::UnsupportedCompatibility(p) => write!(f, "unsupported compatibility {p:?}"),
            Self::UnsupportedOrdering(o) => write!(f, "unsupported ordering {o:?}"),
            Self::UnsupportedCapability(c) => write!(f, "unsupported capability {c}"),
            Self::IncompatibleGroupCombination => {
                write!(f, "incompatible ordered-group combination")
            }
        }
    }
}

impl From<NegotiationError> for VoltsError {
    fn from(value: NegotiationError) -> Self {
        VoltsError::Coded {
            code: volts_types::ErrorCode::Unsupported,
            message: value.to_string(),
            retryable: false,
        }
    }
}

/// Server-side fail-closed negotiation (X14).
/// Choose the first common version in client preference order. The
/// requested profile must match the server exactly. A missing profile
/// selects [`CompatibilityProfile::VoltsV1`] and omitted ordering selects
/// [`OrderingProfile::PerPartition`]. Every requested filter capability
/// must appear in the chosen matrix.
pub fn negotiate(
    server_profile: CompatibilityProfile,
    req: &NegotiationRequest,
) -> Result<NegotiationResult, NegotiationError> {
    let matrix = server_profile.matrix();
    let wire_version = req
        .client_versions
        .iter()
        .copied()
        .find(|v| matrix.wire_versions.contains(v))
        .ok_or(NegotiationError::UnsupportedWireVersion)?;

    let compatibility = req.compatibility.unwrap_or(CompatibilityProfile::VoltsV1);
    if compatibility != server_profile {
        return Err(NegotiationError::UnsupportedCompatibility(compatibility));
    }

    let ordering = req.ordering.unwrap_or(OrderingProfile::PerPartition);
    if !matrix.ordering_modes.contains(&ordering) {
        return Err(NegotiationError::UnsupportedOrdering(ordering));
    }

    if compatibility == CompatibilityProfile::BasicV1
        && ordering == OrderingProfile::GlobalSequenced
    {
        return Err(NegotiationError::IncompatibleGroupCombination);
    }

    for cap in &req.capabilities {
        if !matrix.filter_sow.iter().any(|c| c == cap) {
            return Err(NegotiationError::UnsupportedCapability(cap.clone()));
        }
    }

    Ok(NegotiationResult {
        wire_version,
        compatibility,
        ordering,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn basic_v1_negotiates_its_documented_wire_name() {
        let request: NegotiationRequest = serde_json::from_str(
            r#"{"client_versions":[1],"capabilities":["eq"],"compatibility":"basic-v1"}"#,
        )
        .unwrap();
        let result = negotiate(CompatibilityProfile::BasicV1, &request).unwrap();
        assert_eq!(
            serde_json::to_value(result).unwrap()["compatibility"],
            "basic-v1"
        );
    }
}
