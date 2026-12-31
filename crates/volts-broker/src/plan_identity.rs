//! Private structural identity for shared live query plans.
//!
//! Public `planHash` values stay unchanged. Sharing uses a broker-owned
//! descriptor and compares that descriptor in full, even when hashes match.

use std::collections::BTreeSet;

use serde_json::{json, Value};
use sha2::{Digest, Sha256};

/// Comparator and identity schema version. Bump when ranking rules change.
pub const COMPARATOR_VERSION: u32 = 1;

/// Why two attaches cannot share a worker. Safe to record; no filter text.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FragmentReason {
    SharingDisabled,
    ForcedPrivate,
    IneligibleOp,
    CheckpointResume,
    UncertainAccess,
    DistinctAccess,
    DistinctGeneration,
    DistinctSchema,
    DistinctSortMode,
    DistinctPlan,
    RegistrySaturated,
}

impl FragmentReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::SharingDisabled => "sharing-disabled",
            Self::ForcedPrivate => "forced-private",
            Self::IneligibleOp => "ineligible-op",
            Self::CheckpointResume => "checkpoint-resume",
            Self::UncertainAccess => "uncertain-access",
            Self::DistinctAccess => "distinct-access",
            Self::DistinctGeneration => "distinct-generation",
            Self::DistinctSchema => "distinct-schema",
            Self::DistinctSortMode => "distinct-sort-mode",
            Self::DistinctPlan => "distinct-plan",
            Self::RegistrySaturated => "registry-saturated",
        }
    }
}

/// Effective access for one topic operation. Closures and principal labels
/// never enter this descriptor unless equivalence cannot be proven.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AccessIdentity {
    pub tenant: String,
    pub policy_revision: u64,
    pub topic_authorized: bool,
    pub fields: Option<Vec<String>>,
    pub row_policy: Option<Value>,
    /// Set only when the broker cannot prove a canonical scope.
    pub isolated_principal: Option<String>,
}

impl AccessIdentity {
    pub fn unrestricted(policy_revision: u64) -> Self {
        Self {
            tenant: String::new(),
            policy_revision,
            topic_authorized: true,
            fields: None,
            row_policy: None,
            isolated_principal: None,
        }
    }

    pub fn isolate(principal: impl Into<String>, policy_revision: u64) -> Self {
        Self {
            tenant: String::new(),
            policy_revision,
            topic_authorized: true,
            fields: None,
            row_policy: None,
            isolated_principal: Some(principal.into()),
        }
    }

    pub fn canonical(
        tenant: String,
        policy_revision: u64,
        fields: Option<BTreeSet<String>>,
        row_policy: Option<Value>,
    ) -> Self {
        Self {
            tenant,
            policy_revision,
            topic_authorized: true,
            fields: fields.map(|set| set.into_iter().collect()),
            row_policy,
            isolated_principal: None,
        }
    }

    pub fn proven_equivalent(&self, other: &Self) -> bool {
        self.isolated_principal.is_none() && other.isolated_principal.is_none() && self == other
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SortIdentity {
    pub field: String,
    pub dir: String,
    pub nulls: String,
    pub exact: bool,
}

/// Full normalized plan. Hash collisions still require this equality.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlanDescriptor {
    pub broker_id: u64,
    pub topic: String,
    pub partition: String,
    pub generation: String,
    pub engine_incarnation: String,
    pub schema_hash: Option<String>,
    pub access: AccessIdentity,
    pub predicate: Value,
    pub select: Vec<String>,
    pub sort: Vec<SortIdentity>,
    pub limit: usize,
    pub comparator_version: u32,
}

impl PlanDescriptor {
    pub fn canonical_json(&self) -> Value {
        json!({
            "brokerId": self.broker_id,
            "topic": self.topic,
            "partition": self.partition,
            "generation": self.generation,
            "engineIncarnation": self.engine_incarnation,
            "schemaHash": self.schema_hash,
            "access": {
                "tenant": self.access.tenant,
                "policyRevision": self.access.policy_revision,
                "topicAuthorized": self.access.topic_authorized,
                "fields": self.access.fields,
                "rowPolicy": self.access.row_policy,
                "isolatedPrincipal": self.access.isolated_principal,
            },
            "predicate": self.predicate,
            "select": self.select,
            "sort": self.sort.iter().map(|s| json!({
                "field": s.field,
                "dir": s.dir,
                "nulls": s.nulls,
                "exact": s.exact,
            })).collect::<Vec<_>>(),
            "limit": self.limit,
            "comparatorVersion": self.comparator_version,
        })
    }
}

/// Hash is a lookup hint. Equality is always structural.
#[derive(Clone, Debug)]
pub struct PlanIdentity {
    pub hash: u64,
    pub descriptor: PlanDescriptor,
}

impl PlanIdentity {
    pub fn from_descriptor(descriptor: PlanDescriptor) -> Self {
        let hash = hash_descriptor(&descriptor);
        Self { hash, descriptor }
    }

    pub fn with_forced_hash(mut self, hash: u64) -> Self {
        self.hash = hash;
        self
    }

    pub fn structurally_eq(&self, other: &Self) -> bool {
        self.descriptor == other.descriptor
    }

    pub fn fragment_against(&self, other: &Self) -> Option<FragmentReason> {
        if self.structurally_eq(other) {
            return None;
        }
        if self.descriptor.generation != other.descriptor.generation
            || self.descriptor.engine_incarnation != other.descriptor.engine_incarnation
        {
            return Some(FragmentReason::DistinctGeneration);
        }
        if self.descriptor.schema_hash != other.descriptor.schema_hash {
            return Some(FragmentReason::DistinctSchema);
        }
        if self.descriptor.sort != other.descriptor.sort {
            return Some(FragmentReason::DistinctSortMode);
        }
        if self.descriptor.access != other.descriptor.access {
            return Some(FragmentReason::DistinctAccess);
        }
        Some(FragmentReason::DistinctPlan)
    }
}

impl PartialEq for PlanIdentity {
    fn eq(&self, other: &Self) -> bool {
        self.structurally_eq(other)
    }
}

impl Eq for PlanIdentity {}

fn hash_descriptor(descriptor: &PlanDescriptor) -> u64 {
    let digest = Sha256::digest(descriptor.canonical_json().to_string().as_bytes());
    u64::from_le_bytes(digest[..8].try_into().expect("sha256 prefix"))
}

/// Eligibility for the first shared-plan pilot.
pub fn eligible_live_query(op: &str, checkpoint: bool) -> Result<(), FragmentReason> {
    if checkpoint {
        return Err(FragmentReason::CheckpointResume);
    }
    if op != "SUBSCRIBE_QUERY" {
        return Err(FragmentReason::IneligibleOp);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(plan: &str, access: AccessIdentity, generation: &str, exact: bool) -> PlanIdentity {
        PlanIdentity::from_descriptor(PlanDescriptor {
            broker_id: 1,
            topic: "events".into(),
            partition: "0".into(),
            generation: generation.into(),
            engine_incarnation: "inc-1".into(),
            schema_hash: Some("schema-a".into()),
            access,
            predicate: json!({"text": plan}),
            select: vec!["qty".into()],
            sort: vec![SortIdentity {
                field: "qty".into(),
                dir: "asc".into(),
                nulls: "last".into(),
                exact,
            }],
            limit: 100,
            comparator_version: COMPARATOR_VERSION,
        })
    }

    #[test]
    fn equal_text_is_not_identity_when_sort_or_generation_differs() {
        let access = AccessIdentity::unrestricted(1);
        let left = sample("qty>1", access.clone(), "g1", true);
        let decimal = sample("qty>1", access.clone(), "g1", false);
        let generation = sample("qty>1", access, "g2", true);
        assert_ne!(left, decimal);
        assert_eq!(
            left.fragment_against(&decimal),
            Some(FragmentReason::DistinctSortMode)
        );
        assert_eq!(
            left.fragment_against(&generation),
            Some(FragmentReason::DistinctGeneration)
        );
    }

    #[test]
    fn hash_collision_does_not_imply_structural_equality() {
        let access = AccessIdentity::unrestricted(1);
        let left = sample("a", access.clone(), "g1", true).with_forced_hash(7);
        let right = sample("b", access, "g1", true).with_forced_hash(7);
        assert_eq!(left.hash, right.hash);
        assert!(!left.structurally_eq(&right));
    }

    #[test]
    fn equivalent_unrestricted_scopes_can_share_across_principals() {
        let left = AccessIdentity::canonical("desk".into(), 3, None, None);
        let right = AccessIdentity::canonical("desk".into(), 3, None, None);
        assert!(left.proven_equivalent(&right));
        let isolated = AccessIdentity::isolate("reader-a", 3);
        assert!(!isolated.proven_equivalent(&left));
    }
}
