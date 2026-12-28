//! Versioned cluster metadata and generation migrations (F10.1).

use serde::{Deserialize, Serialize};
use volts_raft::NodeId;

pub const METADATA_VERSION_V1: u32 = 1;
pub const METADATA_VERSION_V2: u32 = 2;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ClusterMetadataV1 {
    pub metadata_version: u32,
    pub cluster_epoch: u64,
    pub voters: Vec<NodeId>,
    #[serde(default)]
    pub partition_generations: Vec<PartitionGeneration>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PartitionGeneration {
    pub partition: u32,
    pub generation: u64,
    pub owner_hint: Option<NodeId>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ClusterMetadataV2 {
    pub metadata_version: u32,
    pub cluster_epoch: u64,
    pub voters: Vec<NodeId>,
    #[serde(default)]
    pub joint_voters: Option<Vec<NodeId>>,
    /// Target voter set (`C_new`) while `joint_voters` is active.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transition_target: Option<Vec<NodeId>>,
    pub partition_generations: Vec<PartitionGeneration>,
    pub migration: Option<GenerationMigration>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct GenerationMigration {
    pub from_generation: u64,
    pub to_generation: u64,
    pub partition: u32,
    pub status: MigrationStatus,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum MigrationStatus {
    Pending,
    Copying,
    Cutover,
    Complete,
    Aborted,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(untagged)]
pub enum ClusterMetadata {
    V1(ClusterMetadataV1),
    V2(ClusterMetadataV2),
}

impl ClusterMetadata {
    pub fn fresh(voters: Vec<NodeId>) -> Self {
        ClusterMetadata::V2(ClusterMetadataV2 {
            metadata_version: METADATA_VERSION_V2,
            cluster_epoch: 1,
            voters,
            joint_voters: None,
            transition_target: None,
            partition_generations: vec![PartitionGeneration {
                partition: 0,
                generation: 1,
                owner_hint: None,
            }],
            migration: None,
        })
    }

    pub fn epoch(&self) -> u64 {
        match self {
            ClusterMetadata::V1(m) => m.cluster_epoch,
            ClusterMetadata::V2(m) => m.cluster_epoch,
        }
    }
}

/// Preserve the voter set, epoch and partition generations while adding
/// empty joint-membership and migration state. Persistence of the returned
/// metadata is the caller's responsibility.
pub fn migrate_v1_to_v2(v1: ClusterMetadataV1) -> ClusterMetadataV2 {
    ClusterMetadataV2 {
        metadata_version: METADATA_VERSION_V2,
        cluster_epoch: v1.cluster_epoch,
        voters: v1.voters,
        joint_voters: None,
        transition_target: None,
        partition_generations: v1.partition_generations,
        migration: None,
    }
}

/// Select a schema using the numeric version before deserializing. The
/// untagged V1 shape can otherwise accept V2 data while dropping its new
/// fields. Versions other than one are parsed with the V2 schema, so a
/// caller enforcing a supported-version policy must check the result.
pub fn parse_metadata(bytes: &[u8]) -> Result<ClusterMetadata, serde_json::Error> {
    let v: serde_json::Value = serde_json::from_slice(bytes)?;
    let version = v
        .get("metadata_version")
        .and_then(|x| x.as_u64())
        .unwrap_or(1) as u32;
    match version {
        METADATA_VERSION_V1 => {
            serde_json::from_value::<ClusterMetadataV1>(v).map(ClusterMetadata::V1)
        }
        _ => serde_json::from_value::<ClusterMetadataV2>(v).map(ClusterMetadata::V2),
    }
}
