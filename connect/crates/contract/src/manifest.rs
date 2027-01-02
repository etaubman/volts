use serde::{Deserialize, Serialize};

use crate::diagnostic::Diagnostic;
use crate::CONTRACT_MAJOR;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Direction {
    I,
    O,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Profile {
    State,
    Events,
    Telemetry,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MappingOp {
    ReplaceOrTombstone,
    Append,
    Project,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[allow(non_camel_case_types)]
pub enum Receipt {
    DURABLE,
    WRITTEN,
    APPLIED,
    SOURCE_READ,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GapPolicy {
    Block,
    ShadowRebuild,
    MarkStale,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Adapter {
    #[serde(rename = "kafka")]
    Kafka,
    #[serde(rename = "aeron")]
    Aeron,
    #[serde(rename = "flink")]
    Flink,
    #[serde(rename = "postgres-cdc")]
    PostgresCdc,
    #[serde(rename = "fix")]
    Fix,
    #[serde(rename = "clickhouse")]
    Clickhouse,
    #[serde(rename = "redis")]
    Redis,
    #[serde(rename = "nats")]
    Nats,
    #[serde(rename = "flight")]
    Flight,
    #[serde(rename = "parquet-s3")]
    ParquetS3,
    #[serde(rename = "http")]
    Http,
    #[serde(rename = "mqtt")]
    Mqtt,
    #[serde(rename = "rabbitmq")]
    Rabbitmq,
    #[serde(rename = "kdb")]
    Kdb,
    #[serde(rename = "kinesis")]
    Kinesis,
    #[serde(rename = "eventhubs")]
    Eventhubs,
    #[serde(rename = "snowflake")]
    Snowflake,
    #[serde(rename = "questdb")]
    Questdb,
    #[serde(rename = "solace")]
    Solace,
    #[serde(rename = "ibmmq")]
    Ibmmq,
}

impl Adapter {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Kafka => "kafka",
            Self::Aeron => "aeron",
            Self::Flink => "flink",
            Self::PostgresCdc => "postgres-cdc",
            Self::Fix => "fix",
            Self::Clickhouse => "clickhouse",
            Self::Redis => "redis",
            Self::Nats => "nats",
            Self::Flight => "flight",
            Self::ParquetS3 => "parquet-s3",
            Self::Http => "http",
            Self::Mqtt => "mqtt",
            Self::Rabbitmq => "rabbitmq",
            Self::Kdb => "kdb",
            Self::Kinesis => "kinesis",
            Self::Eventhubs => "eventhubs",
            Self::Snowflake => "snowflake",
            Self::Questdb => "questdb",
            Self::Solace => "solace",
            Self::Ibmmq => "ibmmq",
        }
    }

    pub fn allows_inbound(self) -> bool {
        !matches!(self, Self::Clickhouse | Self::Snowflake | Self::Questdb)
    }

    pub fn allows_outbound(self) -> bool {
        !matches!(self, Self::PostgresCdc | Self::Fix)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VoltsBinding {
    pub endpoint_ref: String,
    pub topic: String,
    pub receipt: Receipt,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Mapping {
    pub schema_ref: String,
    pub key: Vec<String>,
    pub op: MappingOp,
    #[serde(default)]
    pub null_key: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteLimits {
    pub records: u64,
    pub bytes: u64,
    pub spool_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Recovery {
    pub on_gap: GapPolicy,
    pub on_unknown: String,
    pub authority: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteManifest {
    pub version: u32,
    pub id: String,
    pub direction: Direction,
    pub adapter: Adapter,
    pub profile: Profile,
    pub external_ref: String,
    pub volts: VoltsBinding,
    pub mapping: Mapping,
    pub limits: RouteLimits,
    pub recovery: Recovery,
    pub credentials_ref: String,
    #[serde(default)]
    pub allow_lossy: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Capability {
    pub name: String,
    pub version: u32,
    pub floor: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settlement {
    pub route: String,
    pub lane: String,
    pub ordinal: u64,
    pub outcome: String,
}

pub fn parse_manifest(text: &str) -> Result<RouteManifest, Diagnostic> {
    let value: serde_json::Value = serde_json::from_str(text).map_err(|err| {
        Diagnostic::new(
            "$",
            "INVALID_JSON",
            format!("route is not valid JSON: {err}"),
        )
    })?;
    if let Some(version) = value.get("version").and_then(|v| v.as_u64()) {
        if version != u64::from(CONTRACT_MAJOR) {
            return Err(Diagnostic::new(
                "version",
                "UNKNOWN_VERSION",
                format!("contract version {version} is not supported"),
            ));
        }
    }
    serde_json::from_value(value)
        .map_err(|err| Diagnostic::new("$", "INVALID_MANIFEST", err.to_string()))
}
