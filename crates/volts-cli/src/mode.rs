//! CLI data source: built-in demo fixtures vs live broker admin API.

use anyhow::{bail, Result};
use serde_json::{json, Value};

use crate::broker::AdminClient;

const DEFAULT_ADMIN_URL: &str = "http://127.0.0.1:9100";

/// Whether commands read built-in sample fixtures or a broker admin listener.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DataMode {
    Demo,
    Broker(AdminClient),
}

impl DataMode {
    pub fn resolve(
        admin_url: Option<String>,
        demo_flag: bool,
        admin_flag_present: bool,
    ) -> Result<Self> {
        if admin_flag_present && demo_flag {
            bail!("--demo and --admin-url (--broker) cannot be used together");
        }
        match admin_url {
            Some(url) => Ok(Self::Broker(AdminClient::new(url)?)),
            None => Ok(Self::Demo),
        }
    }

    pub fn default_admin_url() -> &'static str {
        DEFAULT_ADMIN_URL
    }

    pub fn label(&self) -> &'static str {
        match self {
            Self::Demo => "demo",
            Self::Broker(_) => "broker",
        }
    }

    pub fn human_header(&self) -> String {
        format!("mode: {}", self.label())
    }

    pub fn stamp_json(&self, value: Value) -> Value {
        match value {
            Value::Array(rows) => json!({ "mode": self.label(), "rows": rows }),
            Value::Object(mut map) => {
                map.insert("mode".into(), json!(self.label()));
                Value::Object(map)
            }
            other => json!({ "mode": self.label(), "result": other }),
        }
    }

    pub fn stamp_broker_sql(&self, client: &AdminClient, sql_body: Value) -> Value {
        json!({
            "mode": self.label(),
            "adminUrl": client.base_url(),
            "sql": sql_body,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn demo_and_broker_flags_conflict() {
        assert!(DataMode::resolve(
            Some("http://127.0.0.1:9100".into()),
            true,
            true
        )
        .is_err());
    }
}