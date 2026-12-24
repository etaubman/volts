use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TlsListenerConfig {
    pub cert_pem_path: String,
    pub key_pem_path: String,
    pub min_protocol: String,
    pub client_auth: ClientAuthMode,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClientAuthMode {
    None,
    Optional,
    Required,
}

impl TlsListenerConfig {
    pub fn placeholder() -> Self {
        Self {
            cert_pem_path: "/etc/volts/tls/server.crt".into(),
            key_pem_path: "/etc/volts/tls/server.key".into(),
            min_protocol: "TLS1_2".into(),
            client_auth: ClientAuthMode::Optional,
        }
    }

    /// Check path presence and the accepted protocol names. The transport
    /// must load and pair the PEM files and implement client authentication.
    pub fn validate(&self) -> Result<(), String> {
        if self.cert_pem_path.is_empty() || self.key_pem_path.is_empty() {
            return Err("tls cert and key paths required".into());
        }
        if self.min_protocol != "TLS1_2" && self.min_protocol != "TLS1_3" {
            return Err("unsupported min TLS protocol".into());
        }
        Ok(())
    }
}
