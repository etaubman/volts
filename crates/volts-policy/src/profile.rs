use serde::{Deserialize, Serialize};

use crate::tls::TlsListenerConfig;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeProfile {
    Dev,
    ProdHardened,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RuntimeProfileConfig {
    pub profile: RuntimeProfile,
    pub bind_public: bool,
    pub cors_origins: Vec<String>,
    pub require_tls: bool,
    pub tls: Option<TlsListenerConfig>,
    pub allow_anonymous_ingress: bool,
}

impl RuntimeProfileConfig {
    pub fn dev_defaults() -> Self {
        Self {
            profile: RuntimeProfile::Dev,
            bind_public: false,
            cors_origins: vec![
                "*".into(),
                "http://127.0.0.1:8080".into(),
                "http://127.0.0.1:5173".into(),
            ],
            require_tls: false,
            tls: None,
            allow_anonymous_ingress: true,
        }
    }

    /// Construct the production policy with example certificate paths and
    /// a placeholder console origin. Supply deployment values before use.
    pub fn prod_defaults() -> Self {
        Self {
            profile: RuntimeProfile::ProdHardened,
            bind_public: false,
            cors_origins: vec!["https://console.local".into()],
            require_tls: true,
            tls: Some(TlsListenerConfig::placeholder()),
            allow_anonymous_ingress: false,
        }
    }

    /// Report inconsistent policy settings in one pass. Validation reads no
    /// files and opens no sockets. Test the deployed listener separately.
    pub fn validate(&self) -> Result<(), Vec<String>> {
        let mut errs = Vec::new();
        if self.profile == RuntimeProfile::ProdHardened {
            if self.allow_anonymous_ingress {
                errs.push("prod rejects anonymous ingress".into());
            }
            if self.cors_origins.iter().any(|o| o == "*") {
                errs.push("prod rejects wildcard CORS".into());
            }
            if self.require_tls && self.tls.is_none() {
                errs.push("prod requires TLS listener config".into());
            }
            if self.bind_public && !self.require_tls {
                errs.push("public bind requires TLS in prod".into());
            }
        }
        if self
            .cors_origins
            .iter()
            .any(|o| o == "*" && self.profile == RuntimeProfile::ProdHardened)
        {
            errs.push("wildcard origin blocked".into());
        }
        if let Some(tls) = &self.tls {
            if let Err(e) = tls.validate() {
                errs.push(e);
            }
        }
        if errs.is_empty() {
            Ok(())
        } else {
            Err(errs)
        }
    }
}
