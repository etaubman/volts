use crate::{ControlError, Role};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    io::BufReader,
    path::{Path, PathBuf},
    sync::Arc,
};
use subtle::ConstantTimeEq;
use tokio_rustls::rustls::ServerConfig;

pub(crate) fn valid_name(name: &str) -> bool {
    (1..=96).contains(&name.len())
        && name.as_bytes()[0].is_ascii_alphanumeric()
        && name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.'))
}

#[derive(Default)]
pub(crate) struct Identities(BTreeMap<String, (Role, [u8; 32])>);

impl Identities {
    pub fn add(&mut self, name: String, role: Role, token: &str) -> Result<(), ControlError> {
        if !valid_name(&name)
            || self.0.contains_key(&name)
            || !(32..=256).contains(&token.len())
            || !token.bytes().all(|c| c.is_ascii_graphic())
            || self.lookup(token).is_some()
        {
            return Err(ControlError::Unauthorized);
        }
        self.0.insert(name, (role, Sha256::digest(token).into()));
        Ok(())
    }
    pub fn lookup(&self, token: &str) -> Option<(String, Role)> {
        let hash = Sha256::digest(token);
        let mut matched = None;
        for (name, (role, expected)) in &self.0 {
            if bool::from(expected.ct_eq(&hash[..])) {
                matched = Some((name.clone(), *role));
            }
        }
        matched
    }
}

pub(crate) struct Tls {
    pub config: Arc<ServerConfig>,
    pub cert: PathBuf,
    pub key: PathBuf,
    pub name: String,
}
impl Tls {
    pub fn load(name: &str, cert: &Path, key: &Path) -> Result<Self, ControlError> {
        let invalid = || ControlError::Message("invalid TLS material".into());
        let read = |path: &Path| std::fs::File::open(path).map(BufReader::new);
        let chain = rustls_pemfile::certs(&mut read(cert).map_err(|_| invalid())?)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| invalid())?;
        let private = rustls_pemfile::private_key(&mut read(key).map_err(|_| invalid())?)
            .map_err(|_| invalid())?
            .ok_or_else(invalid)?;
        let config = ServerConfig::builder_with_provider(Arc::new(
            tokio_rustls::rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .map_err(|_| invalid())?
        .with_no_client_auth()
        .with_single_cert(chain, private)
        .map_err(|_| invalid())?;
        Ok(Self {
            config: Arc::new(config),
            cert: cert.into(),
            key: key.into(),
            name: name.into(),
        })
    }
}
