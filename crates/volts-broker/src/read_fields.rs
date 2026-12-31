//! Extra restrictions on top of the application's existing topic entitlement.
//! Rules do not supply an application role or grant access to any topic.
use serde::Deserialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReadFields {
    pub principal: String,
    pub topic: String,
    /// Decoded, case-sensitive top-level names. A named object includes its subtree.
    pub fields: Vec<String>,
    /// Optional broker-owned row visibility predicate, evaluated on both images.
    #[serde(default)]
    pub predicate: Option<serde_json::Value>,
}

pub(crate) type Visibility = Arc<dyn Fn(&serde_json::Value) -> bool + Send + Sync>;
pub(crate) type Allowed = Arc<Projection>;
pub(crate) struct Projection {
    pub fields: BTreeSet<String>,
    pub visible: Option<Visibility>,
}

/// Canonical policy text captured before a visibility closure is compiled.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct AccessDescriptor {
    pub fields: BTreeSet<String>,
    pub predicate: Option<serde_json::Value>,
}

#[derive(Clone, Default)]
pub(crate) struct Restrictions {
    allowed: BTreeMap<String, BTreeMap<String, Allowed>>,
    descriptors: BTreeMap<String, BTreeMap<String, AccessDescriptor>>,
}
impl Restrictions {
    pub(crate) fn new(config: &crate::BrokerConfig) -> Result<Self, String> {
        if config.read_fields.len() > 512 {
            return Err("limit is 512 read projections".into());
        }
        let mut catalog = Self::default();
        for rule in &config.read_fields {
            if !config
                .auth_principals
                .as_ref()
                .is_some_and(|ids| ids.iter().any(|id| id.id == rule.principal))
            {
                return Err(
                    "read projection requires an authenticated application principal".into(),
                );
            }
            let names: BTreeSet<_> = rule.fields.iter().cloned().collect();
            if names.len() != rule.fields.len()
                || !(1..=128).contains(&names.len())
                || rule.topic.is_empty()
                || rule.topic.len() > 128
                || rule.topic.contains('*')
                || names.iter().any(|k| {
                    k.is_empty()
                        || k.len() > 128
                        || k.contains('*')
                        || k.chars().any(char::is_control)
                })
            {
                return Err("invalid read projection or empty field set".into());
            }
            let visible = rule
                .predicate
                .as_ref()
                .map(crate::server::dx::row_predicate)
                .transpose()?;
            let rule_set = Arc::new(Projection {
                fields: names.clone(),
                visible,
            });
            let topic_key = rule.topic.to_ascii_lowercase();
            if catalog
                .allowed
                .entry(rule.principal.clone())
                .or_default()
                .insert(topic_key.clone(), rule_set)
                .is_some()
            {
                return Err("duplicate read projection".into());
            }
            catalog
                .descriptors
                .entry(rule.principal.clone())
                .or_default()
                .insert(
                    topic_key,
                    AccessDescriptor {
                        fields: names.clone(),
                        predicate: rule.predicate.clone(),
                    },
                );
        }
        Ok(catalog)
    }
    pub(crate) fn for_topic(
        &self,
        who: Option<&volts_policy::Credential>,
        topic: &str,
    ) -> Option<Allowed> {
        let catalog = self.allowed.get(&who?.principal)?;
        catalog.get(&topic.to_ascii_lowercase()).cloned()
    }
    pub(crate) fn descriptor_for(
        &self,
        who: Option<&volts_policy::Credential>,
        topic: &str,
    ) -> Option<AccessDescriptor> {
        let catalog = self.descriptors.get(&who?.principal)?;
        catalog.get(&topic.to_ascii_lowercase()).cloned()
    }
}
