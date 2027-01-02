//! Operator-owned topic declarations. A restart must present the same registry
//! that validated a retained generation. A fresh declaration never retroactively
//! assigns a revision to data written before registration.
use std::{collections::BTreeMap, sync::Arc};
use volts_schema::manifest::Compiled;

use crate::BrokerConfig;

pub(crate) type Catalog = Arc<BTreeMap<String, Arc<Compiled>>>;

pub(crate) fn registry(config: &BrokerConfig) -> Result<Catalog, String> {
    let mut catalog = BTreeMap::new();
    if config.topic_manifests.len() > 128 {
        return Err("at most 128 manifests".into());
    }
    for schema in &config.topic_manifests {
        let spec = schema.manifest();
        if (spec.mode == "journaled")
            != (config.data_dir.is_some() || config.native_data_dir.is_some())
            || config.demo.is_some()
            || config.replication.is_some()
            || config.cluster.is_some()
        {
            return Err(format!(
                "{} requires matching standalone storage",
                spec.topic
            ));
        }
        if catalog.insert(spec.topic.clone(), schema.clone()).is_some() {
            return Err(format!("more than one active schema for {}", spec.topic));
        }
    }
    let Some(root) = &config.data_dir else {
        return Ok(Arc::new(catalog));
    };
    let path = root.join("topic-schemas-v1.json");
    let expected = catalog
        .iter()
        .map(|(topic, schema)| (topic, schema.describe()))
        .collect::<BTreeMap<_, _>>();
    let bytes = serde_json::to_vec(&expected).map_err(|_| "cannot encode topic declarations")?;
    if path.try_exists().map_err(|e| e.to_string())? {
        if std::fs::read(path).map_err(|e| e.to_string())? != bytes {
            return Err("journal catalog mismatch. Migrate rows into a new data directory before changing the declaration".into());
        }
    } else if !catalog.is_empty() {
        std::fs::create_dir_all(root).map_err(|e| e.to_string())?;
        for entry in root.read_dir().map_err(|e| e.to_string())? {
            let entry = entry.map_err(|e| e.to_string())?;
            let name = entry.file_name();
            if name != "partition.lock" {
                return Err("register manifests in a fresh data directory".into());
            }
        }
        use std::io::Write;
        let mut file = std::fs::File::create_new(path).map_err(|e| e.to_string())?;
        file.write_all(&bytes)
            .and_then(|_| file.sync_all())
            .and_then(|_| volts_storage::checkpoint::sync_dir(root))
            .map_err(|e| e.to_string())?;
    }
    Ok(Arc::new(catalog))
}
