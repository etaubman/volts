use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::time::{Duration, Instant};

use crate::schema::Schema;
use crate::types::CodecError;

const NEGATIVE_TTL: Duration = Duration::from_secs(30);
const FETCH_BUDGET: Duration = Duration::from_millis(250);

#[derive(Debug, Default)]
pub struct Registry {
    schemas: HashMap<(String, String), Schema>,
    misses: HashMap<(String, String), Instant>,
}

impl Registry {
    pub fn insert(&mut self, source: &str, schema: Schema) {
        self.misses
            .remove(&(source.to_string(), schema.hash.clone()));
        self.schemas
            .insert((source.to_string(), schema.hash.clone()), schema);
    }

    pub fn get(&self, source: &str, hash: &str) -> Result<&Schema, CodecError> {
        if let Some(seen) = self.misses.get(&(source.to_string(), hash.to_string())) {
            if seen.elapsed() < NEGATIVE_TTL {
                return Err(CodecError::UnknownSchema(hash.to_string()));
            }
        }
        self.schemas
            .get(&(source.to_string(), hash.to_string()))
            .ok_or_else(|| CodecError::UnknownSchema(hash.to_string()))
    }

    pub fn refresh(
        &mut self,
        source: &str,
        schema: Schema,
        authorized: bool,
    ) -> Result<(), CodecError> {
        if !authorized {
            return Err(CodecError::UnauthorizedRefresh);
        }
        self.insert(source, schema);
        Ok(())
    }

    pub fn load_dir(
        &mut self,
        source: &str,
        dir: &Path,
        authorized: bool,
    ) -> Result<usize, CodecError> {
        if !authorized {
            return Err(CodecError::UnauthorizedRefresh);
        }
        let mut loaded = 0usize;
        for entry in fs::read_dir(dir).map_err(|_| CodecError::Malformed)? {
            let entry = entry.map_err(|_| CodecError::Malformed)?;
            let path = entry.path();
            if path.extension().and_then(|ext| ext.to_str()) != Some("json") {
                continue;
            }
            let text = fs::read_to_string(&path).map_err(|_| CodecError::Malformed)?;
            let schema = schema_from_json(&text)?;
            self.insert(source, schema);
            loaded += 1;
        }
        Ok(loaded)
    }

    pub fn fetch_loopback(
        &mut self,
        source: &str,
        url: &str,
        authorized: bool,
    ) -> Result<Schema, CodecError> {
        if !authorized {
            return Err(CodecError::UnauthorizedRefresh);
        }
        if !(url.starts_with("http://127.0.0.1") || url.starts_with("http://localhost")) {
            return Err(CodecError::RemoteRegistry);
        }
        let started = Instant::now();
        let text = ureq_get(url)?;
        if started.elapsed() > FETCH_BUDGET {
            return Err(CodecError::FetchTimeout);
        }
        let schema = schema_from_json(&text)?;
        self.insert(source, schema.clone());
        Ok(schema)
    }

    pub fn remember_miss(&mut self, source: &str, hash: &str) {
        self.misses
            .insert((source.to_string(), hash.to_string()), Instant::now());
    }

    pub fn decode_lane(
        &mut self,
        lane: &str,
        source: &str,
        hash: &str,
        bytes: &[u8],
    ) -> Result<crate::types::Normalized, CodecError> {
        let schema = match self.get(source, hash) {
            Ok(schema) => schema.clone(),
            Err(_) => {
                self.remember_miss(source, hash);
                return Err(CodecError::LaneBlocked(lane.to_string()));
            }
        };
        crate::json::decode_json(&schema, bytes)
    }
}

fn schema_from_json(text: &str) -> Result<Schema, CodecError> {
    let value: serde_json::Value = serde_json::from_str(text).map_err(|_| CodecError::Malformed)?;
    let object = value.as_object().ok_or(CodecError::Malformed)?;
    let name = object
        .get("name")
        .and_then(serde_json::Value::as_str)
        .ok_or(CodecError::Malformed)?;
    let fields = object
        .get("fields")
        .and_then(serde_json::Value::as_array)
        .ok_or(CodecError::Malformed)?;
    let mut specs = Vec::new();
    for field in fields {
        let item = field.as_object().ok_or(CodecError::Malformed)?;
        specs.push(crate::schema::FieldSpec {
            id: item
                .get("id")
                .and_then(serde_json::Value::as_u64)
                .ok_or(CodecError::Malformed)? as u16,
            name: item
                .get("name")
                .and_then(serde_json::Value::as_str)
                .ok_or(CodecError::Malformed)?
                .to_string(),
            required: item
                .get("required")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(true),
            default: item.get("default").cloned(),
            kind: match item.get("kind").and_then(serde_json::Value::as_str) {
                Some("bool") => crate::schema::FieldKind::Bool,
                Some("int") => crate::schema::FieldKind::Int,
                Some("text") => crate::schema::FieldKind::Text,
                Some("decimal") => crate::schema::FieldKind::Decimal {
                    scale: item
                        .get("scale")
                        .and_then(serde_json::Value::as_u64)
                        .ok_or(CodecError::Malformed)? as u32,
                },
                Some("enum") => crate::schema::FieldKind::Enum {
                    values: item
                        .get("values")
                        .and_then(serde_json::Value::as_array)
                        .ok_or(CodecError::Malformed)?
                        .iter()
                        .map(|value| {
                            value
                                .as_str()
                                .map(str::to_string)
                                .ok_or(CodecError::Malformed)
                        })
                        .collect::<Result<Vec<_>, _>>()?,
                },
                _ => return Err(CodecError::Malformed),
            },
        });
    }
    Ok(Schema::pin(name, specs))
}

fn ureq_get(url: &str) -> Result<String, CodecError> {
    let host_port = url
        .trim_start_matches("http://")
        .split('/')
        .next()
        .ok_or(CodecError::Malformed)?;
    let path = url
        .find('/')
        .and_then(|index| {
            url[index + 2..]
                .find('/')
                .map(|offset| &url[index + 2 + offset..])
        })
        .unwrap_or("/");
    let mut stream = std::net::TcpStream::connect_timeout(
        &host_port
            .parse()
            .or_else(|_| {
                format!("{host_port}:80")
                    .parse()
                    .map_err(|_| CodecError::Malformed)
            })
            .map_err(|_| CodecError::Malformed)?,
        FETCH_BUDGET,
    )
    .map_err(|_| CodecError::FetchTimeout)?;
    stream
        .set_read_timeout(Some(FETCH_BUDGET))
        .map_err(|_| CodecError::FetchTimeout)?;
    stream
        .set_write_timeout(Some(FETCH_BUDGET))
        .map_err(|_| CodecError::FetchTimeout)?;
    use std::io::{Read, Write};
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: {host_port}\r\nConnection: close\r\n\r\n"
    )
    .map_err(|_| CodecError::FetchTimeout)?;
    let mut body = String::new();
    stream
        .read_to_string(&mut body)
        .map_err(|_| CodecError::FetchTimeout)?;
    body.split("\r\n\r\n")
        .nth(1)
        .map(str::to_string)
        .ok_or(CodecError::Malformed)
}
