use std::collections::HashMap;

use crate::schema::Schema;
use crate::types::CodecError;

#[derive(Debug, Default)]
pub struct Registry {
    schemas: HashMap<(String, String), Schema>,
}

impl Registry {
    pub fn insert(&mut self, source: &str, schema: Schema) {
        self.schemas
            .insert((source.to_string(), schema.hash.clone()), schema);
    }

    pub fn get(&self, source: &str, hash: &str) -> Result<&Schema, CodecError> {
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

    pub fn decode_lane(
        &self,
        lane: &str,
        source: &str,
        hash: &str,
        bytes: &[u8],
    ) -> Result<crate::types::Normalized, CodecError> {
        let schema = self
            .get(source, hash)
            .map_err(|_| CodecError::LaneBlocked(lane.to_string()))?;
        crate::json::decode_json(schema, bytes)
    }
}
