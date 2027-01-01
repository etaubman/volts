//! Codec and schema pipeline for Connect. JSON numbers keep their original scale.

mod avro;
mod json;
mod protobuf;
mod registry;
mod schema;
mod types;

pub use avro::{decode_avro, encode_avro};
pub use json::{decode_json, MAX_BYTES, MAX_DEPTH};
pub use protobuf::{decode_protobuf, encode_protobuf};
pub use registry::Registry;
pub use schema::{mutation_identity, order_schema, FieldKind, FieldSpec, Schema};
pub use types::{CodecError, Decimal, Field, Normalized, TimeUnit};
