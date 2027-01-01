//! Codec and schema pipeline for Connect. JSON numbers keep their original scale.

mod avro;
mod json;
mod mapping;
mod protobuf;
mod registry;
mod schema;
mod types;

pub use avro::{
    decode_avro, decode_avro_container, decode_avro_record, encode_avro, encode_avro_container,
    encode_avro_writer, AvroField, AvroKind, AvroSchema,
};
pub use json::{decode_json, MAX_BYTES, MAX_DEPTH};
pub use mapping::Mapping;
pub use protobuf::{
    decode_protobuf, decode_protobuf_with, encode_protobuf, encode_protobuf_with, ProtoDescriptor,
};
pub use registry::Registry;
pub use schema::{mutation_identity, order_schema, parse_utc_nanos, FieldKind, FieldSpec, Schema};
pub use types::{CodecError, Decimal, Field, Normalized, TimeUnit};
