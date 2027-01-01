mod generate;
use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use volts_schema::manifest::{Compiled, Field, Kind};

pub(crate) const MAX_FIELDS: usize = 128;
const MAX_DESCRIPTORS: usize = 10_000;
const MAX_SIDECAR: usize = 65_536;
const MAX_BLOCK: usize = 60 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Codec {
    #[default]
    Json,
    Sbe,
    Protobuf,
}

/// Connection-independent identity. Session handles must never replace this
/// tuple in a catalog, checkpoint, or persistent record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Binding {
    pub profile_version: u16,
    pub codec: Codec,
    pub topic: String,
    pub generation: u64,
    pub schema_id: u16,
    pub template_id: u16,
    pub layout_version: u16,
    pub fingerprint: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Sidecar {
    profile_version: u16,
    topic: String,
    generation: u64,
    manifest_hash: String,
    schema_id: u16,
    template_id: u16,
    layout_version: u16,
    message: String,
    byte_order: String,
    block_length: u16,
    codecs: Vec<Codec>,
    fields: Vec<Column>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Code {
    pub label: String,
    pub code: u8,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Column {
    pub name: String,
    pub id: u16,
    pub offset: u16,
    pub width: u16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scale: Option<u8>,
    /// SBE primitive int64 reserves MIN by default. Opt into that narrower
    /// domain explicitly and include it in the layout fingerprint.
    #[serde(
        default,
        rename = "excludeSignedMin",
        skip_serializing_if = "std::ops::Not::not"
    )]
    pub exclude_signed_min: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub codes: Vec<Code>,
}

impl Sidecar {
    fn parse(raw: &[u8]) -> Result<Self> {
        if raw.len() > MAX_SIDECAR {
            return Err(Error::Layout("sidecar exceeds 64 KiB".into()));
        }
        serde_json::from_slice(raw).map_err(|e| Error::Layout(e.to_string()))
    }

    fn check(&mut self, schema: &Compiled) -> Result<()> {
        let spec = schema.manifest();
        if self.profile_version != 1 || self.byte_order != "littleEndian" {
            return Err(Error::Layout("expected littleEndian profile 1".into()));
        }
        if self.generation == 0
            || self.layout_version == u16::MAX
            || [self.schema_id, self.template_id]
                .iter()
                .any(|id| !(1..u16::MAX).contains(id))
        {
            return Err(Error::Layout(
                "reserved generation, schema, template or version".into(),
            ));
        }
        if !matches!(
            self.codecs.as_slice(),
            [Codec::Sbe]
                | [Codec::Protobuf]
                | [Codec::Sbe, Codec::Protobuf]
                | [Codec::Protobuf, Codec::Sbe]
        ) {
            return Err(Error::Layout("expected distinct native codecs".into()));
        }
        if self.topic != spec.topic || self.manifest_hash != schema.hash() {
            return Err(Error::Layout("topic or manifestHash mismatch".into()));
        }
        if !type_name(&self.message) || self.message == "MessageHeader" {
            return Err(Error::Layout("invalid or reserved message name".into()));
        }
        if self.fields.len() != spec.fields.len() || self.fields.len() > MAX_FIELDS {
            return Err(Error::Layout(
                "expected one mapping per manifest field".into(),
            ));
        }
        if !(1..=MAX_BLOCK).contains(&usize::from(self.block_length)) {
            return Err(Error::Layout("blockLength outside 1..61440".into()));
        }

        self.fields.sort_unstable_by_key(|f| f.offset);
        let mut names = BTreeSet::new();
        let mut end = 0;
        let mut prev_id = 0;
        // A future presence map needs a distinct version. Report *all*
        // ambiguous fields so an operator can correct the mapping at once.
        let ambiguous: Vec<_> = spec
            .fields
            .iter()
            .filter(|(_, f)| !f.required || f.nullable)
            .map(|(name, _)| format!("fields.{name}"))
            .collect();
        if !ambiguous.is_empty() {
            return Err(Error::Layout(format!(
                "{}: no exact presence mapping for optional or nullable fields",
                ambiguous.join(", ")
            )));
        }
        let protobuf = self.codecs.contains(&Codec::Protobuf);
        let mut proto_names = BTreeSet::new();
        for col in &mut self.fields {
            let fail =
                |why: &str| Error::Layout(format!("fields.{} (id {}): {why}", col.name, col.id));
            let Some(field) = spec.fields.get(&col.name) else {
                return Err(fail("undeclared field"));
            };
            if !names.insert(col.name.as_str())
                || col.name.eq_ignore_ascii_case("MessageHeader")
                || col.name.eq_ignore_ascii_case(&self.message)
            {
                return Err(fail("duplicate or reserved name"));
            }
            if col.id <= prev_id || col.id == u16::MAX || (19_000..20_000).contains(&col.id) {
                return Err(fail(
                    "IDs must increase with offsets and exclude reserved IDs",
                ));
            }
            prev_id = col.id;
            if col.offset != end || col.width == 0 {
                return Err(fail("overlapping, empty or non-contiguous field"));
            }
            end = col
                .offset
                .checked_add(col.width)
                .ok_or_else(|| fail("width overflow"))?;
            if col.exclude_signed_min && !matches!(field.kind, Kind::Int64 | Kind::TimestampNs) {
                return Err(fail(
                    "excludeSignedMin requires a signed int64 or timestamp",
                ));
            }
            if col.scale != field.scale || field.precision.is_some_and(|p| p > 18) {
                return Err(fail("scale mismatch or precision above 18"));
            }
            let expected = match field.kind {
                Kind::Enum | Kind::Boolean => 1,
                Kind::String => field
                    .max_length
                    .ok_or_else(|| fail("bounded string required"))?,
                _ => 8,
            };
            if usize::from(col.width) != expected {
                return Err(fail("width differs from manifest mapping"));
            }
            // Nested enum constants share the enclosing message namespace
            // under proto2 scoping rules.
            if protobuf && field.kind == Kind::Enum && !proto_names.insert(col.type_name()) {
                return Err(fail("duplicate Protobuf enum symbol"));
            }
            let mut labels = BTreeSet::new();
            col.codes.sort_unstable_by_key(|code| code.code);
            let mut prev = 0;
            for code in &col.codes {
                if code.code <= prev
                    || code.code == u8::MAX
                    || !type_name(&code.label)
                    || code.label == "NULL_VAL"
                    || (protobuf && !proto_names.insert(code.label.clone()))
                    || !labels.insert(&code.label)
                {
                    return Err(fail("invalid or duplicate enum label/code"));
                }
                prev = code.code;
            }
            if !labels.into_iter().eq(field.values.iter().flatten()) {
                return Err(fail("enum codes differ from manifest"));
            }
        }
        if end != self.block_length {
            return Err(Error::Layout(
                "blockLength differs from mapped bytes".into(),
            ));
        }
        Ok(())
    }
}

fn type_name(name: &str) -> bool {
    name.as_bytes().first().is_some_and(u8::is_ascii_uppercase)
        && name.len() <= 96
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

/// Immutable, fully checked layout. Ordinals and decoded field types are
/// local to this layout, including the generation and canonical topic.
#[derive(Debug)]
pub struct Layout {
    schema: Arc<Compiled>,
    sidecar: Sidecar,
    fingerprint: String,
    pub(crate) key: usize,
    pub(crate) columns: Vec<Field>,
    pub(crate) header: [u8; 8],
}

impl Layout {
    pub fn sidecar_topic(raw: &[u8]) -> Result<String> {
        Ok(Sidecar::parse(raw)?.topic)
    }

    pub fn compile(schema: Arc<Compiled>, raw: &[u8]) -> Result<Self> {
        let mut sidecar = Sidecar::parse(raw)?;
        sidecar.check(&schema)?;
        let normalized =
            serde_json::to_string(&sidecar).map_err(|e| Error::Layout(e.to_string()))?;
        let fingerprint = volts_schema::digest_strings(&["volts-codec/v1\0", &normalized]);
        let spec = schema.manifest();
        let key = sidecar
            .fields
            .iter()
            .position(|f| f.name == spec.key)
            .ok_or_else(|| Error::Layout("missing key".into()))?;
        let columns = sidecar
            .fields
            .iter()
            .map(|col| spec.fields[&col.name].clone())
            .collect();
        let mut header = [0; 8];
        for (out, value) in header.chunks_exact_mut(2).zip([
            sidecar.block_length,
            sidecar.template_id,
            sidecar.schema_id,
            sidecar.layout_version,
        ]) {
            out.copy_from_slice(&value.to_le_bytes());
        }
        Ok(Self {
            schema,
            sidecar,
            fingerprint,
            key,
            columns,
            header,
        })
    }

    pub fn topic(&self) -> &str {
        &self.sidecar.topic
    }
    pub fn generation(&self) -> u64 {
        self.sidecar.generation
    }
    pub fn fingerprint(&self) -> &str {
        &self.fingerprint
    }
    pub fn schema_id(&self) -> u16 {
        self.sidecar.schema_id
    }
    pub fn template_id(&self) -> u16 {
        self.sidecar.template_id
    }
    pub fn version(&self) -> u16 {
        self.sidecar.layout_version
    }
    pub fn schema(&self) -> &Compiled {
        &self.schema
    }
    pub fn supports(&self, codec: Codec) -> bool {
        codec == Codec::Json || self.sidecar.codecs.contains(&codec)
    }
    pub fn canonical(&self) -> Codec {
        self.sidecar.codecs[0]
    }
    pub fn field(&self, name: &str) -> Option<usize> {
        self.fields().iter().position(|f| f.name == name)
    }
    pub fn field_name(&self, ordinal: usize) -> Option<&str> {
        self.fields().get(ordinal).map(|f| f.name.as_str())
    }
    pub fn block_length(&self) -> u16 {
        self.sidecar.block_length
    }
    pub(crate) fn fields(&self) -> &[Column] {
        &self.sidecar.fields
    }

    pub fn binding(&self, codec: Codec) -> Result<Binding> {
        if !self.supports(codec) {
            return Err(Error::Reader);
        }
        Ok(Binding {
            profile_version: 1,
            codec,
            topic: self.topic().to_owned(),
            generation: self.generation(),
            schema_id: self.schema_id(),
            template_id: self.template_id(),
            layout_version: self.version(),
            fingerprint: self.fingerprint.clone(),
        })
    }

    /// Stable offline report, including the normalized descriptor used to
    /// compute the fingerprint. Do not send this to untrusted peers.
    pub fn report(&self) -> serde_json::Value {
        serde_json::json!({"fingerprint":self.fingerprint,"descriptor":self.sidecar})
    }
}

/// One active layout per canonical name. The broker must canonicalize aliases
/// and check effective policy *before* disclosing any identity information.
#[derive(Clone, Debug, Default)]
pub struct Registry(BTreeMap<String, Arc<Layout>>);

impl Registry {
    pub fn new(layouts: impl IntoIterator<Item = Arc<Layout>>) -> Result<Self> {
        let mut items = BTreeMap::new();
        let mut templates = BTreeSet::new();
        for layout in layouts {
            if items.len() == MAX_DESCRIPTORS {
                return Err(Error::Layout("too many layouts".into()));
            }
            if !templates.insert((layout.schema_id(), layout.version(), layout.template_id())) {
                return Err(Error::Layout(
                    "duplicate template ID for schema/version".into(),
                ));
            }
            if items.insert(layout.topic().to_owned(), layout).is_some() {
                return Err(Error::Layout("duplicate topic".into()));
            }
        }
        Ok(Self(items))
    }

    pub fn iter(&self) -> impl Iterator<Item = &Arc<Layout>> {
        self.0.values()
    }
    pub fn get(&self, topic: &str) -> Option<&Arc<Layout>> {
        self.0.get(topic)
    }
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn resolve(&self, key: &Binding) -> Result<&Arc<Layout>> {
        self.get(&key.topic)
            .filter(|d| {
                key.profile_version == 1
                    && d.supports(key.codec)
                    && d.generation() == key.generation
                    && d.schema_id() == key.schema_id
                    && d.template_id() == key.template_id
                    && d.version() == key.layout_version
                    && d.fingerprint() == key.fingerprint
            })
            .ok_or(Error::Reader)
    }
}
