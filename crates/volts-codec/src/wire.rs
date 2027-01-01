use crate::{
    layout::{Column, MAX_FIELDS},
    scalar::ascii,
    Codec, Error, Layout, Result, Scalar,
};
use serde_json::Value;
use std::{collections::BTreeSet, sync::Arc};
use volts_schema::manifest::{Field, Kind};

/// Validated borrowed business record. The fixed index is used only for the
/// variable offsets in Protobuf. A native view never owns a JSON document.
#[derive(Clone, Copy, Debug)]
pub struct View<'a> {
    layout: &'a Layout,
    codec: Codec,
    bytes: &'a [u8],
    positions: [u16; MAX_FIELDS],
    key: &'a str,
}

impl<'a> View<'a> {
    pub fn codec(&self) -> Codec {
        self.codec
    }
    pub fn key(&self) -> &'a str {
        self.key
    }
    pub fn bytes(&self) -> &'a [u8] {
        self.bytes
    }
    pub fn layout(&self) -> &'a Layout {
        self.layout
    }

    /// Copy once when crossing an asynchronous lifetime boundary.
    pub fn shared_bytes(&self) -> Arc<[u8]> {
        Arc::from(self.bytes)
    }

    pub fn get(&self, name: &str) -> Option<Scalar<'a>> {
        self.at(self.layout.field(name)?)
    }

    pub fn at(&self, ordinal: usize) -> Option<Scalar<'a>> {
        let col = self.layout.fields().get(ordinal)?;
        let field = &self.layout.columns[ordinal];
        let at = if self.codec == Codec::Sbe {
            8 + usize::from(col.offset)
        } else {
            usize::from(self.positions[ordinal])
        };
        let mut input = &self.bytes[at..];
        read_value(self.codec, col, field, &mut input).ok()
    }

    /// Must run against the current image at the topic owner, after any
    /// concurrent commits and before installing the replacement.
    pub fn check_previous(&self, previous: View<'_>) -> Result<()> {
        if self.layout.fingerprint() != previous.layout.fingerprint() {
            return Err(Error::Reader);
        }
        if self
            .layout
            .columns
            .iter()
            .enumerate()
            .any(|(i, field)| field.immutable && self.at(i) != previous.at(i))
        {
            return Err(Error::Immutable);
        }
        Ok(())
    }

    fn json_if(&self, include: impl Fn(&str) -> bool) -> Value {
        Value::Object(
            self.layout
                .fields()
                .iter()
                .enumerate()
                .filter_map(|(i, col)| {
                    if !include(&col.name) {
                        return None;
                    }
                    Some((col.name.clone(), self.at(i)?.to_json()?))
                })
                .collect(),
        )
    }

    pub fn to_json(&self) -> Value {
        self.json_if(|_| true)
    }
    pub fn to_json_selected(&self, fields: &BTreeSet<String>) -> Value {
        self.json_if(|name| fields.contains(name))
    }

    pub fn encode(&self, codec: Codec) -> Result<Vec<u8>> {
        if codec == self.codec {
            return Ok(self.bytes.to_vec());
        }
        self.layout.encode(codec, |i| self.at(i))
    }

    pub fn encode_into(&self, codec: Codec, out: &mut [u8]) -> Result<usize> {
        if codec == self.codec {
            out.get_mut(..self.bytes.len())
                .ok_or(Error::Capacity)?
                .copy_from_slice(self.bytes);
            return Ok(self.bytes.len());
        }
        self.layout.encode_into(codec, |i| self.at(i), out)
    }
}

fn wire_type(kind: &Kind) -> u32 {
    match kind {
        Kind::Boolean | Kind::Enum => 0, // varint
        Kind::String => 2,               // length-delimited
        _ => 1,                          // fixed64, sfixed64
    }
}

fn take<'a>(input: &mut &'a [u8], count: usize) -> Result<&'a [u8]> {
    let (head, tail) = input.split_at_checked(count).ok_or(Error::Record)?;
    *input = tail;
    Ok(head)
}

// All accepted tags, lengths and enum codes fit in three bytes. Reject
// overlong encodings even if a generic parser would accept them.
fn varint(input: &mut &[u8]) -> Result<u32> {
    let mut value = 0;
    for shift in [0, 7, 14] {
        let byte = take(input, 1)?[0];
        value |= u32::from(byte & 0x7f) << shift;
        if byte < 128 {
            if shift != 0 && byte == 0 {
                return Err(Error::Record);
            }
            return Ok(value);
        }
    }
    Err(Error::Record)
}

fn read_value<'a>(
    codec: Codec,
    col: &'a Column,
    field: &Field,
    input: &mut &'a [u8],
) -> Result<Scalar<'a>> {
    let protobuf = codec == Codec::Protobuf;
    let width = usize::from(col.width);
    Ok(match field.kind {
        Kind::String => {
            let bytes = if protobuf {
                let len = varint(input)? as usize;
                if len > width {
                    return Err(Error::Record);
                }
                take(input, len)?
            } else {
                let fixed = take(input, width)?;
                let len = fixed.iter().position(|&b| b == 0).unwrap_or(width);
                if fixed[len..].iter().any(|&b| b != 0) {
                    return Err(Error::Record);
                }
                &fixed[..len]
            };
            Scalar::Text(ascii(bytes)?)
        }
        Kind::Boolean | Kind::Enum => {
            let value = if protobuf {
                u8::try_from(varint(input)?).map_err(|_| Error::Record)?
            } else {
                take(input, 1)?[0]
            };
            if field.kind == Kind::Boolean {
                Scalar::Bool(match value {
                    0 => false,
                    1 => true,
                    _ => return Err(Error::Record),
                })
            } else {
                let code = col
                    .codes
                    .binary_search_by_key(&value, |c| c.code)
                    .map_err(|_| Error::Record)?;
                Scalar::Text(&col.codes[code].label)
            }
        }
        Kind::Uint64 => Scalar::Uint(u64::from_le_bytes(take(input, 8)?.try_into().unwrap())),
        Kind::Int64 | Kind::TimestampNs => {
            let n = i64::from_le_bytes(take(input, 8)?.try_into().unwrap());
            if col.exclude_signed_min && n == i64::MIN {
                return Err(Error::Record);
            }
            Scalar::Int(n)
        }
        Kind::Decimal => {
            let n = i64::from_le_bytes(take(input, 8)?.try_into().unwrap());
            if n.unsigned_abs() >= 10_u64.pow(u32::from(field.precision.unwrap())) {
                return Err(Error::Record);
            }
            Scalar::Decimal(n, field.scale.unwrap())
        }
    })
}

impl Layout {
    /// Validate the complete body before exposing a view. Protobuf never
    /// consults an SBE header or uses an SBE round trip as a validator.
    pub fn decode<'a>(&'a self, codec: Codec, bytes: &'a [u8]) -> Result<View<'a>> {
        self.require_native(codec)?;
        let mut input = bytes;
        if codec == Codec::Sbe {
            if input.len() != 8 + usize::from(self.block_length())
                || take(&mut input, 8)? != self.header
            {
                return Err(Error::Record);
            }
        } else if bytes.len() > u16::MAX as usize {
            return Err(Error::Record);
        }
        let mut view = View {
            layout: self,
            codec,
            bytes,
            positions: [0; MAX_FIELDS],
            key: "",
        };
        for (i, (col, field)) in self.fields().iter().zip(&self.columns).enumerate() {
            if codec == Codec::Protobuf {
                // Canonical proto2 subset: every required field exactly once
                // in ID order. Rejects unknown fields and wrong wire types.
                if varint(&mut input)? != (u32::from(col.id) << 3 | wire_type(&field.kind)) {
                    return Err(Error::Record);
                }
                view.positions[i] = (bytes.len() - input.len()) as u16;
            }
            let value = read_value(codec, col, field, &mut input)?;
            if i == self.key {
                let Scalar::Text(key) = value else {
                    return Err(Error::Record);
                };
                if key.is_empty() {
                    return Err(Error::Record);
                }
                view.key = key;
            }
        }
        if !input.is_empty() {
            return Err(Error::Record);
        }
        Ok(view)
    }

    fn require_native(&self, codec: Codec) -> Result<()> {
        if codec == Codec::Json || !self.supports(codec) {
            Err(Error::Reader)
        } else {
            Ok(())
        }
    }

    fn json_values<'a>(&self, key: &str, data: &'a Value) -> Result<[Scalar<'a>; MAX_FIELDS]> {
        self.schema()
            .validate(key, data, None)
            .map_err(|_| Error::Record)?;
        let mut values = [Scalar::Missing; MAX_FIELDS];
        for (i, col) in self.fields().iter().enumerate() {
            values[i] = self.literal(i, &data[&col.name])?;
        }
        Ok(values)
    }

    pub fn from_json(&self, codec: Codec, key: &str, data: &Value) -> Result<Vec<u8>> {
        self.require_native(codec)?;
        let values = self.json_values(key, data)?;
        self.encode(codec, |i| Some(values[i]))
    }

    pub fn from_json_into(
        &self,
        codec: Codec,
        key: &str,
        data: &Value,
        out: &mut [u8],
    ) -> Result<usize> {
        self.require_native(codec)?;
        let values = self.json_values(key, data)?;
        self.encode_into(codec, |i| Some(values[i]), out)
    }

    fn encode<'a>(
        &self,
        codec: Codec,
        value: impl Fn(usize) -> Option<Scalar<'a>>,
    ) -> Result<Vec<u8>> {
        let mut bytes = vec![0; self.encoded_len(codec, &value)?];
        self.write(codec, value, &mut bytes)?;
        Ok(bytes)
    }

    fn encode_into<'a>(
        &self,
        codec: Codec,
        value: impl Fn(usize) -> Option<Scalar<'a>>,
        out: &mut [u8],
    ) -> Result<usize> {
        let len = self.encoded_len(codec, &value)?;
        self.write(codec, value, out.get_mut(..len).ok_or(Error::Capacity)?)?;
        Ok(len)
    }

    fn encoded_len<'a>(
        &self,
        codec: Codec,
        value: impl Fn(usize) -> Option<Scalar<'a>>,
    ) -> Result<usize> {
        self.require_native(codec)?;
        if codec == Codec::Sbe {
            return Ok(8 + usize::from(self.block_length()));
        }
        self.emit(codec, value, &mut Output::default())
    }

    fn write<'a>(
        &self,
        codec: Codec,
        value: impl Fn(usize) -> Option<Scalar<'a>>,
        bytes: &mut [u8],
    ) -> Result<()> {
        self.emit(
            codec,
            value,
            &mut Output {
                bytes: Some(bytes),
                pos: 0,
            },
        )?;
        Ok(())
    }

    fn emit<'a>(
        &self,
        codec: Codec,
        value: impl Fn(usize) -> Option<Scalar<'a>>,
        out: &mut Output,
    ) -> Result<usize> {
        let protobuf = codec == Codec::Protobuf;
        if !protobuf {
            out.put(&self.header)?;
        }
        for (i, (col, field)) in self.fields().iter().zip(&self.columns).enumerate() {
            if protobuf {
                out.varint(u32::from(col.id) << 3 | wire_type(&field.kind))?;
            }
            match value(i).ok_or(Error::Record)? {
                Scalar::Text(label) if field.kind == Kind::Enum => {
                    let code = col
                        .codes
                        .iter()
                        .find(|v| v.label == label)
                        .ok_or(Error::Record)?
                        .code;
                    if protobuf {
                        out.varint(u32::from(code))?;
                    } else {
                        out.put(&[code])?;
                    }
                }
                Scalar::Text(text) => {
                    if protobuf {
                        out.varint(text.len() as u32)?;
                    }
                    out.put(text.as_bytes())?;
                    if !protobuf {
                        out.zero(usize::from(col.width) - text.len())?;
                    }
                }
                Scalar::Bool(b) => out.put(&[u8::from(b)])?,
                Scalar::Uint(n) => out.put(&n.to_le_bytes())?,
                Scalar::Int(n) | Scalar::Decimal(n, _) => out.put(&n.to_le_bytes())?,
                Scalar::Missing | Scalar::Null => return Err(Error::Record),
            }
        }
        Ok(out.pos)
    }
}

#[derive(Default)]
struct Output<'a> {
    bytes: Option<&'a mut [u8]>,
    pos: usize,
}

impl Output<'_> {
    fn reserve(&mut self, n: usize) -> Result<Option<&mut [u8]>> {
        let start = self.pos;
        self.pos = start.checked_add(n).ok_or(Error::Capacity)?;
        self.bytes
            .as_deref_mut()
            .map(|b| b.get_mut(start..self.pos).ok_or(Error::Capacity))
            .transpose()
    }

    fn put(&mut self, data: &[u8]) -> Result<()> {
        if let Some(buf) = self.reserve(data.len())? {
            buf.copy_from_slice(data);
        }
        Ok(())
    }

    fn zero(&mut self, n: usize) -> Result<()> {
        if let Some(buf) = self.reserve(n)? {
            buf.fill(0);
        }
        Ok(())
    }

    fn varint(&mut self, mut n: u32) -> Result<()> {
        while n >= 128 {
            self.put(&[(n as u8) | 0x80])?;
            n >>= 7;
        }
        self.put(&[n as u8])
    }
}
