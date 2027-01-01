//! Offline source generation. Identifier restrictions in the manifest and
//! compiled sidecar exclude source fragments, markup and control characters.
use super::{Codec, Column, Kind, Layout, Result};
use crate::Error;
use std::fmt::Write as _;

impl Column {
    pub(super) fn type_name(&self) -> String {
        let mut name = self.name.clone();
        name[..1].make_ascii_uppercase();
        name
    }
}

impl Layout {
    pub fn sbe_xml(&self) -> Result<String> {
        if !self.supports(Codec::Sbe) {
            return Err(Error::Reader);
        }
        let d = &self.sidecar;
        let mut xml = format!(
            r#"<?xml version="1.0" encoding="UTF-8"?>
<sbe:messageSchema xmlns:sbe="http://fixprotocol.io/2016/sbe" package="org.volts.sbe" id="{}" version="{}" byteOrder="littleEndian">
  <types>
    <composite name="messageHeader">
      <type name="blockLength" primitiveType="uint16"/>
      <type name="templateId" primitiveType="uint16"/>
      <type name="schemaId" primitiveType="uint16"/>
      <type name="version" primitiveType="uint16"/>
    </composite>
"#,
            d.schema_id, d.layout_version
        );
        for (col, field) in self.fields().iter().zip(&self.columns) {
            let name = col.type_name();
            let declaration = match field.kind {
                Kind::String => format!(
                    r#"primitiveType="char" length="{}" characterEncoding="US-ASCII""#,
                    col.width
                ),
                Kind::Uint64 => format!(r#"primitiveType="uint64" maxValue="{}""#, u64::MAX),
                Kind::Int64 | Kind::TimestampNs if col.exclude_signed_min => {
                    r#"primitiveType="int64""#.into()
                }
                Kind::Int64 | Kind::TimestampNs => {
                    format!(r#"primitiveType="int64" minValue="{}""#, i64::MIN)
                }
                Kind::Decimal => {
                    let max = 10_i64.pow(u32::from(field.precision.unwrap())) - 1;
                    format!(
                        r#"primitiveType="int64" minValue="-{max}" maxValue="{max}" description="Scale {}""#,
                        field.scale.unwrap()
                    )
                }
                Kind::Boolean => r#"primitiveType="uint8" maxValue="1""#.into(),
                Kind::Enum => {
                    writeln!(xml, r#"    <enum name="{name}" encodingType="uint8">"#).unwrap();
                    for c in &col.codes {
                        writeln!(
                            xml,
                            r#"      <validValue name="{}">{}</validValue>"#,
                            c.label, c.code
                        )
                        .unwrap();
                    }
                    xml.push_str("    </enum>\n");
                    continue;
                }
            };
            writeln!(xml, r#"    <type name="{name}" {declaration}/>"#).unwrap();
        }
        xml.push_str("  </types>\n");
        writeln!(
            xml,
            r#"  <sbe:message name="{}" id="{}" blockLength="{}">"#,
            d.message, d.template_id, d.block_length
        )
        .unwrap();
        for col in self.fields() {
            writeln!(
                xml,
                r#"    <field name="{}" id="{}" type="{}" offset="{}"/>"#,
                col.name,
                col.id,
                col.type_name(),
                col.offset
            )
            .unwrap();
        }
        xml.push_str("  </sbe:message>\n</sbe:messageSchema>\n");
        Ok(xml)
    }

    pub fn proto(&self) -> Result<String> {
        if !self.supports(Codec::Protobuf) {
            return Err(Error::Reader);
        }
        // Only the two originally published ACME bindings share quote.proto.
        // Qualify every other layout, even a byte-compatible new generation.
        // Package names affect generated symbols and descriptor pools only.
        let package = match self.fingerprint() {
            "e02f84bc83c5a7d47e3e7fb73419cdf566cea2d5b54c9d750bd1b797def2ffc8"
            | "fb8ca7f83dd3c1358c75490fa11cfd94369910091c24ebe8d511aa2d87c6af6d" => {
                "org.volts.protobuf".to_owned()
            }
            fingerprint => format!("org.volts.protobuf.layout_{fingerprint}"),
        };
        let mut source = format!(
            "syntax = \"proto2\";\npackage {package};\n\nmessage {} {{\n",
            self.sidecar.message
        );
        for col in self.fields().iter().filter(|f| !f.codes.is_empty()) {
            writeln!(source, "  enum {} {{", col.type_name()).unwrap();
            for c in &col.codes {
                writeln!(source, "    {} = {};", c.label, c.code).unwrap();
            }
            source.push_str("  }\n");
        }
        for (col, field) in self.fields().iter().zip(&self.columns) {
            let ty = match field.kind {
                Kind::Boolean => "bool".into(),
                Kind::String => "string".into(),
                Kind::Uint64 => "fixed64".into(),
                Kind::Int64 | Kind::TimestampNs | Kind::Decimal => "sfixed64".into(),
                Kind::Enum => col.type_name(),
            };
            write!(source, "  required {ty} {} = {};", col.name, col.id).unwrap();
            if let Some(scale) = col.scale {
                write!(source, " // Scale {scale}").unwrap();
            }
            source.push('\n');
        }
        source.push_str("}\n");
        Ok(source)
    }
}
