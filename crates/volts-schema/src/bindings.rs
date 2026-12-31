//! Deterministic topic bindings. The schema and fixture bundle accompanies every language.
use crate::manifest::{Compiled, Field, Kind};
use serde_json::{json, Value};
use std::collections::BTreeMap;

pub const LANGUAGES: &[&str] = &["ts", "python", "rust", "java", "csharp", "go", "c", "cpp"];

fn pretty(data: &Value) -> String {
    let mut result = data.clone();
    result.sort_all_objects();
    serde_json::to_string_pretty(&result).unwrap() + "\n"
}

fn sample(field: &Field) -> Value {
    match field.kind {
        Kind::String => json!("A"),
        Kind::Boolean => json!(true),
        Kind::Enum => json!(field.values.as_ref().unwrap()[0]),
        Kind::Uint64 | Kind::Int64 => json!("9007199254740993"),
        Kind::TimestampNs => json!("1710000000123456789"),
        Kind::Decimal => {
            let scale = field.scale.unwrap();
            let whole = match field.precision.unwrap() - scale {
                0 => "0",
                1 => "1",
                _ => "12",
            };
            let mut raw = whole.to_string();
            if scale > 0 {
                raw.push('.');
                raw.push_str(
                    &"340000"
                        .chars()
                        .chain(std::iter::repeat('0'))
                        .take(scale.into())
                        .collect::<String>(),
                );
            }
            json!(raw)
        }
    }
}

fn fixtures(schema: &Compiled) -> Value {
    let spec = schema.manifest();
    let mut full = json!({});
    let mut minimal = json!({});
    let mut nulls = json!({});
    for (name, f) in &spec.fields {
        full[name] = sample(f);
        if f.required {
            minimal[name] = sample(f);
        }
        nulls[name] = if f.nullable { Value::Null } else { sample(f) };
    }
    let mut invalid = Vec::new();
    let mut escaped = full.clone();
    let mut wrong_key = full.clone();
    wrong_key[&spec.key] = json!("B");
    invalid.push(wrong_key);
    for (name, f) in &spec.fields {
        if f.kind == Kind::String && name != &spec.key && f.max_length.unwrap_or(65536) >= 4 {
            escaped[name] = json!("\"\n\\V");
        }
        let more = match f.kind {
            Kind::Decimal => vec![
                json!("12.1e0"),
                json!("-0"),
                json!("1.234567890123456789012345678901234567890"),
                json!("0."),
            ],
            Kind::Uint64 | Kind::TimestampNs | Kind::Int64 => {
                vec![json!("-0"), json!("01"), json!("+3"), json!(23)]
            }
            _ => Vec::new(),
        };
        for bad in more {
            let mut row = full.clone();
            row[name] = bad;
            invalid.push(row);
        }
    }
    for (name, f) in &spec.fields {
        if f.required {
            let mut missing = full.clone();
            missing.as_object_mut().unwrap().remove(name);
            invalid.push(missing);
        }
        let mut bad = full.clone();
        bad[name] = match f.kind {
            Kind::String | Kind::Boolean => json!(42),
            Kind::Decimal => json!("12e-3"),
            Kind::Enum => json!("?"),
            _ => json!("18446744073709551616"),
        };
        invalid.push(bad);
    }
    json!({"topic":spec.topic,"schemaVersion":spec.schema_version,"key":"A","valid":[full,minimal,nulls,escaped],"invalid":invalid})
}

pub fn generate(
    schema: &Compiled,
    languages: &[String],
) -> anyhow::Result<BTreeMap<String, String>> {
    let mut files = BTreeMap::new();
    files.insert("schema.json".to_owned(), pretty(&schema.json_schema()));
    files.insert("fixtures.json".to_owned(), pretty(&fixtures(schema)));
    files.insert(
        "manifest.json".to_owned(),
        pretty(&serde_json::to_value(schema.manifest())?),
    );
    for language in languages {
        let (file, code) = match language.as_str() {
            "ts" => ("topic.ts", typescript(schema)),
            "python" => ("topic.py", python(schema)),
            "rust" => ("topic.rs", rust(schema)),
            "go" => ("topic.go", go(schema)),
            "java" => ("TopicRecord.java", managed(schema, true)),
            "csharp" => ("TopicRecord.cs", managed(schema, false)),
            "c" => ("topic.h", c_header(schema, false)),
            "cpp" => {
                files.insert(
                    "topic.h".to_owned(),
                    c_header(schema, false).replace("\r\n", "\n"),
                );
                ("topic.hpp", c_header(schema, true))
            }
            _ => anyhow::bail!("unsupported language {language}"),
        };
        files.insert(file.to_string(), code.replace("\r\n", "\n"));
    }
    anyhow::ensure!(
        files.values().all(|text| text.len() <= 8 * 1024 * 1024),
        "generated artifact exceeds 8 MiB"
    );
    let hashes = files
        .iter()
        .map(|(path, body)| (path, crate::digest_strings(&[body])))
        .collect::<BTreeMap<_, _>>();
    let version = json!({"compiler":1,"schema":schema.describe(),"files":hashes});
    files.insert(".volts-generated.json".to_string(), pretty(&version));
    Ok(files)
}

fn render(template: &str, schema: &Compiled, fields: &str) -> String {
    template
        .replace("@FIELDS@", fields)
        .replace("@TOPIC@", &schema.manifest().topic)
        .replace("@HASH@", schema.hash())
        .replace("@KEY@", &schema.manifest().key)
        .replace("@VERSION@", &schema.manifest().schema_version)
        .replace(
            "@RULES@",
            &serde_json::to_string(&schema.manifest().fields).unwrap(),
        )
}

fn typescript(schema: &Compiled) -> String {
    let mut fields = String::new();
    for (name, f) in &schema.manifest().fields {
        let ty = match f.kind {
            Kind::Boolean => "boolean".into(),
            Kind::String => "string".into(),
            Kind::Enum => f
                .values
                .as_ref()
                .unwrap()
                .iter()
                .map(|v| format!("{v:?}"))
                .collect::<Vec<_>>()
                .join(" | "),
            _ => format!("Exact<{name:?}>"),
        };
        let optional = if f.required { "" } else { "?" };
        let null = if f.nullable { " | null" } else { "" };
        fields.push_str(&format!("  readonly {name}{optional}: {ty}{null};\n"));
    }
    render(include_str!("bindings/topic.ts.in"), schema, &fields)
}

fn python(schema: &Compiled) -> String {
    let mut fields = String::new();
    for (name, f) in &schema.manifest().fields {
        let ty = match f.kind {
            Kind::String => "str".into(),
            Kind::Boolean => "bool".into(),
            Kind::Enum => format!(
                "Literal[{}]",
                f.values
                    .as_ref()
                    .unwrap()
                    .iter()
                    .map(|v| format!("{v:?}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            Kind::Decimal => "Decimal".into(),
            _ => "int".into(),
        };
        let null = if f.nullable { " | None" } else { "" };
        let missing = if f.required {
            ""
        } else {
            " | Missing = MISSING"
        };
        fields.push_str(&format!("    {name}: {ty}{null}{missing}\n"));
    }
    render(include_str!("bindings/topic.py.in"), schema, &fields)
}

fn rust(schema: &Compiled) -> String {
    let mut fields = String::new();
    let mut constructors = String::new();
    let mut members = String::new();
    for (name, f) in &schema.manifest().fields {
        let mut ty = match f.kind {
            Kind::Boolean => "bool".into(),
            Kind::String => "String".into(),
            Kind::TimestampNs | Kind::Int64 => "Signed".into(),
            Kind::Uint64 => "Unsigned".into(),
            Kind::Enum => format!("Label{name}"),
            Kind::Decimal => "Fixed".into(),
        };
        if f.kind == Kind::Enum {
            members.push_str(&format!("#[derive(Debug,Clone,PartialEq,Eq,serde::Serialize,serde::Deserialize)]\npub enum {ty} {{\n"));
            for (i, label) in f.values.as_ref().unwrap().iter().enumerate() {
                members.push_str(&format!("    #[serde(rename={label:?})]\n    Label{i},\n"));
            }
            members.push_str("}\n");
        }
        fields.push_str(&format!("    #[serde(rename={name:?})]\n"));
        if f.nullable {
            ty = format!("Option<{ty}>")
        }
        if !f.required {
            ty = format!("Option<{ty}>");
            fields.push_str("    #[serde(default,skip_serializing_if=\"Option::is_none\",deserialize_with=\"present\")]\n");
        }
        fields.push_str(&format!("    pub {name}: {ty},\n"));
        constructors.push_str(&format!(
            "    pub const {}: &str = {name:?};\n",
            name.to_ascii_uppercase()
        ));
    }
    render(include_str!("bindings/topic.rs.in"), schema, &fields)
        .replace("@LABELS@", &members)
        .replace("@PATHS@", &constructors)
        .replace(
            "@MANIFEST@",
            &serde_json::to_string(schema.manifest()).unwrap(),
        )
}

fn go(schema: &Compiled) -> String {
    let mut fields = String::new();
    let mut read = String::new();
    let mut write = String::new();
    for (name, f) in &schema.manifest().fields {
        let ty = if f.kind == Kind::Boolean {
            "bool"
        } else {
            "string"
        };
        fields.push_str(&format!("    Field{name} Field[{ty}]\n"));
        read.push_str(&format!(
            r#"    if value, ok := data["{name}"]; ok {{
        result.Field{name}.Present = true
        if err := json.Unmarshal(value,&result.Field{name}.Value); err != nil {{ return err }}
    }}
"#
        ));
        write.push_str(&format!(
            r#"    if record.Field{name}.Present {{
        value, err := json.Marshal(record.Field{name}.Value)
        if err != nil {{ return nil,err }}
        data["{name}"] = value
    }}
"#
        ));
    }
    let rules = serde_json::to_string(&schema.manifest().fields).unwrap();
    render(include_str!("bindings/topic.go.in"), schema, &fields)
        .replace("@READ@", &read)
        .replace("@WRITE@", &write)
        .replace("@KEY_PUBLIC@", &format!("Field{}", schema.manifest().key))
        .replace("@RAW@", &format!("{rules:?}"))
}

fn managed(schema: &Compiled, java: bool) -> String {
    let mut fields = Vec::new();
    let mut read = Vec::new();
    let mut write = String::new();
    let mut paths = Vec::new();
    let mut checks = String::new();
    for (name, f) in &schema.manifest().fields {
        let kind = serde_json::to_string(&f.kind).unwrap();
        let limit = f
            .max_length
            .or(f.precision.map(usize::from))
            .unwrap_or(65536);
        let scale = f.scale.unwrap_or(0);
        let mut args = format!(
            "row, {name:?}, {kind}, {}, {}, {limit}, {scale}",
            f.required, f.nullable
        );
        for label in f.values.iter().flatten() {
            args.push_str(&format!(", {label:?}"));
        }
        paths.push(format!("{name:?}"));
        if java {
            let (ty, get) = match f.kind {
                Kind::Boolean => ("Boolean", "JsonElement::getAsBoolean"),
                Kind::Decimal => ("BigDecimal", "JsonElement::getAsBigDecimal"),
                Kind::Uint64 => ("BigInteger", "JsonElement::getAsBigInteger"),
                Kind::TimestampNs | Kind::Int64 => ("Long", "JsonElement::getAsLong"),
                _ => ("String", "JsonElement::getAsString"),
            };
            fields.push(format!("    Slot<{ty}> f_{name}"));
            checks.push_str(&format!("        check({args});\n"));
            read.push(format!("            field(row, {name:?}, {get})"));
            let value = format!("this.f_{name}.value()");
            let encoded = match f.kind {
                Kind::Decimal => format!("{value}.toPlainString()"),
                Kind::Boolean | Kind::String | Kind::Enum => value.clone(),
                _ => format!("{value}.toString()"),
            };
            write.push_str(&format!(
                r#"        if (this.f_{name}.present()) {{
            if ({value} == null) row.add("{name}", JsonNull.INSTANCE);
            else row.addProperty("{name}", {encoded});
        }}
"#
            ));
        } else {
            let ty = if f.kind == Kind::Boolean {
                "bool?"
            } else {
                "string?"
            };
            let get = if f.kind == Kind::Boolean {
                "GetBoolean"
            } else {
                "GetString"
            };
            fields.push(format!("    Slot<{ty}> F_{name}"));
            checks.push_str(&format!("        Check({args});\n"));
            read.push(format!(
                "            Field<{ty}>(row, {name:?}, v => v.{get}())"
            ));
            write.push_str(&format!(
                "        if (F_{name}.Present) row.Add({name:?}, F_{name}.Value);\n"
            ));
        }
    }
    let template = if java {
        include_str!("bindings/TopicRecord.java.in")
    } else {
        include_str!("bindings/TopicRecord.cs.in")
    };
    render(template, schema, &fields.join(",\n"))
        .replace("@CHECKS@", checks.trim_end())
        .replace("@PATHS@", &paths.join(", "))
        .replace("@WRITE@", write.trim_end())
        .replace("@READ@", &read.join(",\n"))
}

fn c_header(schema: &Compiled, cpp: bool) -> String {
    let mut fields = String::new();
    let mut checks = String::new();
    let mut free = String::new();
    let mut read = String::new();
    let mut size = String::new();
    let mut write = String::new();
    for (i, (name, f)) in schema.manifest().fields.iter().enumerate() {
        if cpp {
            fields.push_str(&format!("    const vtopic_field& field_{name}() const noexcept {{ return value_.f_{name}; }}\n"));
            continue;
        }
        fields.push_str(&format!("    vtopic_field f_{name};\n"));
        free.push_str(&format!("    free(r->f_{name}.bytes);\n"));
        size.push_str(&format!(
            "    capacity += sizeof({name:?}) + 10 + 6*r->f_{name}.size;\n"
        ));
        write.push_str(&format!("    p=vt_write(p,{name:?},&r->f_{name});\n"));
        let branch = if i == 0 { "if" } else { "else if" };
        read.push_str(&format!(
            "        {branch} (!strcmp(item->key,{name:?})) ok=vt_read(&row.f_{name},item);\n"
        ));
        let valid = match f.kind {
            Kind::Boolean => "(f->state==VT_TRUE || f->state==VT_FALSE)".into(),
            _ => {
                let value = match f.kind {
                    Kind::String => format!(
                        "vt_text(f->bytes,f->size,{})",
                        f.max_length.unwrap_or(65536)
                    ),
                    Kind::Enum => f
                        .values
                        .as_ref()
                        .unwrap()
                        .iter()
                        .map(|v| {
                            format!("(f->size=={} && !memcmp(f->bytes,{v:?},f->size))", v.len())
                        })
                        .collect::<Vec<_>>()
                        .join(" || "),
                    Kind::Decimal => format!(
                        "vt_fixed(f->bytes,f->size,{},{})",
                        f.precision.unwrap(),
                        f.scale.unwrap()
                    ),
                    _ => format!(
                        "vt_integer(f->bytes,f->size,{})",
                        usize::from(f.kind != Kind::Uint64)
                    ),
                };
                format!("(f->state==VT_STRING && f->bytes && ({value}))")
            }
        };
        let mut options = vec![valid];
        if !f.required {
            options.push("f->state==VT_ABSENT".into())
        }
        if f.nullable {
            options.push("f->state==VT_NULL".into())
        }
        checks.push_str(&format!("    {{\n        const vtopic_field *f=&r->f_{name};\n        if (!({})) return 0;\n    }}\n",options.join(" || ")));
    }
    let template = if cpp {
        include_str!("bindings/topic.hpp.in")
    } else {
        include_str!("bindings/topic.h.in")
    };
    render(template, schema, &fields)
        .replace("@CHECKS@", &checks)
        .replace("@FREE@", &free)
        .replace("@SIZE@", &size)
        .replace("@READ@", &read)
        .replace("@WRITE@", &write)
}
