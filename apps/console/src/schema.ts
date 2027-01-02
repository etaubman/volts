import ts from "../../../crates/volts-schema/src/bindings/topic.ts.in?raw";
import rust from "../../../crates/volts-schema/src/bindings/topic.rs.in?raw";

type Field = {
  type: string; required: boolean; nullable: boolean; immutable: boolean;
  maxLength?: number; precision?: number; scale?: number; wire?: string; values?: string[];
};
export type Manifest = {
  manifestVersion: 1; topic: string; schemaId: string; schemaVersion: string;
  key: string; mode: string; fields: Record<string, Field>;
};

// Mirrors the shared language profile in volts-schema/src/manifest.rs.
const reserved = new Set("dyn box become gen macro priv unsized equals hashCode toString getClass notify notifyAll wait clone finalize abstract alignas alignof and as asm assert async auto await base bool boolean break byte case catch char checked class const constructor continue crate decimal default defer delegate delete do double dynamic else enum event explicit export extends extern false final finally fixed float for foreach friend from func function get global go goto if impl implements import in inline instanceof int interface internal is lambda let long loop map match mod move mut namespace native new nil null object operator or out override package params pass private protected prototype public raise range readonly record ref register repeat return rune sealed self set short signed sizeof static string struct super switch synchronized template this throw throws trait true try type typedef typeof union unsafe unsigned use using var virtual void volatile where while with yield".split(" "));
const kinds = ["string", "boolean", "enum", "uint64", "int64", "timestamp-ns", "decimal"];
const qualified = /^[A-Za-z][A-Za-z0-9_-]*(?:[.][A-Za-z][A-Za-z0-9_-]*)*$/;

function requireRule(ok: unknown, path: string, rule: string): asserts ok {
  if (!ok) throw new Error(path + " · " + rule);
}

function object(value: unknown, path: string, allowed?: string[]): asserts value is Record<string, unknown> {
  requireRule(value && typeof value === "object" && !Array.isArray(value), path, "expected an object");
  if (allowed) for (const key of Object.keys(value)) {
    requireRule(allowed.includes(key), path + "." + key, "unsupported constraint");
  }
}

function integer(n: unknown, min: number, max: number, path: string): number {
  requireRule(typeof n === "number" && Number.isInteger(n) && n >= min && n <= max, path, "out of range");
  return n;
}

function field(raw: unknown, path: string): Field {
  object(raw, path);
  const type = raw.type;
  requireRule(typeof type === "string" && kinds.includes(type), path + ".type", "unsupported field type or union");
  const extra = type === "string" ? ["maxLength"] : type === "enum" ? ["values"] :
    type === "boolean" ? [] : type === "decimal" ? ["precision", "scale", "wire"] : ["wire"];
  object(raw, path, ["type", "required", "nullable", "immutable", ...extra]);
  for (const flag of ["required", "nullable", "immutable"]) {
    requireRule(raw[flag] === undefined || typeof raw[flag] === "boolean", path + "." + flag, "expected boolean");
  }
  const result: Field = { type, required: !!raw.required, nullable: !!raw.nullable, immutable: !!raw.immutable };
  if (raw.maxLength !== undefined) result.maxLength = integer(raw.maxLength, 1, 65536, path + ".maxLength");
  if (type === "decimal") {
    result.precision = integer(raw.precision, 1, 38, path + ".precision");
    result.scale = integer(raw.scale, 0, result.precision, path + ".scale");
  }
  if (extra.includes("wire")) {
    requireRule(raw.wire === "decimal-string", path + ".wire", "expected decimal-string");
    result.wire = raw.wire;
  }
  if (type === "enum") {
    const labels = raw.values;
    requireRule(Array.isArray(labels) && labels.length > 0 && labels.length <= 128 &&
      labels.every(v => typeof v === "string" && /^[a-zA-Z0-9._:-]{1,96}$/.test(v)) &&
      new Set(labels).size === labels.length, path + ".values", "expected distinct enum labels");
    result.values = labels.sort();
  }
  return result;
}

export function parseManifest(text: string): Manifest {
  requireRule(new TextEncoder().encode(text).length <= 65536, "$", "limit 64 KiB");
  const raw: unknown = JSON.parse(text);
  // JSON.parse normally silently overwrites duplicate names. Scan only tokens
  // outside strings and decode escaped names before checking each object.
  const stack: Set<string>[] = [];
  for (const [token] of text.matchAll(/"(?:[^"\\]|\\.)*"\s*:?|[{}]/g)) {
    if (token === "{") stack.push(new Set());
    else if (token === "}") stack.pop();
    else if (token.endsWith(":")) {
      const key = JSON.parse(token.slice(0, -1));
      const seen = stack.at(-1)!;
      requireRule(!seen.has(key), "$." + key, "duplicate property");
      seen.add(key);
    }
  }
  object(raw, "$", ["manifestVersion", "topic", "schemaId", "schemaVersion", "key", "mode", "fields"]);
  requireRule(raw.manifestVersion === 1, "$.manifestVersion", "expected 1");
  const { topic, schemaId, schemaVersion, key, mode } = raw;
  requireRule(typeof topic === "string" && topic.length <= 128 && qualified.test(topic), "$.topic", "invalid topic");
  requireRule(typeof schemaId === "string" && schemaId.length <= 128 && qualified.test(schemaId), "$.schemaId", "invalid ID");
  requireRule(typeof schemaVersion === "string" && schemaVersion.split(".").length === 3 &&
    schemaVersion.split(".").every(n => /^(0|[1-9][0-9]*)$/.test(n) && Number(n) <= 4294967295),
    "$.schemaVersion", "expected major.minor.patch");
  requireRule(mode === "memory" || mode === "journaled", "$.mode", "unsupported mode");
  object(raw.fields, "$.fields");
  const names = Object.keys(raw.fields).sort();
  requireRule(names.length <= 128, "$.fields", "limit 128 fields");
  const fields: Record<string, Field> = Object.create(null);
  const seen = new Set<string>();
  for (const name of names) {
    requireRule(/^[a-z][a-zA-Z0-9]{0,62}$/.test(name) && !reserved.has(name) &&
      !seen.has(name.toLowerCase()), "$.fields." + name, "unsafe or colliding identifier");
    seen.add(name.toLowerCase());
    fields[name] = field(raw.fields[name], "$.fields." + name);
  }
  requireRule(typeof key === "string" && fields[key]?.type === "string" && fields[key].immutable &&
    fields[key].required && !fields[key].nullable && (fields[key].maxLength ?? Infinity) <= 256,
    "$.key", "expected a required immutable non-null string with maxLength up to 256");
  return { manifestVersion: 1, topic, schemaId, schemaVersion, key, mode, fields };
}

function sorted(value: unknown): unknown {
  if (!value || typeof value !== "object" || Array.isArray(value)) return value;
  return Object.fromEntries(Object.entries(value).sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0)
    .map(([k, v]) => [k, sorted(v)]));
}

export async function bindings(manifest: Manifest) {
  const canonical = JSON.stringify(sorted(manifest));
  const digest = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(canonical));
  const hash = Array.from(new Uint8Array(digest), n => n.toString(16).padStart(2, "0")).join("");
  let declarations = "", members = "", paths = "", labels = "";
  for (const [name, f] of Object.entries(manifest.fields)) {
    const ty = f.type === "boolean" || f.type === "string" ? f.type :
      f.values?.map(v => JSON.stringify(v)).join(" | ") ?? `Exact<"${name}">`;
    declarations += `  readonly ${name}${f.required ? "" : "?"}: ${ty}${f.nullable ? " | null" : ""};\n`;
    let rt = ({ boolean: "bool", string: "String", uint64: "Unsigned", decimal: "Fixed",
      enum: "Label" + name } as Record<string, string>)[f.type] ?? "Signed";
    if (f.values) {
      labels += `#[derive(Debug,Clone,PartialEq,Eq,serde::Serialize,serde::Deserialize)]\npub enum ${rt} {\n`;
      f.values.forEach((label, i) => { labels += `    #[serde(rename="${label}")]\n    Label${i},\n`; });
      labels += "}\n";
    }
    paths += `    pub const ${name.toUpperCase()}: &str = "${name}";\n`;
    members += `    #[serde(rename="${name}")]\n`;
    if (f.nullable) rt = `Option<${rt}>`;
    if (!f.required) {
      rt = `Option<${rt}>`;
      members += '    #[serde(default,skip_serializing_if="Option::is_none",deserialize_with="present")]\n';
    }
    members += `    pub ${name}: ${rt},\n`;
  }
  const render = (template: string, fields: string) => template.replaceAll("\r\n", "\n")
    .replaceAll("@FIELDS@", fields).replaceAll("@TOPIC@", manifest.topic).replaceAll("@HASH@", hash)
    .replaceAll("@KEY@", manifest.key).replaceAll("@VERSION@", manifest.schemaVersion)
    .replaceAll("@RULES@", JSON.stringify(manifest.fields)).replaceAll("@LABELS@", labels)
    .replaceAll("@PATHS@", paths).replaceAll("@MANIFEST@", JSON.stringify(manifest));
  return { hash, ts: render(ts, declarations), rust: render(rust, members) };
}

export function readerIssues(reader: Manifest, writer: Manifest): string[] {
  const issues: string[] = [];
  for (const key of ["key", "schemaId", "mode", "topic"] as const) {
    if (reader[key] !== writer[key]) issues.push("$." + key + " · identity changed");
  }
  for (const name of new Set([...Object.keys(reader.fields), ...Object.keys(writer.fields)])) {
    const r = reader.fields[name], w = writer.fields[name];
    const path = "$.fields." + name;
    if (!r) issues.push(path + " · strict reader rejects unknown field");
    else if (!w) {
      if (r.required) issues.push(path + " · required field absent");
    } else {
      if (r.required && !w.required) issues.push(path + ".required · writer may omit");
      if (!r.nullable && w.nullable) issues.push(path + ".nullable · writer may send null");
      if (r.type !== w.type) issues.push(path + ".type · representation changed");
      if (r.scale !== w.scale) issues.push(path + ".scale · decimal scale changed");
      if ((r.precision ?? 38) < (w.precision ?? 38)) issues.push(path + ".precision · value may overflow");
      if ((r.maxLength ?? 65536) < (w.maxLength ?? 65536)) issues.push(path + ".maxLength · longer strings possible");
      if (w.values?.some(label => !r.values?.includes(label))) issues.push(path + ".values · unknown enum label");
      if (r.immutable !== w.immutable) issues.push(path + ".immutable · update semantics changed");
    }
  }
  return issues;
}

export function samplePayload(schema: Manifest): Record<string, unknown> {
  return Object.fromEntries(Object.entries(schema.fields).map(([name, f]) => [
    name, f.type === "boolean" ? true : f.type === "string" ? "A" :
      f.type === "decimal" ? f.scale ? "0." + "1".repeat(f.scale) : "1" :
      f.values?.[0] ?? "9007199254740993",
  ]));
}
