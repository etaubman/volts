// Extract public API inventory from source and write the docs data file.
// Run from the repository root: node scripts/generate-api-docs.mjs
import { readFile, writeFile, mkdir } from "node:fs/promises";
import { readdir } from "node:fs/promises";

const root = new URL("../", import.meta.url);
const read = (path) => readFile(new URL(path, root), "utf8");

function kebab(name) {
  return name.replaceAll("_", "-");
}

function cliFlags(source) {
  const flags = [];
  const block = source.match(/struct Cli \{([\s\S]*?)\n\}/);
  if (!block) throw new Error("Cli struct not found");
  const lines = block[1].split("\n");
  let docs = [];
  for (let i = 0; i < lines.length; i++) {
    const line = lines[i].trim();
    if (line.startsWith("///")) {
      docs.push(line.replace(/^\/\/\/\s?/, ""));
      continue;
    }
    if (line.startsWith("#[arg")) {
      let attr = line;
      while (!attr.includes(")]") && i + 1 < lines.length) {
        i += 1;
        attr += " " + lines[i].trim();
      }
      const nameLine = lines[i + 1]?.trim() ?? "";
      const field = nameLine.split(":")[0]?.trim();
      if (!field) continue;
      const flag = "--" + kebab(field);
      const defaultMatch = attr.match(/default_value(?:_t)?\s*=\s*"([^"]+)"/)
        || attr.match(/default_value_t\s*=\s*([^,\])]+)/);
      let defaultValue = defaultMatch ? defaultMatch[1].trim() : null;
      if (defaultValue && defaultValue.endsWith(")")) defaultValue = defaultValue.slice(0, -1).trim();
      if (defaultValue && defaultValue.includes("DEFAULT_SEED")) defaultValue = "42";
      const typeName = (nameLine.split(":")[1] ?? "").replace(/,.*/, "").trim();
      const takesValue = !/^bool$/.test(typeName);
      flags.push({
        id: `cli.${field}`,
        kind: "cli-flag",
        name: flag,
        field,
        default: defaultValue,
        takesValue,
        docs: docs.join(" ").trim() || null,
      });
      docs = [];
      i += 1;
    } else if (line && !line.startsWith("#")) {
      docs = [];
    }
  }
  return flags;
}

function errorCodes(source) {
  const block = source.match(/pub enum ErrorCode \{([\s\S]*?)\}/);
  if (!block) throw new Error("ErrorCode enum not found");
  return [...block[1].matchAll(/^\s*([A-Z][A-Za-z0-9]+),/gm)].map((m) => {
    const wire = m[1].replace(/[A-Z]/g, (ch, i) => (i ? "_" : "") + ch).toUpperCase();
    return { id: `error.${wire}`, kind: "error-code", name: wire, variant: m[1] };
  });
}

function rustPubs(source, prefix) {
  const items = [];
  for (const m of source.matchAll(/^\s*pub (?:async )?fn ([A-Za-z0-9_]+)/gm)) {
    items.push({ id: `${prefix}.fn.${m[1]}`, kind: "sdk-method", name: m[1], language: prefix });
  }
  for (const m of source.matchAll(/^\s*pub struct ([A-Za-z0-9_]+)/gm)) {
    items.push({ id: `${prefix}.struct.${m[1]}`, kind: "sdk-type", name: m[1], language: prefix });
  }
  for (const m of source.matchAll(/^\s*pub enum ([A-Za-z0-9_]+)/gm)) {
    items.push({ id: `${prefix}.enum.${m[1]}`, kind: "sdk-type", name: m[1], language: prefix });
  }
  return items;
}

function tsExports(source, file) {
  const items = [];
  for (const m of source.matchAll(/^export (?:async )?(?:class|function|const|type|interface) ([A-Za-z0-9_]+)/gm)) {
    items.push({ id: `typescript.${m[1]}`, kind: "sdk-export", name: m[1], language: "typescript", file });
  }
  for (const m of source.matchAll(/^\s+(?:async )?([A-Za-z0-9_]+)\(/gm)) {
    if (["constructor", "if", "for", "while", "switch"].includes(m[1])) continue;
    items.push({ id: `typescript.method.${m[1]}`, kind: "sdk-method", name: m[1], language: "typescript", file });
  }
  return items;
}

function pythonDefs(source, file) {
  const items = [];
  for (const m of source.matchAll(/^class ([A-Za-z0-9_]+)/gm)) {
    items.push({ id: `python.class.${m[1]}`, kind: "sdk-type", name: m[1], language: "python", file });
  }
  for (const m of source.matchAll(/^    (?:async )?def ([A-Za-z0-9_]+)/gm)) {
    if (m[1].startswith?.("_") || m[1].startsWith("_")) continue;
    items.push({ id: `python.method.${m[1]}`, kind: "sdk-method", name: m[1], language: "python", file });
  }
  for (const m of source.matchAll(/^def ([A-Za-z0-9_]+)/gm)) {
    items.push({ id: `python.fn.${m[1]}`, kind: "sdk-method", name: m[1], language: "python", file });
  }
  return items;
}

function wireOps(sources) {
  const ops = new Set();
  for (const source of sources) {
    for (const m of source.matchAll(/op == "([A-Z][A-Z0-9_]+)"/g)) ops.add(m[1]);
    for (const m of source.matchAll(/"op":\s*"([A-Z][A-Z0-9_]+)"/g)) ops.add(m[1]);
  }
  return [...ops].sort().map((name) => ({ id: `wire.${name}`, kind: "wire-op", name }));
}

function capabilities(sources) {
  const caps = new Set(["dx_extensions_v1"]);
  for (const source of sources) {
    for (const m of source.matchAll(/"(dx_[a-z0-9_]+)"/g)) caps.add(m[1]);
    for (const m of source.matchAll(/CAP: &str = "([^"]+)"/g)) caps.add(m[1]);
  }
  return [...caps].sort().map((name) => ({ id: `cap.${name}`, kind: "capability", name }));
}

const mainRs = await read("crates/volts-broker/src/main.rs");
const errorRs = await read("crates/volts-types/src/error.rs");
const rustLib = await read("crates/volts-client/src/lib.rs");
const rustFail = await read("crates/volts-client/src/failover.rs");
const rustDx = await read("crates/volts-client/src/dx.rs");
const tsFiles = (await readdir(new URL("clients/typescript/src/", root)))
  .filter((name) => name.endsWith(".ts") && !name.endsWith(".test.ts"));
const pyFiles = (await readdir(new URL("clients/python/volts_client/", root)))
  .filter((name) => name.endsWith(".py"));

const brokerSources = [];
async function walk(dir) {
  for (const entry of await readdir(new URL(dir, root), { withFileTypes: true })) {
    const path = dir + entry.name;
    if (entry.isDirectory()) await walk(path + "/");
    else if (entry.name.endsWith(".rs")) brokerSources.push(await read(path));
  }
}
await walk("crates/volts-broker/src/");

const items = [
  ...cliFlags(mainRs),
  ...errorCodes(errorRs),
  ...rustPubs(rustLib, "rust"),
  ...rustPubs(rustFail, "rust"),
  ...rustPubs(rustDx, "rust"),
  ...wireOps(brokerSources),
  ...capabilities(brokerSources),
];

for (const file of tsFiles) {
  items.push(...tsExports(await read("clients/typescript/src/" + file), file));
}
for (const file of pyFiles) {
  items.push(...pythonDefs(await read("clients/python/volts_client/" + file), file));
}

const ffi = await read("crates/volts-ffi/include/volts.h");
for (const m of ffi.matchAll(/^(?:const char \*|volts_session \*|int32_t|void|intptr_t) (volts_[A-Za-z0-9_]+)\(/gm)) {
  items.push({ id: `c.${m[1]}`, kind: "sdk-method", name: m[1], language: "c" });
}

const java = await read("clients/java/src/volts/client/VoltsSession.java");
for (const m of java.matchAll(/public (?:static )?(?:<[^>]+> )?[A-Za-z0-9_.<>, ?]+ ([A-Za-z0-9_]+)\(/g)) {
  items.push({ id: `java.${m[1]}`, kind: "sdk-method", name: m[1], language: "java" });
}
const csharp = await read("clients/csharp/Volts/VoltsSession.cs");
for (const m of csharp.matchAll(/public (?:static )?(?:async )?[A-Za-z0-9_.<>, ?]+ ([A-Za-z0-9_]+)\(/g)) {
  items.push({ id: `csharp.${m[1]}`, kind: "sdk-method", name: m[1], language: "csharp" });
}
const goSession = await read("clients/go/session.go");
const goTopic = await read("clients/go/topic.go");
for (const source of [goSession, goTopic]) {
  for (const m of source.matchAll(/^func (?:\([^)]+\) )?([A-Z][A-Za-z0-9_]*)\(/gm)) {
    items.push({ id: `go.${m[1]}`, kind: "sdk-method", name: m[1], language: "go" });
  }
}

const cpp = await read("clients/cpp/volts.hpp");
items.push({ id: "cpp.Session", kind: "sdk-method", name: "Session", language: "cpp" });
for (const m of cpp.matchAll(/^\s+(?:bool|void|std::string|std::optional<Frame>)\s+([A-Za-z0-9_]+)\(/gm)) {
  items.push({ id: `cpp.${m[1]}`, kind: "sdk-method", name: m[1], language: "cpp" });
}
for (const name of ["golden_welcome_frame", "decode_welcome_payload"]) {
  if (cpp.includes(name)) items.push({ id: `cpp.${name}`, kind: "sdk-method", name, language: "cpp" });
}

const server = await read("crates/volts-broker/src/server.rs");
for (const m of server.matchAll(/\.route\(\s*"([^"]+)"\s*,\s*(get|post)\(/g)) {
  const path = m[1];
  const method = m[2].toUpperCase();
  items.push({
    id: `http.${method}.${path.replaceAll("/", "_").replaceAll(".", "_")}`,
    kind: "http-route",
    name: `${method} ${path}`,
    method,
    path,
  });
}

const tsQuery = await read("clients/typescript/src/dx.ts");
const queryBlock = tsQuery.match(/export class Query<T> \{([\s\S]*?)\n\}/);
if (!queryBlock) throw new Error("TypeScript Query class not found");
for (const m of queryBlock[1].matchAll(/^\s+(?:async )?(?:\*)?([A-Za-z0-9_]+)\(/gm)) {
  items.push({
    id: `query.typescript.${m[1]}`,
    kind: "query-method",
    name: m[1],
    language: "typescript",
  });
}
items.push({ id: "query.typescript.sql", kind: "query-method", name: "sql", language: "typescript" });

const cliMain = await read("crates/volts-cli/src/main.rs");
const cmdBlock = cliMain.match(/enum Cmd \{([\s\S]*?)\n\}/);
if (!cmdBlock) throw new Error("CLI Cmd enum not found");
for (const m of cmdBlock[1].matchAll(/^\s{4}([A-Z][A-Za-z0-9]+)\b/gm)) {
  items.push({ id: `cli-cmd.${m[1]}`, kind: "cli-command", name: m[1] });
}

const embed = await read("crates/volts-embed/src/lib.rs");
for (const m of embed.matchAll(/^\s*pub fn ([A-Za-z0-9_]+)/gm)) {
  items.push({ id: `embed.${m[1]}`, kind: "sdk-method", name: m[1], language: "embed" });
}

const unique = [];
const seen = new Set();
for (const item of items) {
  if (seen.has(item.id)) continue;
  seen.add(item.id);
  unique.push(item);
}

const inventory = {
  version: "0.1.4",
  generatedAt: "source",
  counts: unique.reduce((acc, item) => {
    acc[item.kind] = (acc[item.kind] ?? 0) + 1;
    return acc;
  }, {}),
  items: unique,
};

await mkdir(new URL("website/data/", root), { recursive: true });
await writeFile(new URL("website/data/api-inventory.json", root), JSON.stringify(inventory, null, 2) + "\n");
console.log(`Wrote ${unique.length} public items`);
console.log(inventory.counts);
