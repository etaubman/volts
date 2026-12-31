// Extract public API inventory from source and write the docs data file.
// Run from the repository root: node scripts/generate-api-docs.mjs
import { readFile, writeFile, mkdir, readdir } from "node:fs/promises";
import { tsInventory, pythonInventory, rustInventory, goInventory } from "./lib/sdk-inventory.mjs";
import {
  WIRE, EVENTS, REPLICATION, PLANNED, CAPABILITIES, allWireEntries,
  commandVariants, dxAccepted,
} from "./lib/wire-registry.mjs";
import { HTTP } from "./lib/http-cli.mjs";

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
      flags.push({
        id: `cli.${field}`,
        kind: "cli-flag",
        name: flag,
        field,
        default: defaultValue,
        takesValue: !/^bool$/.test(typeName),
        docs: docs.join(" ").trim() || null,
        binary: "volts-broker",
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

const mainRs = await read("crates/volts-broker/src/main.rs");
const errorRs = await read("crates/volts-types/src/error.rs");
const rustLib = await read("crates/volts-client/src/lib.rs");
const rustFail = await read("crates/volts-client/src/failover.rs");
const rustDx = await read("crates/volts-client/src/dx.rs");
const commandRs = await read("crates/volts-protocol/src/message.rs");
const dxMod = await read("crates/volts-broker/src/server/dx/mod.rs");
const replicationRs = await read("crates/volts-broker/src/replication.rs");
const serverRs = await read("crates/volts-broker/src/server.rs");

const tsIndex = await read("clients/typescript/src/index.ts");
const tsFiles = [...tsIndex.matchAll(/from "\.\/([^"]+)\.js"/g)].map((m) => m[1] + ".ts");
const pyFiles = (await readdir(new URL("clients/python/volts_client/", root)))
  .filter((name) => name.endsWith(".py") && name !== "testkit.py");

const items = [
  ...cliFlags(mainRs),
  ...errorCodes(errorRs),
  ...rustInventory(rustLib, "rust", "lib.rs"),
  ...rustInventory(rustFail, "rust", "failover.rs"),
  ...rustInventory(rustDx, "rust", "dx.rs"),
];

for (const file of tsFiles) {
  items.push(...tsInventory(await read("clients/typescript/src/" + file), file));
}
for (const file of pyFiles) {
  items.push(...pythonInventory(await read("clients/python/volts_client/" + file), file));
}

const ffi = await read("crates/volts-ffi/include/volts.h");
for (const m of ffi.matchAll(/^(?:const char \*|volts_session \*|int32_t|void|intptr_t) (volts_[A-Za-z0-9_]+)\(/gm)) {
  const binary = /decode_frame|golden_welcome|validate_welcome/.test(m[1]);
  items.push({
    id: `c.${m[1]}`,
    kind: binary ? "binary-codec" : "sdk-method",
    name: m[1],
    owner: "volts_session",
    language: binary ? "binary" : "c",
    signature: m[1],
  });
}

const java = await read("clients/java/src/volts/client/VoltsSession.java");
for (const m of java.matchAll(/public (?:static )?(?:<[^>]+> )?[A-Za-z0-9_.<>, ?]+ ([A-Za-z0-9_]+)\(/g)) {
  items.push({ id: `java.VoltsSession.${m[1]}`, kind: "sdk-method", name: m[1], owner: "VoltsSession", language: "java", signature: `VoltsSession.${m[1]}` });
}
const csharp = await read("clients/csharp/Volts/VoltsSession.cs");
for (const m of csharp.matchAll(/public (?:static )?(?:async )?[A-Za-z0-9_.<>, ?]+ ([A-Za-z0-9_]+)\(/g)) {
  items.push({ id: `csharp.VoltsSession.${m[1]}`, kind: "sdk-method", name: m[1], owner: "VoltsSession", language: "csharp", signature: `VoltsSession.${m[1]}` });
}
items.push(...goInventory(await read("clients/go/session.go"), "session.go"));
items.push(...goInventory(await read("clients/go/topic.go"), "topic.go"));

const cpp = await read("clients/cpp/volts.hpp");
items.push({ id: "cpp.Session", kind: "sdk-type", name: "Session", owner: "Session", language: "cpp", signature: "class Session" });
for (const m of cpp.matchAll(/^\s+(?:bool|void|std::string|std::optional<Frame>)\s+([A-Za-z0-9_]+)\(/gm)) {
  items.push({ id: `cpp.Session.${m[1]}`, kind: "sdk-method", name: m[1], owner: "Session", language: "cpp", signature: `Session::${m[1]}` });
}

for (const entry of allWireEntries()) {
  items.push({
    id: `wire.${entry.name}`,
    kind: "wire-op",
    name: entry.name,
    listener: entry.listener,
    direction: entry.direction,
    status: entry.status,
    capability: entry.capability,
    minRelease: entry.minRelease,
    handler: entry.handler,
    family: entry.family,
    required: entry.required,
    reply: entry.reply,
    copy: entry.copy,
  });
}
for (const cap of CAPABILITIES) {
  items.push({
    id: `cap.${cap.name}`,
    kind: "capability",
    name: cap.name,
    notes: cap.notes ?? null,
  });
}

for (const m of serverRs.matchAll(/\.route\(\s*"([^"]+)"\s*,\s*(get|post)\(/g)) {
  const path = m[1];
  const method = m[2].toUpperCase();
  const name = `${method} ${path}`;
  const meta = HTTP[name];
  if (!meta) throw new Error(`HTTP contract missing for ${name}`);
  items.push({
    id: `http.${method}.${path.replaceAll("/", "_").replaceAll(".", "_")}`,
    kind: "http-route",
    name,
    method,
    path,
    effect: meta.effect,
    auth: meta.auth,
    demo: meta.demo,
    lab: Boolean(meta.lab),
    websocket: Boolean(meta.websocket),
  });
}

const queryItems = items.filter((item) => item.language === "typescript" && item.owner === "Query" && item.kind === "sdk-method");
for (const item of queryItems) {
  items.push({
    ...item,
    id: `query.typescript.${item.name}`,
    kind: "query-method",
  });
}
if (!items.some((item) => item.id === "query.typescript.sql")) {
  items.push({
    id: "query.typescript.sql",
    kind: "query-method",
    name: "sql",
    owner: null,
    language: "typescript",
    signature: "sql(topic, statement, fields, params)",
  });
}

const cliMain = await read("crates/volts-cli/src/main.rs");
const cmdBlock = cliMain.match(/enum Cmd \{([\s\S]*?)\n\}/);
if (!cmdBlock) throw new Error("CLI Cmd enum not found");
for (const m of cmdBlock[1].matchAll(/^\s{4}([A-Z][A-Za-z0-9]+)\b/gm)) {
  items.push({ id: `cli-cmd.${m[1]}`, kind: "cli-command", name: m[1], binary: "volts-cli" });
}

items.push(...rustInventory(await read("crates/volts-embed/src/lib.rs"), "embed", "lib.rs"));

items.push({
  id: "binary.typescript.decodeBinaryFrame",
  kind: "binary-codec",
  name: "decodeBinaryFrame",
  owner: null,
  language: "binary",
  signature: "decodeBinaryFrame(buffer: Uint8Array): DecodeResult",
});
items.push({
  id: "binary.rust.decode_golden_payload",
  kind: "binary-codec",
  name: "decode_golden_payload",
  owner: null,
  language: "binary",
  signature: "decode_golden_payload() -> Result<Value, BinaryError>",
});

const unique = [];
const seen = new Set();
for (const item of items) {
  if (seen.has(item.id)) continue;
  seen.add(item.id);
  unique.push(item);
}

const accepted = new Set(WIRE.map((entry) => entry.name));
const missingHandlers = [
  ...commandVariants(commandRs).filter((name) => !accepted.has(name)),
  ...dxAccepted(dxMod.match(/pub\(super\) fn capability[\s\S]*?\n\}/)?.[0] ?? "").filter((name) => !accepted.has(name)),
];
const extraOps = ["BATCH", "SUBSCRIBE_VIEWPORT", "MOVE_VIEWPORT", "BOOKMARK_ACK", "RESUME"];
for (const name of extraOps) {
  if (!accepted.has(name)) missingHandlers.push(name);
}
if (missingHandlers.length) {
  throw new Error(`Wire registry missing handler names: ${missingHandlers.join(", ")}`);
}
for (const name of ["PATCH", "UNSUBSCRIBE", "ROWS", "CLAIM", "COMPLETE", "RELEASE", "EXTEND_LEASE"]) {
  if (!unique.some((item) => item.id === `wire.${name}`)) {
    throw new Error(`Required wire name missing: ${name}`);
  }
}
if (!unique.some((item) => item.id === "cap.strict_receipt")) {
  throw new Error("strict_receipt capability card missing");
}
for (const name of ["REPL_FROM", "REPL_ENTRIES", "REPL_FENCE"]) {
  if (!replicationRs.includes(name) || !unique.some((item) => item.id === `wire.${name}`)) {
    throw new Error(`Replication name missing: ${name}`);
  }
}

const inventory = {
  version: "0.1.4",
  generatedAt: "source",
  scope: {
    wire: "Accepted JSON commands, emitted session events, and replication frames. Planned spec names are listed separately and are not sendable.",
    planned: PLANNED,
  },
  counts: unique.reduce((acc, item) => {
    acc[item.kind] = (acc[item.kind] ?? 0) + 1;
    return acc;
  }, {}),
  items: unique,
};

await mkdir(new URL("website/data/", root), { recursive: true });
await writeFile(new URL("website/data/api-inventory.json", root), JSON.stringify(inventory, null, 2) + "\n");
await writeFile(new URL("website/data/wire-registry.json", root), JSON.stringify({
  hello: JSON.parse(JSON.stringify({ op: "HELLO", rid: "h1", versions: [1], client: "docs", capabilities: ["snapshot", "progress"] })),
  accepted: WIRE,
  emitted: EVENTS,
  replication: REPLICATION,
  planned: PLANNED,
  capabilities: CAPABILITIES,
}, null, 2) + "\n");
console.log(`Wrote ${unique.length} public items`);
console.log(inventory.counts);
