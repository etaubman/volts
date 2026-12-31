// Fail if source inventory, evidence records, and generated docs drift.
import { readFile } from "node:fs/promises";
import { spawnSync } from "node:child_process";

const root = new URL("../", import.meta.url);
const before = await readFile(new URL("website/data/api-inventory.json", root), "utf8");
const gen = spawnSync(process.execPath, ["scripts/generate-api-docs.mjs"], {
  cwd: new URL(".", root),
  encoding: "utf8",
});
if (gen.status !== 0) {
  console.error(gen.stdout, gen.stderr);
  process.exit(1);
}
const after = await readFile(new URL("website/data/api-inventory.json", root), "utf8");
if (before !== after) {
  console.error("API inventory drifted from source. Run node scripts/generate-api-docs.mjs");
  process.exit(1);
}
const verify = spawnSync(process.execPath, ["scripts/verify-api-examples.mjs"], {
  cwd: new URL(".", root),
  encoding: "utf8",
});
if (verify.status !== 0) {
  console.error(verify.stdout, verify.stderr);
  process.exit(1);
}
const inventory = JSON.parse(after);
const examples = JSON.parse(await readFile(new URL("website/data/api-examples.json", root), "utf8"));
const page = (await readFile(new URL("website/index.html", root), "utf8"))
  + (await readFile(new URL("website/api-body.html", root), "utf8").catch(() => ""));
const server = await readFile(new URL("crates/volts-broker/src/server.rs", root), "utf8");
const routes = [...server.matchAll(/\.route\(\s*"([^"]+)"\s*,\s*(get|post)\(/g)].map((m) => `${m[2].toUpperCase()} ${m[1]}`);
const missingRoutes = routes.filter((name) => !inventory.items.some((item) => item.kind === "http-route" && item.name === name));
if (missingRoutes.length) {
  console.error("HTTP routes missing from inventory:", missingRoutes.join(", "));
  process.exit(1);
}
const querySource = await readFile(new URL("clients/typescript/src/dx.ts", root), "utf8");
const queryBlock = querySource.match(/export class Query<T> \{([\s\S]*?)\n\}/);
const queryMethods = [...queryBlock[1].matchAll(/^  (?:async )?\*?([A-Za-z0-9_]+)(?:<[^>]+>)?\(/gm)]
  .map((m) => m[1])
  .filter((name) => !["constructor", "fetch", "iterate"].includes(name));
const missingQuery = queryMethods.filter((name) => !inventory.items.some((item) => item.id === `query.typescript.${name}`));
if (missingQuery.length) {
  console.error("Query builder methods missing from inventory:", missingQuery.join(", "));
  process.exit(1);
}
if (inventory.items.some((item) => item.id === "query.typescript.BigInt" || item.id === "query.typescript.constructor")) {
  console.error("Fabricated Query members are still in the inventory");
  process.exit(1);
}
if (!inventory.items.some((item) => item.id === "query.typescript.select")) {
  console.error("Query.select is missing from the inventory");
  process.exit(1);
}
for (const name of ["PATCH", "UNSUBSCRIBE", "ROWS", "CLAIM", "COMPLETE", "RELEASE", "EXTEND_LEASE"]) {
  if (!inventory.items.some((item) => item.id === `wire.${name}`)) {
    console.error("Wire inventory missing", name);
    process.exit(1);
  }
}
if (!inventory.items.some((item) => item.id === "cap.strict_receipt")) {
  console.error("strict_receipt capability card missing");
  process.exit(1);
}
const missing = inventory.items.filter((item) => !page.includes(`data-api-id="${item.id}"`));
if (missing.length) {
  console.error("Undocumented API items:", missing.map((item) => item.id).join(", "));
  process.exit(1);
}
const allowed = new Set(["live", "compiled", "parsed", "symbol-only", "linked", "untested"]);
const unverified = inventory.items.filter((item) => !allowed.has(examples.examples[item.id]?.evidence));
if (unverified.length) {
  console.error("API items without an evidence level:", unverified.map((item) => item.id).join(", "));
  process.exit(1);
}
if (page.includes("540/540") || /Verified examples \d+\/\d+/.test(page)) {
  console.error("API chapter still uses a blanket verified claim");
  process.exit(1);
}
if (page.includes('data-api-id="wire.HELLO"') && page.includes('{"op":"HELLO","rid":"r1"}')) {
  console.error("HELLO card still shows the two-field stub");
  process.exit(1);
}
const apiBody = await readFile(new URL("website/api-body.html", root), "utf8").catch(() => "");
const apiSlice = apiBody || page.slice(page.indexOf('id="page-api"'), page.indexOf('id="page-architecture-detail"'));
if (/data-api-id="[^"]+"[\s\S]{0,800}(?:publish|subscribe|session|client)\(\.\.\.\)/.test(apiSlice)) {
  console.error("API reference still contains placeholder snippets");
  process.exit(1);
}
const tableSource = apiBody || page;
const table = tableSource.slice(tableSource.indexOf('id="api-surface-table"'), tableSource.indexOf('id="api-cli-flag"'));
if (!table.includes(`<th>${inventory.items.length}</th>`)) {
  console.error("API surface table totals drifted from inventory");
  process.exit(1);
}
if (!page.includes("Parsing JSON or matching a source file is not a behavior check.")) {
  console.error("API coverage text is missing the evidence-level explanation");
  process.exit(1);
}
if (!/data-api-id="http.POST._admin_v1_sql"[\s\S]{0,1600}-X POST/.test(page)) {
  console.error("SQL API card is missing POST");
  process.exit(1);
}
if (!/data-api-id="wire.HELLO"[\s\S]{0,1600}"versions":\[1\]/.test(page.replaceAll("&quot;", '"'))) {
  console.error("HELLO API card is missing versions");
  process.exit(1);
}
console.log(`API coverage ${inventory.items.length - missing.length}/${inventory.items.length}`);
console.log(verify.stdout.trim());
console.log(`Evidence compiled=${examples.evidence.compiled} parsed=${examples.evidence.parsed} linked=${examples.evidence.linked} symbol-only=${examples.evidence["symbol-only"]}`);
