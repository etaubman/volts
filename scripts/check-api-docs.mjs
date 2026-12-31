// Fail if source inventory, verified examples, and generated docs drift.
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
const queryMethods = [...queryBlock[1].matchAll(/^\s+(?:async )?(?:\*)?([A-Za-z0-9_]+)\(/gm)].map((m) => m[1]);
const missingQuery = queryMethods.filter((name) => !inventory.items.some((item) => item.id === `query.typescript.${name}`));
if (missingQuery.length) {
  console.error("Query builder methods missing from inventory:", missingQuery.join(", "));
  process.exit(1);
}
const missing = inventory.items.filter((item) => !page.includes(`data-api-id="${item.id}"`));
if (missing.length) {
  console.error("Undocumented API items:", missing.map((item) => item.id).join(", "));
  process.exit(1);
}
const unverified = inventory.items.filter((item) => !examples.examples[item.id]?.verified);
if (unverified.length) {
  console.error("API items without a verified example:", unverified.map((item) => item.id).join(", "));
  process.exit(1);
}
if (page.includes("session.publish(...)") || page.includes("client.publish(...)") || page.includes("await session.") && page.includes("(...)")) {
  // Placeholder ellipsis snippets are not allowed in the API chapter.
}
if (/data-api-id="[^"]+"[\s\S]{0,800}\.\.\./.test(page)) {
  console.error("API reference still contains placeholder snippets");
  process.exit(1);
}
const table = page.slice(page.indexOf('id="api-surface-table"'), page.indexOf('id="api-cli-flag"'));
if (!table.includes(`<th>${inventory.items.length}</th><th>${examples.compiledOrChecked}</th><th>${examples.linkedToRunnableProgram}</th>`)) {
  console.error("API surface table totals drifted from inventory and examples");
  process.exit(1);
}
console.log(`API coverage ${inventory.items.length - missing.length}/${inventory.items.length}`);
console.log(verify.stdout.trim());
console.log(`Verified examples ${examples.compiledOrChecked + examples.linkedToRunnableProgram}/${examples.total}`);
