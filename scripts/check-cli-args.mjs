// Parse every documented CLI argument list through the real clap binaries.
// Uses --help so a successful parse exits without starting the broker.
import { readFile } from "node:fs/promises";
import { spawnSync } from "node:child_process";
import { existsSync } from "node:fs";

const root = new URL("../", import.meta.url);
const examples = JSON.parse(await readFile(new URL("website/data/api-examples.json", root), "utf8"));
const inventory = JSON.parse(await readFile(new URL("website/data/api-inventory.json", root), "utf8"));

function bin(name) {
  const debug = new URL(`target/debug/${name}`, root);
  if (existsSync(debug)) return debug.pathname;
  const built = spawnSync("cargo", ["build", "--locked", "-p", name === "volts-cli" ? "volts-cli" : "volts-broker", "--bin", name], {
    cwd: new URL(".", root),
    encoding: "utf8",
    stdio: "inherit",
  });
  if (built.status !== 0) process.exit(built.status ?? 1);
  return debug.pathname;
}

function argsFromSnippet(snippet, binary) {
  const marker = binary === "volts-cli" ? "volts-cli -- " : "-- ";
  const at = snippet.lastIndexOf(marker);
  if (at < 0) {
    if (snippet.includes("volts-cli --")) {
      return snippet.slice(snippet.indexOf("volts-cli --") + "volts-cli --".length).trim();
    }
    throw new Error(`Cannot extract arguments from: ${snippet}`);
  }
  return snippet.slice(at + marker.length).trim();
}

function splitArgs(text) {
  const out = [];
  let cur = "";
  let quote = null;
  for (let i = 0; i < text.length; i++) {
    const ch = text[i];
    if (quote) {
      if (ch === quote) quote = null;
      else cur += ch;
      continue;
    }
    if (ch === "'" || ch === '"') {
      quote = ch;
      continue;
    }
    if (/\s/.test(ch)) {
      if (cur) out.push(cur);
      cur = "";
      continue;
    }
    cur += ch;
  }
  if (cur) out.push(cur);
  return out;
}

const broker = bin("volts-broker");
const cli = bin("volts-cli");
const failures = [];
let checked = 0;

for (const item of inventory.items) {
  if (item.kind !== "cli-flag" && item.kind !== "cli-command") continue;
  const snippet = examples.examples[item.id]?.snippet;
  if (!snippet) {
    failures.push(`${item.id}: missing snippet`);
    continue;
  }
  if (/\bVALUE\b/.test(snippet)) {
    failures.push(`${item.id}: unresolved VALUE placeholder`);
    continue;
  }
  const binary = item.kind === "cli-command" ? "volts-cli" : "volts-broker";
  const exe = binary === "volts-cli" ? cli : broker;
  const args = splitArgs(argsFromSnippet(snippet, binary));
  const result = spawnSync(exe, [...args, "--help"], { encoding: "utf8" });
  checked += 1;
  if (result.status !== 0) {
    failures.push(`${item.id}: ${snippet}\n${(result.stderr || result.stdout).trim()}`);
  }
}

if (failures.length) {
  console.error(`CLI argument parse failed for ${failures.length} documented lists`);
  for (const failure of failures) console.error(failure);
  process.exit(1);
}
console.log(`CLI argument parse ${checked}/${checked}`);
