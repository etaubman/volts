// Fail if guide generation is nondeterministic or check mode would rewrite tracked files.
import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("..", import.meta.url));
const tracked = [
  "website/index.html",
  "website/api-body.html",
  "website/js/content.js",
  "website/llms.txt",
  "website/llms-full.txt",
  "website/data/generated-pages.json",
  "website/data/api-inventory.json",
  "website/data/api-examples.json",
  "ROADMAP.md",
];

function run(script) {
  const result = spawnSync(process.execPath, [script], { cwd: root, encoding: "utf8" });
  if (result.status !== 0) {
    console.error(result.stdout, result.stderr);
    process.exit(result.status ?? 1);
  }
}

async function digest() {
  const hash = createHash("sha256");
  for (const path of tracked) {
    hash.update(path);
    hash.update(await readFile(join(root, path)));
  }
  return hash.digest("hex");
}

const before = {};
for (const path of tracked) before[path] = await readFile(join(root, path), "utf8");

run("scripts/render-docs-pages.mjs");
run("scripts/rewrite-docs.mjs");
run("scripts/check-roadmap.mjs");
const first = await digest();
run("scripts/render-docs-pages.mjs");
run("scripts/rewrite-docs.mjs");
run("scripts/check-roadmap.mjs");
const second = await digest();
if (first !== second) {
  console.error("Guide generation is not deterministic");
  process.exit(1);
}

for (const path of tracked) {
  const after = await readFile(join(root, path), "utf8");
  if (after !== before[path]) {
    console.error(`${path} changed during generation. Commit the regenerated guide.`);
    process.exit(1);
  }
}

const api = await readFile(join(root, "website/api-body.html"), "utf8");
const inventory = JSON.parse(await readFile(join(root, "website/data/api-inventory.json"), "utf8"));
const mutated = api.replace(/data-api-id="[^"]+"/, 'data-api-id="mutated-example"');
if (mutated === api) throw new Error("API body has no data-api-id to mutate");
const missing = inventory.items.filter((item) => !mutated.includes(`data-api-id="${item.id}"`));
if (!missing.length) {
  console.error("Mutating a rendered API id was not detected");
  process.exit(1);
}

console.log("Guide generation is deterministic and check mode left tracked files unchanged.");
