// Fail if source inventory and generated docs drift.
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
const inventory = JSON.parse(after);
const page = await readFile(new URL("website/index.html", root), "utf8");
const missing = inventory.items.filter((item) => !page.includes(`data-api-id="${item.id}"`));
if (missing.length) {
  console.error("Undocumented API items:", missing.map((item) => item.id).join(", "));
  process.exit(1);
}
console.log(`API coverage ${inventory.items.length - missing.length}/${inventory.items.length}`);
