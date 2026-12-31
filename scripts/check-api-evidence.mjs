// V15: source-only runs must not raise the compiled count, and broken snippets must fail.
import { readFile, writeFile } from "node:fs/promises";
import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("../", import.meta.url));

function run(args, env = {}) {
  return spawnSync(process.execPath, args, {
    cwd: root,
    encoding: "utf8",
    env: { ...process.env, ...env },
  });
}

const full = run(["scripts/verify-api-examples.mjs"]);
if (full.status !== 0) {
  console.error(full.stdout, full.stderr);
  process.exit(1);
}
const fullExamples = JSON.parse(await readFile(new URL("../website/data/api-examples.json", import.meta.url), "utf8"));
const fullCompiled = fullExamples.evidence.compiled;

const sourceOnly = run(["scripts/verify-api-examples.mjs"], { VOLTS_API_SOURCE_ONLY: "1" });
if (sourceOnly.status !== 0) {
  console.error(sourceOnly.stdout, sourceOnly.stderr);
  process.exit(1);
}
const sourceExamples = JSON.parse(await readFile(new URL("../website/data/api-examples.json", import.meta.url), "utf8"));
if (sourceExamples.evidence.compiled > 0) {
  console.error("V15 source-only run raised the compiled count:", sourceExamples.evidence);
  process.exit(1);
}
if (sourceExamples.evidence.compiled > fullCompiled) {
  console.error("V15 source-only compiled count exceeded the full run");
  process.exit(1);
}

const pagePath = new URL("../website/api-body.html", import.meta.url);
const page = await readFile(pagePath, "utf8");
const brokenPage = page.replace(
  /(data-api-id="http.POST._admin_v1_sql"[\s\S]{0,1600})-X POST/,
  "$1",
);
if (brokenPage === page) {
  console.error("V15 could not locate the displayed SQL POST verb");
  process.exit(1);
}
await writeFile(pagePath, brokenPage);
const brokenVerb = spawnSync(process.execPath, ["scripts/check-api-docs.mjs"], { cwd: root, encoding: "utf8" });
await writeFile(pagePath, page);
if (brokenVerb.status === 0) {
  console.error("V15 changing the displayed SQL verb did not fail the checker");
  process.exit(1);
}

const restore = run(["scripts/verify-api-examples.mjs"]);
if (restore.status !== 0) {
  console.error(restore.stdout, restore.stderr);
  process.exit(1);
}
console.log(`V15 evidence fixtures passed; full compiled=${fullCompiled}, source-only compiled=${sourceExamples.evidence.compiled}`);
