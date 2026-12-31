// Pin product tag and guide checkout example catalogs separately.
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { readFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("..", import.meta.url));
const pin = JSON.parse(await readFile(new URL("../docs/guide-revision.json", import.meta.url), "utf8"));
const catalog = JSON.parse(await readFile(new URL("../examples/catalog.json", import.meta.url), "utf8"));
const ids = catalog.flatMap((lang) => lang.recipes.map((recipe) => `${lang.id}/${recipe.id}`));
assert.equal(ids.length, pin.guideExampleCount);
assert.ok(catalog.every((lang) => lang.recipes[0].id === pin.guideIntroTask));
assert.deepEqual(catalog.map((lang) => lang.id), pin.guideLanguages);

const tagCatalog = JSON.parse(execFileSync("git", ["show", `${pin.productTag}:examples/catalog.json`], {
  cwd: root,
  encoding: "utf8",
}));
const tagIds = tagCatalog.flatMap((lang) => lang.recipes.map((recipe) => `${lang.id}/${recipe.id}`));
assert.equal(tagIds.length, pin.productExampleCount);
assert.ok(tagCatalog.every((lang) => lang.recipes[0].id === pin.productIntroTask));
assert.equal(execFileSync("git", ["rev-parse", `${pin.productTag}^{commit}`], { cwd: root, encoding: "utf8" }).trim(), pin.productCommit);

const html = await readFile(new URL("../website/index.html", import.meta.url), "utf8");
assert.match(html, /v0\.1\.4/);
assert.match(html, new RegExp(pin.productCommit.slice(0, 8)));
assert.match(html, /39/);
const pinned = html.match(/blob\/([0-9a-f]{40})\/examples\/typescript\/readings\.mts/);
assert.ok(pinned, "example source links must pin a commit");
execFileSync("git", ["cat-file", "-e", `${pinned[1]}^{commit}`], { cwd: root });
execFileSync("git", ["merge-base", "--is-ancestor", pinned[1], "HEAD"], { cwd: root });
console.log(`Product ${pin.productTag} has ${tagIds.length} examples; this guide checkout has ${ids.length}.`);
