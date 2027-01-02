// Acceptance checks for guide audit findings V35–V47.
import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { readFile } from "node:fs/promises";
import { createServer } from "node:http";
import { extname, join } from "node:path";
import { fileURLToPath } from "node:url";

const require = createRequire(new URL("../apps/console/package.json", import.meta.url));
const { chromium } = require("playwright");
const root = fileURLToPath(new URL("../website/", import.meta.url));
const repo = fileURLToPath(new URL("..", import.meta.url));
const html = await readFile(new URL("../website/index.html", import.meta.url), "utf8");
const full = await readFile(new URL("../website/llms-full.txt", import.meta.url), "utf8");
const api = await readFile(new URL("../website/api-body.html", import.meta.url), "utf8");

const banned = [
  "An reading book",
  "FIFO reading",
  "single config for string",
  "request reading",
  "sort-reading",
  "topic owner sensors writes",
  "site.state",
];
for (const phrase of banned) {
  assert.equal(html.includes(phrase), false, phrase);
  assert.equal(full.includes(phrase), false, phrase);
}
assert.match(html, /desk\.state/);
assert.match(api, /data-api-id="/);
assert.equal(api.includes("node scripts/generate-api-docs.mjs"), false);
assert.match(html, /id="page-api"[\s\S]*id="api-mount"/);
assert.match(html, /id="page-missing"/);
assert.match(html, /id="changelog-highlights"|changelog-highlights/);

const types = { ".html": "text/html", ".css": "text/css", ".js": "text/javascript", ".svg": "image/svg+xml", ".png": "image/png", ".txt": "text/plain", ".json": "application/json", ".csv": "text/csv", ".woff2": "font/woff2" };
const server = createServer(async (req, res) => {
  const url = new URL(req.url ?? "/", "http://127.0.0.1");
  const rel = url.pathname === "/" ? "index.html" : url.pathname.slice(1);
  try {
    const body = await readFile(join(root, rel));
    res.writeHead(200, { "content-type": types[extname(rel)] ?? "application/octet-stream" }).end(body);
  } catch {
    res.writeHead(404).end();
  }
});
await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
const origin = `http://127.0.0.1:${server.address().port}/`;
const browser = await chromium.launch({ executablePath: process.env.CHROMIUM_PATH });
try {
  const page = await browser.newPage({ viewport: { width: 1280, height: 800 } });
  await page.goto(origin + "#home");
  const chapters = await page.locator("nav a[data-nav]").evaluateAll((links) => links.map((a) => a.dataset.nav));
  assert.equal(chapters.length, 64);

  for (const width of [390, 1280]) {
    await page.setViewportSize({ width, height: 844 });
    for (const chapter of chapters) {
      await page.goto(origin + "#" + chapter);
      await page.locator("#page-" + chapter).waitFor();
      await page.locator(`nav a[data-nav="${chapter}"][aria-current=page]`).waitFor({ state: "attached" });
      const currentGlobal = await page.locator(".globalnav a[aria-current=page]").count();
      assert.equal(currentGlobal, 1, `${chapter} at ${width}px needs one current global item`);
      const rail = await page.getAttribute(`nav a[data-nav="${chapter}"]`, "aria-current");
      assert.equal(rail, "page");
    }
  }

  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto(origin + "#home");
  await page.click(".mobilemenu");
  assert.equal(await page.getAttribute(".mobilemenu", "aria-expanded"), "true");
  await page.keyboard.press("Tab");
  await page.keyboard.press("Escape");
  assert.equal(await page.getAttribute(".mobilemenu", "aria-expanded"), "false");

  await page.goto(origin + "#first-order");
  await page.locator("#page-first-reading").waitFor();
  assert.equal(await page.evaluate(() => location.hash), "#first-reading");
  await page.goto(origin + "#examples/python-orders");
  await page.locator("#python-readings").waitFor();
  assert.match(page.url(), /python-readings/);
  await page.goto(origin + "#not-a-chapter");
  await page.locator("#page-missing").waitFor();

  await page.goto(origin + "#examples/python-snapshot");
  await page.locator(".recipe.is-current #python-snapshot").waitFor();
  const toc = await page.locator("#page-examples .toc a").allTextContents();
  assert.ok(toc.length < 10, "recipe outline should not list every hidden recipe");

  await page.goto(origin + "#changelog/changelog-highlights");
  await page.locator("#changelog-highlights").waitFor();
  assert.equal(await page.locator("#page-changelog pre.license").count(), 0);

  await page.goto(origin + "#why-volts");
  assert.match(await page.locator("#page-why-volts").innerText(), /live table of current rows/i);
  assert.match(await page.locator("#page-why-volts").innerText(), /Every change after a saved position/);
  assert.match(await page.locator("#page-why-volts").innerText(), /One worker to own a job/);

  await page.goto(origin + "#use-live-grid");
  assert.match(await page.locator("#page-use-live-grid").innerText(), /Precondition/);
  assert.match(await page.locator("#page-use-live-grid").innerText(), /Failure drill/);

  const before = html.length;
  assert.ok(before < 1230743, "initial HTML should be smaller after deferring the API body");
  console.log(`P2/P3 acceptance passed. Initial HTML ${before} bytes. Repo ${repo}`);
} finally {
  await browser.close();
  await new Promise((resolve, reject) => server.close((err) => err ? reject(err) : resolve()));
}
