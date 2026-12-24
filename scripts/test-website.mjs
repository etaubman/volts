// Reuse the console's browser tooling. The guide itself needs no build or dependencies.
import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { readFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";

const require = createRequire(new URL("../apps/console/package.json", import.meta.url));
const { chromium } = require("playwright");
const root = new URL("../website/", import.meta.url);
const base = "http://127.0.0.1:8081/guide/";
const browser = await chromium.launch({ executablePath: process.env.CHROMIUM_PATH });
try {
  const page = await browser.newPage({ serviceWorkers: "block" });
  page.setDefaultTimeout(5000);
  const errors = [];
  page.on("pageerror", (error) => errors.push(error.message));
  page.on("console", (msg) => {
    if (msg.type() === "error") errors.push(msg.text());
  });

  // Intercept every request before it leaves Chromium. Only static files below /guide/ may load.
  await page.route("**/*", async (route) => {
    const request = route.request();
    const url = request.url();
    const path = url.slice(base.length) || "index.html";
    if (request.method() === "GET" && url.startsWith(base) &&
        /^[a-zA-Z0-9_/-]+\.(html|css|js|svg|png|woff2|csv|txt)$/.test(path)) {
      const file = new URL(path, root);
      if (file.href.startsWith(root.href)) {
        try {
          await route.fulfill({ path: fileURLToPath(file) });
          return;
        } catch (err) {
          errors.push(err.message);
        }
      }
    }
    errors.push(`Unexpected request: ${request.method()} ${url}`);
    await route.abort();
  });

  await page.goto(base);
  const chapters = await page.locator("nav a[data-nav]").evaluateAll((links) =>
    links.map((a) => a.dataset.nav));
  assert.equal(chapters.length, 32);
  const brokenLinks = await page.locator('a[href^="#"]').evaluateAll((links) =>
    links.map((link) => link.hash).filter((hash) => {
      // Print-only links point straight to a section ID. On screen the router uses #chapter/section.
      const [name, section] = hash.slice(1).split("/");
      if (!section && document.getElementById(name)) return false;
      const chapter = document.getElementById("page-" + (name === "sources" ? "about" : name));
      return !chapter || (section && !chapter.contains(document.getElementById(section)));
    }));
  assert.deepEqual(brokenLinks, []);

  async function openChapter(name) {
    await page.goto(base + "#" + name);
    await page.locator("#page-" + name).waitFor();
  }
  for (const chapter of chapters) await openChapter(chapter);

  await openChapter("home");
  await page.click("#theme");
  assert.equal(await page.getAttribute("html", "data-theme"), "light");
  await page.reload();
  assert.equal(await page.getAttribute("html", "data-theme"), "light");
  await page.click("#search");
  await page.fill("#q", "this-chapter-does-not-exist");
  await page.locator("#results .nohits").waitFor();
  await page.fill("#q", "snapshot");
  const firstResult = page.locator("#results .result").first();
  await firstResult.waitFor();
  const destination = await firstResult.getAttribute("href");
  await page.keyboard.press("ArrowDown");
  assert.ok(await firstResult.evaluate((el) => document.activeElement === el));
  await page.keyboard.press("Enter");
  await page.waitForURL(base + destination);
  assert.equal(await page.locator("#find").isVisible(), false);
  await page.keyboard.press("Control+k");
  await page.locator("#find").waitFor();
  await page.keyboard.press("Escape");

  await openChapter("lab");
  await page.click(".lab-next");
  await page.click(".lab-next");
  assert.match(await page.innerText(".lab-panes"), /FILTER_EXIT/);

  assert.ok(await page.locator(".lab-next").isDisabled());
  await page.locator("[data-lab-filter]").last().click();
  assert.doesNotMatch(await page.innerText(".lab-panes"), /FILTER_EXIT/);
  await page.click(".lab-delta");
  await page.click(".lab-prior");
  assert.match(await page.innerText(".lab-explain"), /Merge the changed fields/);
  await page.locator("[data-lab-step]").first().click();
  assert.ok(await page.locator(".lab-prior").isDisabled());

  await openChapter("errors");
  const errorCount = await page.locator(".erritem").count();
  await page.fill("#errq", "slow_client");
  const matches = await page.locator(".erritem:visible").allTextContents();
  assert.ok(matches.length > 0 && matches.length < errorCount);
  assert.ok(matches.every((text) => text.includes("SLOW_CLIENT")));
  await page.fill("#errq", "");
  assert.equal(await page.innerText("#errcount"), errorCount + " results");

  await openChapter("screens");
  await page.click('.zoom[data-show="0"]');
  const firstTitle = await page.innerText("#svtitle");
  await page.click("#svnext");
  assert.notEqual(await page.innerText("#svtitle"), firstTitle);
  await page.keyboard.press("ArrowLeft");
  assert.equal(await page.innerText("#svtitle"), firstTitle);
  await page.locator("#screenview img").evaluate((image) => image.decode());
  await page.keyboard.press("Escape");

  await page.click("#ai-open");
  await page.locator("#ai-size").filter({ hasText: "KB" }).waitFor();
  await page.click("#ai-close");

  await page.setViewportSize({ width: 390, height: 844 });
  await page.click(".mobilemenu");
  assert.equal(await page.getAttribute(".mobilemenu", "aria-expanded"), "true");
  await page.keyboard.press("Escape");
  assert.equal(await page.getAttribute(".mobilemenu", "aria-expanded"), "false");
  await page.click(".mobilemenu");
  await page.click('nav a[data-nav="quickstart"]');
  await page.locator("#page-quickstart").waitFor();
  assert.equal(await page.getAttribute(".mobilemenu", "aria-expanded"), "false");
  assert.equal(await page.getAttribute("nav a[aria-current=page]", "data-nav"), "quickstart");
  assert.deepEqual(await page.context().cookies(), []);
  assert.deepEqual(await page.evaluate(() => Object.keys(localStorage)), ["volts-guide-appearance"]);
  for (const resource of ["llms.txt", "llms-full.txt", "data/sweep_steps.csv"]) {
    const expected = await readFile(new URL(resource, root), "utf8");
    const value = await page.evaluate(async (path) => (await fetch(path)).text(), resource);
    assert.equal(value, expected);
  }
  assert.deepEqual(errors, []);
  console.log(`Verified ${chapters.length} guide pages, mobile navigation, search, filters, theme, message lab, screenshots and local downloads.`);
} finally {
  await browser.close();
}
