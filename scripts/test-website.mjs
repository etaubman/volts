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
    if (msg.type() === "error" || msg.type() === "warning") {
      errors.push(`${msg.type()} ${msg.location().url} ${msg.text()}`);
    }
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
  assert.equal(chapters.length, 36);
  assert.deepEqual(await page.evaluate(() => Object.keys(window.VOLTS_CONTENT.pages)), chapters);
  const index = await readFile(new URL("llms.txt", root), "utf8");
  const full = await readFile(new URL("llms-full.txt", root), "utf8");
  const guideHtml = await readFile(new URL("index.html", root), "utf8");
  assert.ok(!/Choose a path/i.test(guideHtml));
  assert.ok(!/TMP/.test(guideHtml), "Corrupt print index: stray TMP token");
  assert.ok(!/private repository/i.test(index), "Stale private-repo wording in llms.txt");
  assert.ok(!/private repository/i.test(full), "Stale private-repo wording in llms-full.txt");
  const paperIndex = guideHtml.match(/<div class="paper-index">[\s\S]*?<\/div>/);
  assert.ok(paperIndex, "Missing .paper-index block");
  const printLinks = [...paperIndex[0].matchAll(/<a href="(#[^"]+)"><b>(\d+)<\/b>/g)];
  assert.equal(printLinks.length, 34, "Print contents index should list 34 chapters");
  printLinks.forEach(([, href, num], i) => {
    assert.match(href, /^#[a-z0-9-]+$/);
    assert.ok(!href.startsWith("#page-"));
    assert.equal(num, String(i + 1).padStart(2, "0"));
  });
  assert.ok(await page.locator(".globalnav a").count() >= 5);
  assert.ok(await page.locator(".home-demo").count() === 1);
  assert.ok(await page.locator("#page-home #home-why-volts").count() === 1);
  assert.match(
    await page.locator("#home-why-volts h2").innerText(),
    /Why Volts\?/,
  );
  assert.ok(await page.locator('#home-why-volts a[href="#why-volts"]').count() === 1);
  await page.goto(base + "#why-volts");
  await page.locator("#page-why-volts").waitFor();
  assert.equal(await page.evaluate(() => document.body.dataset.page), "why-volts");
  assert.match(await page.locator("#page-why-volts h1").innerText(), /Why Volts\?/);
  for (const sel of [".path", ".hub", ".paper-index"]) {
    assert.ok(
      await page.locator(`#page-home ${sel}`).count() > 0,
      `${sel} should live inside #page-home`,
    );
    assert.equal(
      await page.locator(`#main > ${sel}`).count(),
      0,
      `${sel} must not be a direct child of #main`,
    );
  }
  await page.setViewportSize({ width: 1440, height: 900 });
  for (const chapter of ["roadmap", "architecture"]) {
    await page.goto(base + "#" + chapter);
    await page.locator("#page-" + chapter).waitFor();
    const layout = await page.evaluate((name) => {
      const home = document.getElementById("page-home");
      const active = document.getElementById("page-" + name);
      const main = document.getElementById("main");
      const stray = [...main.children].some(
        (el) =>
          el !== home &&
          el !== active &&
          !el.hidden &&
          (el.classList.contains("path") ||
            el.classList.contains("hub") ||
            el.classList.contains("paths") ||
            el.classList.contains("homeband") ||
            el.classList.contains("homeheading")),
      );
      const hubVisible = [...document.querySelectorAll(".path, .hub")]
        .some((el) => el.offsetParent !== null);
      return {
        homeHidden: home.hidden,
        activeTop: active.getBoundingClientRect().top,
        stray,
        hubVisible,
      };
    }, chapter);
    assert.equal(layout.homeHidden, true, `#page-home should be hidden on #${chapter}`);
    assert.ok(layout.activeTop < 200, `#page-${chapter} should start near the top`);
    assert.equal(layout.hubVisible, false, `home hub blocks should be hidden on #${chapter}`);
    assert.equal(layout.stray, false, `no visible home chrome above #page-${chapter}`);
  }
  for (const [, href] of printLinks) {
    const slug = href.slice(1);
    await page.goto(base + href);
    await page.locator("#page-" + slug).waitFor();
    assert.equal(await page.evaluate(() => document.body.dataset.page), slug, href);
    assert.equal(await page.locator("#page-" + slug).evaluate((el) => el.hidden), false);
  }
  await page.goto(base + "#page-architecture");
  await page.locator("#page-architecture").waitFor();
  assert.equal(await page.evaluate(() => document.body.dataset.page), "architecture");
  assert.equal(await page.evaluate(() => location.hash), "#page-architecture");
  assert.match(await page.locator("#page-home h1").innerText(), /Real-time messaging/i);
  assert.ok((await page.locator(".ack-boundary").allTextContents()).length >= 2);
  const hashes = (s) => Array.from(s.matchAll(/\]\(https:\/\/volts\.ethantaubman\.com\/(#[^)]+)\)/g), m => m[1]);
  const expected = chapters.map(name => "#" + name);
  assert.deepEqual(hashes(index), expected);
  assert.deepEqual(hashes(full).slice(0, expected.length), expected);
  const leads = await page.locator(".page .lead").allTextContents();
  for (const lead of leads) assert.ok(index.includes(lead), "Stale chapter description: " + lead);
  const brokenLinks = await page.locator('a[href^="#"]').evaluateAll((links, exported) =>
    links.map((link) => link.hash).concat(exported).filter((hash) => {
      // Print-only links point straight to a section ID. On screen the router uses #chapter/section.
      const [name, section] = hash.slice(1).split("/");
      if (!section && document.getElementById(name)) return false;
      const chapter = document.getElementById("page-" + (name === "sources" ? "about" : name));
      return !chapter || (section && !chapter.contains(document.getElementById(section)));
    }), hashes(full));
  assert.deepEqual(brokenLinks, []);

  async function openChapter(name) {
    await page.goto(base + "#" + name);
    await page.locator("#page-" + name).waitFor();
  }
  for (const chapter of chapters) await openChapter(chapter);
  await openChapter("guarantees");
  assert.match(await page.locator("#page-guarantees h1").innerText(), /Guarantees/i);

  await openChapter("about");
  // Fetch the linked text in the guide's page so the browser stays under /guide/.
  const link = page.getByRole("link", { name: "MIT License", exact: true });
  assert.equal(await link.getAttribute("href"), "LICENSE.txt");
  const notice = await readFile(new URL("../LICENSE", root), "utf8");
  assert.equal(await link.evaluate(async (a) => (await fetch(a.href)).text()), notice);
  for (const guide of [index, full]) {
    assert.ok(guide.includes("[MIT License](https://volts.ethantaubman.com/LICENSE.txt)"));
  }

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

  const catalog = JSON.parse(await readFile(new URL("../examples/catalog.json", root), "utf8"));
  const active = page.locator(".recipe:visible");
  let programs = 0;
  for (const language of catalog) {
    for (const task of language.recipes) {
      const hash = `#examples/${language.id}-${task.id}`;
      await page.goto(base + hash);
      await page.locator(`.recipe.is-current > h2#${language.id}-${task.id}`).waitFor();
      assert.equal(await active.count(), 1);
      assert.equal(await page.innerText(".languages [aria-current]"), language.label);
      assert.equal(await page.innerText(".tasks [aria-current]"), task.title);
      const source = new URL(`../examples/${language.id}/${task.file}`, root);
      assert.deepEqual(await active.locator("pre code").allTextContents(), [
        `./examples/run ${language.id} ${task.id}`,
        (await readFile(source, "utf8")).trimEnd(),
      ]);
      assert.equal(await active.locator(".example-output pre").textContent(), task.output);
      assert.equal(await active.locator(".example-output").evaluate((el) => el.open), true);
      const notes = await active.locator(".example-notes li").count();
      assert.ok(notes >= 2 && notes <= 4);
      const github = active.locator("a.source-link");
      assert.equal(await github.getAttribute("href"),
        `https://github.com/etaubman/volts/blob/main/examples/${language.id}/${task.file}`);
      assert.equal(await github.getAttribute("rel"), "noopener noreferrer");
      assert.equal(await github.getAttribute("target"), "_blank");
      assert.ok(await active.locator("pre code span").count() > 0);
      programs++;
    }
  }
  await openChapter("examples");
  await page.click('.tasks a[href="#examples/rust-replay"]');
  await page.click('.languages a[href="#examples/cpp-replay"]');
  await page.waitForURL(base + "#examples/cpp-replay");
  await page.click('.languages a[href="#examples/java-orders"]');
  await page.goBack();
  await page.locator(".recipe.is-current #cpp-replay").waitFor();
  await page.click("#search");
  await page.fill("#q", "python filter exit");
  await page.click('#results a[href="#examples/python-filter-exit"]');
  await page.locator(".recipe.is-current #python-filter-exit").waitFor();
  assert.equal(await active.locator(".example-output").evaluate((el) => el.open), true);
  assert.match(await active.locator(".example-output pre").innerText(), /FILTER_EXIT/);
  await active.locator(".example-output summary").click();
  assert.equal(await active.locator(".example-output").evaluate((el) => el.open), false);
  await active.locator(".example-output summary").click();
  await page.context().grantPermissions(["clipboard-read", "clipboard-write"]);
  await active.locator("button.copy").first().click();
  await page.waitForFunction(async () =>
    await navigator.clipboard.readText() === "./examples/run python filter-exit");
  const pythonSource = (await readFile(new URL("../examples/python/filter_exit.py", root), "utf8")).trimEnd();
  await active.locator("button.copy").nth(1).click();
  await page.waitForFunction(async (expected) =>
    await navigator.clipboard.readText() === expected, pythonSource);
  await page.goto(base + "#examples/rust-orders");
  await page.locator(".recipe.is-current #rust-orders").waitFor();
  const rustBox = page.locator(".recipe.is-current .codebox").nth(1);
  assert.ok(await rustBox.evaluate((el) => el.classList.contains("is-collapsed")));
  await rustBox.locator("button.expand").click();
  assert.equal(await rustBox.evaluate((el) => el.classList.contains("is-collapsed")), false);
  await page.click('.nav-examples a[href="#examples/javascript-orders"]');
  await page.locator(".recipe.is-current #javascript-orders").waitFor();
  await page.goto(base + "#sdks");
  await page.click('.sdk-index a[href="#examples/csharp-orders"]');
  await page.locator(".recipe.is-current #csharp-orders").waitFor();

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

  await page.setViewportSize({ width: 402, height: 874 });
  await openChapter("home");
  await page.click(".mobilemenu");
  assert.equal(await page.getAttribute(".mobilemenu", "aria-expanded"), "true");
  assert.equal(await page.locator("body.menu-open .globalnav a").count(), 6);
  await page.keyboard.press("Escape");
  await openChapter("quickstart");
  await page.click(".mobilemenu");
  assert.equal(await page.locator("body.menu-open .rail nav a[data-nav]").count(), 36);
  await page.keyboard.press("Escape");
  await page.setViewportSize({ width: 390, height: 844 });
  await page.click(".mobilemenu");
  assert.equal(await page.getAttribute(".mobilemenu", "aria-expanded"), "true");
  await page.keyboard.press("Escape");
  assert.equal(await page.getAttribute(".mobilemenu", "aria-expanded"), "false");
  await page.click(".mobilemenu");
  await page.click('nav a[data-nav="quickstart"]');
  await page.locator("#page-quickstart").waitFor();
  assert.equal(await page.getAttribute(".mobilemenu", "aria-expanded"), "false");
  assert.equal(await page.getAttribute(".rail nav a[aria-current=page]", "data-nav"), "quickstart");
  await openChapter("examples");
  await page.click('.languages a[href="#examples/csharp-orders"]');
  await page.click('.tasks a[href="#examples/csharp-unsubscribe"]');
  await page.locator(".recipe.is-current #csharp-unsubscribe").waitFor();
  assert.equal(await active.locator(".example-output").evaluate((el) => el.open), true);
  assert.match(await active.locator(".example-output pre").innerText(), /Panel stopped/);
  await openChapter("why-volts");
  assert.ok(await page.locator(".gap-compare-table").count() === 1);
  assert.ok(
    await page.locator(".gap-compare-table").evaluate(
      (table) => table.scrollWidth <= table.clientWidth + 1,
    ),
    "gap comparison table should not clip horizontally on mobile",
  );
  assert.match(
    await page.locator('.gap-compare-table td[data-label="What it does not combine"]').last().innerText(),
    /Deterministic reconnect/,
  );
  assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
  assert.deepEqual(await page.context().cookies(), []);
  const storageKeys = await page.evaluate(() => Object.keys(localStorage));
  assert.ok(storageKeys.includes("volts-guide-appearance"));
  assert.ok(storageKeys.every((k) => k.startsWith("volts-guide-")));
  for (const resource of ["llms.txt", "llms-full.txt", "data/sweep_steps.csv"]) {
    const expected = await readFile(new URL(resource, root), "utf8");
    const value = await page.evaluate(async (path) => (await fetch(path)).text(), resource);
    assert.equal(value, expected);
  }
  assert.deepEqual(errors, []);
  console.log(`Verified ${chapters.length} guide pages, ${programs} example sources and commands, mobile navigation, search, filters, theme, playground, screenshots and local downloads.`);
} finally {
  await browser.close();
}
