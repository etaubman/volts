// Reuse the console's browser tooling. The guide itself needs no build or dependencies.
import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { readFile } from "node:fs/promises";
import { createServer } from "node:http";
import { fileURLToPath } from "node:url";
import { spawnSync } from "node:child_process";
import { extname, join } from "node:path";

const drift = spawnSync(process.execPath, ["scripts/check-api-docs.mjs"], {
  cwd: fileURLToPath(new URL("..", import.meta.url)),
  encoding: "utf8",
});
if (drift.status !== 0) {
  console.error(drift.stdout, drift.stderr);
  process.exit(drift.status ?? 1);
}
console.log(drift.stdout.trim());
const roadmapCheck = spawnSync(process.execPath, ["scripts/check-roadmap.mjs"], {
  cwd: fileURLToPath(new URL("..", import.meta.url)),
  encoding: "utf8",
});
if (roadmapCheck.status !== 0) {
  console.error(roadmapCheck.stdout, roadmapCheck.stderr);
  process.exit(roadmapCheck.status ?? 1);
}
console.log(roadmapCheck.stdout.trim());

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
        /^[a-zA-Z0-9_/-]+\.(html|css|js|svg|png|woff2|csv|txt|json)$/.test(path)) {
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
  assert.equal(chapters.length, 54);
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
  assert.equal(printLinks.length, chapters.length - 1);
  printLinks.forEach(([, href, num], i) => {
    assert.match(href, /^#[a-z0-9-]+$/);
    assert.ok(!href.startsWith("#page-"));
    assert.equal(num, String(i + 1).padStart(2, "0"));
  });
  assert.ok(await page.locator(".globalnav a").count() >= 5);
  assert.equal(await page.locator(".home-demo").count(), 0);
  assert.match(await page.locator("#page-home h1").innerText(), /What is Volts\?/);
  const homeSectionIds = ["home-what", "home-why", "home-when", "home-when-not", "home-get-started"];
  const homeSectionOrder = await page.locator("#page-home .home-section").evaluateAll((nodes) => nodes.map((n) => n.id));
  assert.deepEqual(homeSectionOrder, homeSectionIds);
  assert.deepEqual(
    await page.locator("#page-home .home-section > h2").allTextContents(),
    ["What it is", "Why use it", "When to use it", "When not to use it", "Get started"],
  );
  assert.ok(await page.locator("#home-install").count() === 1);
  assert.ok(await page.locator("#home-broker").count() === 1);
  assert.ok(await page.locator("#home-pubsub").count() === 1);
  await page.goto(base + "#home-install");
  await page.locator("#page-home").waitFor();
  assert.equal(await page.evaluate(() => document.body.dataset.page), "home");
  assert.equal(await page.locator("#home-install").evaluate((el) => el.getBoundingClientRect().top < innerHeight), true);
  assert.equal(await page.locator('nav a[data-nav="home"]').innerText(), "What is Volts?");
  assert.equal(await page.locator('nav a[data-nav="quickstart"]').innerText(), "Install and run");
  const homeHrefs = await page.locator("#page-home a[href^='#']").evaluateAll((links) => links.map((a) => a.getAttribute("href")));
  assert.ok(homeHrefs.length > 0);
  for (const href of homeHrefs) {
    const [name, section] = href.slice(1).split("/");
    if (!section && (await page.locator(`[id="${name}"]`).count()) > 0) continue;
    const chapter = name === "sources" ? "about" : name;
    assert.ok(await page.locator("#page-" + chapter).count() === 1, "home link missing chapter " + href);
    if (section) assert.ok(await page.locator(`#page-${chapter} [id="${section}"]`).count() === 1, "home link missing section " + href);
  }
  for (const useCase of ["use-live-grid", "use-replication", "use-cache", "use-dashboards", "use-queues", "use-config", "use-replay", "use-collab"]) {
    assert.ok(homeHrefs.includes("#" + useCase), "home missing use-case link " + useCase);
  }
  await page.goto(base + "#why-volts");
  await page.locator("#page-why-volts").waitFor();
  assert.equal(await page.evaluate(() => document.body.dataset.page), "why-volts");
  assert.match(await page.locator("#page-why-volts h1").innerText(), /When to use Volts/);
  for (const sel of [".hub", ".paper-index"]) {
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
  assert.match(await page.locator("#page-home h1").innerText(), /What is Volts\?/);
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

  assert.deepEqual(printLinks.map(([, hash]) => hash), expected.slice(1));
  assert.deepEqual(hashes(full.split("\n").filter(line => line.includes("Open this chapter")).join("\n")), expected);
  assert.deepEqual(await page.locator(".page").evaluateAll(nodes => nodes.map(n => n.dataset.key)), chapters);
  assert.deepEqual(await page.locator(".hub a").evaluateAll(nodes => nodes.map(n => n.hash).sort()), expected.slice(1).sort());
  const pagers = await page.locator(".articlepage .pager").evaluateAll(nodes =>
    nodes.map(pager => [...pager.querySelectorAll("a")].map(a => a.hash)));
  assert.deepEqual(pagers, expected.slice(1).map((_, i) => [expected[i], expected[i + 2] ?? "#home"]));

  for (const chapter of chapters) {
    if (chapter === "home") continue;
    await page.goto(base + "#" + chapter);
    await page.locator("#page-" + chapter).waitFor();
    const tocCheck = await page.evaluate((name) => {
      const section = document.getElementById("page-" + name);
      const headings = [...section.querySelectorAll(".prose h2, .prose h3")].filter((heading) => !heading.closest("[hidden]") && !heading.closest(".recipe:not(.is-current)"));
      const links = [...section.querySelectorAll(".toc a[href*='/']")];
      const missing = headings.filter((heading) => !heading.id || !links.some((link) => link.hash === "#" + name + "/" + heading.id));
      return { headingCount: headings.length, linkCount: links.length, missing: missing.map((heading) => heading.textContent.trim()) };
    }, chapter);
    assert.equal(tocCheck.missing.length, 0, `#${chapter} TOC missing headings: ${tocCheck.missing.join(", ")}`);
    assert.equal(tocCheck.linkCount, tocCheck.headingCount, `#${chapter} TOC link count`);
  }
  await page.setViewportSize({ width: 1440, height: 900 });
  await page.goto(base + "#quickstart");
  await page.locator("#quickstart-4-inspect-or-stop").evaluate((heading) => heading.scrollIntoView({ block: "start" }));
  await page.waitForTimeout(400);
  assert.equal(
    await page.locator("#page-quickstart .toc a.here").getAttribute("href"),
    "#quickstart/quickstart-4-inspect-or-stop",
  );
  await page.locator('#page-quickstart .toc a[href="#quickstart/quickstart-2-start-the-server"]').focus();
  assert.equal(await page.evaluate(() => document.activeElement?.getAttribute("href")), "#quickstart/quickstart-2-start-the-server");

  // Check HTML, generated navigation and both downloads without allowing external requests.
  const ids = await page.locator("[id]").evaluateAll(nodes => nodes.map(node => node.id));
  assert.deepEqual(ids.filter((id, i) => ids.indexOf(id) !== i), []);
  const destinations = await page.locator('a[href],link[href],script[src],img[src],meta[property="og:image"]')
    .evaluateAll(nodes => nodes.map(n => n.href || n.src || n.content));
  const paths = new Set(destinations.map(url => url.replace("https://volts.ethantaubman.com/", base)));
  for (const match of (index + full).matchAll(/\]\((https:\/\/[^)]+)\)/g)) {
    paths.add(match[1].replace("https://volts.ethantaubman.com/", base));
  }
  const repo = "https://github.com/etaubman/volts";
  const routes = [];
  for (const path of paths) {
    if (path === repo || path === base) continue;
    if (path.startsWith(base + "#")) {
      routes.push(path.slice(base.length));
      continue;
    }
    if (/^https:\/\/github\.com\/etaubman\/volts\/(releases\/tag\/v0\.(1\.[34]|2\.0)|pull\/\d+|issues\/\d+|commit\/[0-9a-f]+)$/.test(path)) continue;
    const shaPrefix = path.match(/^https:\/\/github\.com\/etaubman\/volts\/blob\/[0-9a-f]{40}\//);
    const prefix = path.startsWith(base) ? base : (shaPrefix ? shaPrefix[0] : repo + "/blob/main/");
    assert.ok(path.startsWith(prefix), path);
    const dir = prefix === base ? root : new URL("../", root);
    const file = new URL(path.slice(prefix.length), dir);
    assert.ok(file.href.startsWith(dir.href), path);
    assert.ok((await readFile(file)).length, path);
  }
  const unreachable = await page.evaluate(async (hashes) => {
    const failed = [];
    for (const hash of hashes) {
      history.replaceState(null, "", hash);
      dispatchEvent(new HashChangeEvent("hashchange"));
      const [key, fragment] = hash.slice(1).split("/");
      if (key === "main") {
        if (document.activeElement.id !== "main") failed.push(hash);
        continue;
      }
      const name = key === "sources" ? "about" : key;
      if (name === "api") {
        for (let i = 0; i < 40 && document.getElementById("api-mount")?.dataset.ready !== "1"; i++) {
          await new Promise((resolve) => setTimeout(resolve, 25));
        }
      } else {
        await new Promise((resolve) => setTimeout(resolve, 0));
      }
      const dest = document.getElementById(fragment || "page-" + name);
      if (document.body.dataset.page !== name || !dest?.getClientRects().length) failed.push(hash);
    }
    return failed;
  }, routes);
  assert.deepEqual(unreachable, []);
  console.log("Verified", paths.size, "unique destinations including", routes.length, "guide routes.");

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

  async function firstSearch(term) {
    await page.click("#search");
    await page.fill("#q", term);
    const hit = page.locator("#results .result").first();
    await hit.waitFor();
    return hit;
  }
  let hit = await firstSearch("SLOW_CLIENT");
  assert.equal(await hit.getAttribute("href"), "#errors/err-SLOW_CLIENT");
  await hit.click();
  await page.waitForURL(base + "#errors/err-SLOW_CLIENT");
  const slow = page.locator("#err-SLOW_CLIENT");
  await slow.waitFor();
  assert.ok(await slow.evaluate((el) => el.getBoundingClientRect().top >= 60));
  hit = await firstSearch("--ws-bind");
  assert.equal(await hit.getAttribute("href"), "#api/api-cli-ws_bind");
  await hit.click();
  await page.waitForURL(base + "#api/api-cli-ws_bind");
  assert.ok(await page.locator("#api-cli-ws_bind").evaluate((el) => el.getBoundingClientRect().top >= 60));
  hit = await firstSearch("asOfTime");
  assert.equal(await hit.getAttribute("href"), "#api/api-query-typescript-asOfTime");
  await hit.click();
  await page.waitForURL(base + "#api/api-query-typescript-asOfTime");
  hit = await firstSearch("promotion path");
  const promotionHref = await hit.getAttribute("href");
  assert.match(promotionHref, /clustering-rehearse-a-planned-promotion/);
  await page.keyboard.press("Escape");

  async function assertSearchSnippets(width) {
    await page.setViewportSize({ width, height: 900 });
    await page.goto(base + "#home");
    await page.click("#search");
    await page.fill("#q", "SLOW_CLIENT");
    await page.locator("#results .result").first().waitFor();
    const snippets = await page.locator("#results .result span").allTextContents();
    assert.ok(snippets.length > 0, `SLOW_CLIENT search at ${width}px returned no snippets`);
    for (const snippet of snippets) {
      assert.doesNotMatch(snippet, /[A-Z_]{3,}[A-Z][a-z]/, `glued search snippet at ${width}px: ${snippet}`);
    }
    assert.ok(snippets.some((snippet) => snippet.includes("SLOW_CLIENT Runtime")), `missing separated SLOW_CLIENT Runtime snippet at ${width}px`);
    await page.keyboard.press("Escape");
  }
  await assertSearchSnippets(1440);
  await assertSearchSnippets(390);
  await page.setViewportSize({ width: 1440, height: 900 });

  await page.context().grantPermissions(["clipboard-read", "clipboard-write"]);
  await page.goto(base + "#examples/javascript-readings");
  await page.locator(".recipe.is-current #javascript-readings").waitFor();
  await page.click("#ai-open");
  await page.locator("#ai-dialog").waitFor();
  await page.click("#ai-copy-page");
  const exampleCopy = await page.evaluate(() => navigator.clipboard.readText());
  assert.match(exampleCopy, /Volts developer guide/);
  assert.match(exampleCopy, /javascript-readings|#examples\/javascript-readings|Publish and subscribe/);
  assert.equal((exampleCopy.match(/```/g) || []).length % 2, 0);
  assert.ok(!exampleCopy.includes("Copy page as Markdown"));
  await page.keyboard.press("Escape");
  await page.goto(base + "#api/api-query-typescript-asOfTime");
  await page.locator("#api-query-typescript-asOfTime").waitFor();
  await page.click("#ai-open");
  await page.click("#ai-copy-page");
  const apiCopy = await page.evaluate(() => navigator.clipboard.readText());
  assert.match(apiCopy, /asOfTime/);
  assert.equal((apiCopy.match(/asOfTime/g) || []).length >= 1, true);
  assert.ok(!apiCopy.includes("Copy this page"));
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
      const href = await github.getAttribute("href");
      const pinned = href?.match(/^https:\/\/github\.com\/etaubman\/volts\/blob\/([0-9a-f]{40})\/examples\/([^/]+)\/([^/]+)$/);
      assert.ok(pinned, href);
      assert.equal(pinned[2], language.id);
      assert.equal(pinned[3], task.file);
      assert.equal(spawnSync("git", ["cat-file", "-e", `${pinned[1]}^{commit}`], {
        cwd: fileURLToPath(new URL("..", import.meta.url)),
      }).status, 0);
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
  await page.click('.languages a[href="#examples/java-readings"]');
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
  await page.goto(base + "#examples/rust-readings");
  await page.locator(".recipe.is-current #rust-readings").waitFor();
  const rustBox = page.locator(".recipe.is-current .codebox").nth(1);
  assert.ok(await rustBox.evaluate((el) => el.classList.contains("is-collapsed")));
  await rustBox.locator("button.expand").click();
  assert.equal(await rustBox.evaluate((el) => el.classList.contains("is-collapsed")), false);
  await page.click('.nav-examples a[href="#examples/javascript-readings"]');
  await page.locator(".recipe.is-current #javascript-readings").waitFor();
  await page.goto(base + "#sdks");
  await page.click('.sdk-index a[href="#examples/csharp-readings"]');
  await page.locator(".recipe.is-current #csharp-readings").waitFor();


  await openChapter("home");
  await page.setViewportSize({ width: 402, height: 874 });
  const printBox = await page.locator("#print").boundingBox();
  assert.ok(printBox && printBox.x + printBox.width <= 402, "Print button clipped at 402px");
  await page.setViewportSize({ width: 1440, height: 900 });
  await openChapter("use-cases");
  assert.match(await page.locator("#page-use-cases h1").innerText(), /Use cases/);
  const useCaseCards = await page.locator("#page-use-cases .use-card").evaluateAll((cards) => cards.map((card) => ({
    title: card.querySelector("strong")?.textContent ?? "",
    lists: card.querySelectorAll("ul.use-examples").length,
    bullets: [...card.querySelectorAll("ul.use-examples > li")].map((li) => li.textContent.trim()),
    afterDescription: (() => {
      const description = card.querySelector("span");
      const list = card.querySelector("ul.use-examples");
      return Boolean(description && list && (description.compareDocumentPosition(list) & Node.DOCUMENT_POSITION_FOLLOWING));
    })(),
  })));
  assert.equal(useCaseCards.length, 8, "Use cases index lists eight pattern cards");
  const llmsFullUseCases = await readFile(new URL("llms-full.txt", root), "utf8");
  for (const card of useCaseCards) {
    assert.equal(card.lists, 1, `${card.title}: exactly one example list`);
    assert.equal(card.bullets.length, 3, `${card.title}: exactly 3 example bullets`);
    assert.ok(card.afterDescription, `${card.title}: examples follow the description`);
    for (const bullet of card.bullets) {
      assert.ok(bullet.length > 0, `${card.title}: empty example bullet`);
      assert.ok(llmsFullUseCases.includes(`- ${bullet}`), `${card.title}: llms-full.txt is missing example "${bullet}"`);
    }
  }
  await openChapter("use-live-grid");
  assert.ok(await page.locator("#page-use-live-grid svg").count() >= 1);
  const liveGridOrder = await page.locator("#page-use-live-grid .prose").evaluate((prose) => {
    const lead = prose.querySelector(".lead");
    const code = prose.querySelector(".codebox");
    return Boolean(lead && code && (lead.compareDocumentPosition(code) & Node.DOCUMENT_POSITION_FOLLOWING));
  });
  assert.equal(liveGridOrder, true, "use-case problem statement must come before the code");
  assert.equal(await page.locator("#page-first-reading > article > .codebox").count(), 1);
  await openChapter("query-builders");
  assert.match(await page.locator("#page-query-builders h1").innerText(), /Query builders/);
  await page.setViewportSize({ width: 402, height: 874 });
  const planField = await page.locator("#page-query-builders .tablewrap").first().evaluate((wrap) => {
    const article = wrap.closest("article").getBoundingClientRect();
    const wrapRect = wrap.getBoundingClientRect();
    return {
      wrapFitsColumn: wrapRect.left >= article.left - 1 && wrapRect.right <= article.right + 1,
    };
  });
  assert.equal(planField.wrapFitsColumn, true, "Query builders table wrapper must stay inside the column at 402px");
  await page.setViewportSize({ width: 1440, height: 900 });
  await openChapter("whats-new");
  assert.match(await page.locator("#page-whats-new h1").innerText(), /What's new/);
  await openChapter("architecture-detail");
  assert.ok(await page.locator("#page-architecture-detail svg").count() >= 3);
  await openChapter("sizing");
  assert.match(await page.locator("#page-sizing h1").innerText(), /Hardware sizing/);
  await openChapter("latency");
  assert.match(await page.locator("#page-latency h1").innerText(), /Latency/);
  await openChapter("use-live-grid");
  assert.equal(await page.locator('#page-use-live-grid a[href="#sizing/sizing-live-grid"]').count(), 1);
  assert.equal(await page.locator('#page-use-live-grid a[href="#latency"]').count() >= 1, true);
  assert.ok(await page.locator("#arch-replication").count() === 1);

  await openChapter("architecture");
  for (const route of ["publish", "subscribe", "storage", "replica"]) {
    await page.click('[data-route="' + route + '"]');
    const steps = await page.locator("[data-component][data-step]").evaluateAll(
      nodes => nodes.map(n => Number(n.dataset.step)).sort());
    assert.ok(steps.length >= 4);
    assert.deepEqual(steps, steps.map((_, i) => i + 1));
  }
  for (let i = 0; i < 9; i++) {
    await page.click('[data-component="' + i + '"]');
    assert.equal(await page.getAttribute("[data-detail]:visible", "data-detail"), String(i));
    assert.equal(await page.locator("[data-detail]:visible a").count(), 1);
  }
  await openChapter("read-path");
  for (let i = 0; i < 7; i++) {
    assert.equal(await page.locator(".trace-point:visible").count(), 1);
    assert.ok(await page.locator(".trace-point").nth(i).isVisible());
    await page.click("#later");
  }
  assert.ok(await page.locator("#earlier").isDisabled());

  await openChapter("performance");
  const csv = await readFile(new URL("data/sustained-scaling.csv", root), "utf8");
  assert.equal(csv, await readFile(new URL("../docs/operations/sustained-scaling.csv", root), "utf8"));
  const [header, ...rows] = csv.trim().split(/\r?\n/).map(line => line.split(","));
  assert.equal(rows.length, 18);
  const counts = [...new Set(rows.map(row => +row[header.indexOf("subscribers")]))].sort((a,b) => a-b);
  assert.equal(await page.locator("#scaling-points tbody tr").count(), counts.length);
  for (const [i, n] of counts.entries()) {
    const trials = rows.filter(row => +row[header.indexOf("subscribers")] === n);
    assert.equal(trials.length, 3);
    const values = key => trials.map(row => +row[header.indexOf(key)]).sort((a,b) => a-b);
    const range = values("p99_us");
    const median = range[1];
    const limit = values("proposed_budget_us")[1];
    const label = range[0] === range[2] ? String(median) : range[0] + "–" + range[2];
    const cells = page.locator("#scaling-points tbody tr").nth(i).locator("th,td");
    assert.deepEqual(await cells.allTextContents(), [n, median, label, values("worst_p999_us")[1], limit].map(String));
    await page.click('.curve-controls [data-count="' + n + '"]');
    assert.equal(await page.textContent(".curve-label"), String(median));
    assert.equal(await page.textContent(".curve-inspect strong"), median + " µs p99");
  }

  await openChapter("configuration");
  await page.click("#search");
  await page.fill("#q", "core pinning");
  await page.click('#results a[href="#configuration/hardware"]');
  await page.waitForURL(base + "#configuration/hardware");
  const placement = await readFile(new URL("data/placement-checks.csv", root), "utf8");
  const [fields, ...runs] = placement.trim().split(/\r?\n/).map(line => line.split(","));
  assert.equal(runs.length, 3);
  for (const [i, run] of runs.entries()) {
    const get = key => run[fields.indexOf(key)];
    const row = page.locator("#placement-results tbody tr").nth(i);
    const mode = page.locator('[data-placement="' + get("mode") + '"]');
    assert.deepEqual(await row.locator("th,td").allTextContents(), [
      await mode.textContent(), get("worst_p99_us") + " µs", get("max_reader_p999_us") + " µs",
      Math.round(+get("broker_cpu_pct")) + "%",
    ]);
  }
  const command = page.locator("#cpu-command code");
  const baseline = await command.textContent();
  assert.doesNotMatch(baseline, /taskset|TOPIC_OWNER_PIN/);
  await page.click('[data-placement="owner"]');
  assert.match(await command.textContent(), /VOLTS_TOPIC_OWNER_PIN=1/);
  await page.click('[data-placement="split"]');
  await page.fill("#core-groups", "3,15 4,16\n5,17 6,18");
  assert.match(await command.textContent(), /BROKER_CPUS=3,15,4,16 PUBLISHER_CPUS=5,17,6,18 VOLTS_BENCH_CLIENT_CPUS=5,17,6,18/);
  assert.match(await command.textContent(), /taskset -c 5,17,6,18 target/);
  await page.click("#cpu-command button.copy");
  await page.waitForFunction(async expected => await navigator.clipboard.readText() === expected,
    await command.textContent());
  for (const input of ["", "0", "1 1", "01 1", "0 1.5", "0-3 4-6", "0 2;echo", "0 $(id)"]) {
    await page.fill("#core-groups", input);
    assert.ok(await command.isHidden());
    assert.equal(await command.textContent(), "");
  }
  await page.click('[data-placement="open"]');
  assert.equal(await command.textContent(), baseline);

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
  await page.locator("#ai-dialog").waitFor();
  assert.doesNotMatch(await page.innerText("#ai-size"), /KB/);
  await page.click("#ai-copy-full");
  await page.locator("#ai-size").filter({ hasText: "KB" }).waitFor();
  await page.click("#ai-close");

  await page.setViewportSize({ width: 402, height: 874 });
  await openChapter("performance");
  await page.goto(base + "#performance/performance-paired");
  await page.locator("#paired-results").waitFor();
  const pairedClip = await page.locator("#paired-results").evaluate((table) => {
    const wrap = table.closest(".tablewrap");
    const wrapRect = wrap.getBoundingClientRect();
    const clipped = [...table.querySelectorAll("tbody th, tbody td")].filter((cell) => {
      const rect = cell.getBoundingClientRect();
      return rect.width === 0 || rect.right > wrapRect.right + 1 || rect.left < wrapRect.left - 1 ||
        cell.scrollWidth > cell.clientWidth + 1;
    }).map((cell) => cell.innerText.replace(/\s+/g, " ").trim());
    return {
      tableFits: table.scrollWidth <= table.clientWidth + 1,
      wrapFits: wrap.scrollWidth <= wrap.clientWidth + 1,
      clipped,
      results: [...table.querySelectorAll("td")].map((cell) => cell.innerText.trim()),
    };
  });
  assert.equal(pairedClip.wrapFits || pairedClip.tableFits, true, "paired comparison table should scroll inside its wrapper or fit at 402px");
  assert.deepEqual(pairedClip.clipped, []);
  assert.deepEqual(pairedClip.results, [
    "1.004",
    "0.996",
    "1.000",
    "173 µs vs 170 µs",
    "1.064",
    "1 of 14, with a 776 µs spike",
  ]);
  await page.goto(base + "#performance/performance-catalogue");
  await page.locator("#benchmark-catalog").waitFor();
  assert.ok(
    await page.locator("#benchmark-catalog").evaluate((table) => {
      const wrap = table.closest(".tablewrap");
      const article = table.closest("article").getBoundingClientRect();
      const wrapRect = wrap.getBoundingClientRect();
      return wrapRect.left >= article.left - 1 && wrapRect.right <= article.right + 1;
    }),
    "benchmark catalog table wrapper should stay inside the column at 402px",
  );
  await page.goto(base + "#roadmap/roadmap-packages");
  await page.locator("#roadmap-overview").waitFor();
  assert.equal(await page.evaluate(() => location.hash), "#roadmap/overview");
  const overviewRows = await page.locator("#roadmap-overview tbody tr").evaluateAll((rows) =>
    rows.map((row) => [...row.querySelectorAll("td")].map((cell) => cell.textContent.trim())),
  );
  assert.equal(overviewRows.length, 36);
  assert.equal(await page.locator("#roadmap-test-coverage tbody tr").count(), 4);
  assert.match(await page.locator("#roadmap-test-coverage tbody tr").nth(0).innerText(), /All cases/);
  assert.match(await page.locator("#roadmap-test-coverage tbody tr").nth(0).innerText(), /200/);
  assert.match(await page.locator("#page-roadmap").innerText(), /testing\/review-backlog.csv/);
  assert.equal(overviewRows[0][0], "Multi-topic publish batching");
  assert.equal(overviewRows[0][4], "In progress");
  assert.equal(overviewRows[2][0], "Pre-serialization conflation with viewport batches");
  assert.equal(overviewRows[2][4], "In progress");
  assert.equal(overviewRows[3][0], "Shared live queries");
  assert.equal(overviewRows[1][4], "Shipped, behind flag");
  assert.equal(overviewRows[3][4], "In progress");
  assert.equal(overviewRows[4][0], "SBE and pluggable codecs");
  assert.equal(overviewRows[14][0], "Hardware-aware profiles");
  assert.equal(overviewRows[15][0], "VOLTS Connect platform");
  assert.equal(overviewRows[15][4], "In progress");
  assert.equal(overviewRows[16][0], "Apache Kafka · both");
  assert.equal(overviewRows.at(-1)[0], "IBM MQ · both");
  assert.ok(overviewRows.every((row) => ["Planned", "In progress", "Blocked", "Shipped, behind flag", "Default"].includes(row[4])));
  assert.equal(await page.locator("#roadmap-desk-foundation tbody tr").count(), 3);
  assert.equal(await page.locator("#roadmap-desk-foundation tbody tr").nth(0).locator("td").nth(3).innerText(), "Shipped, behind flag");
  assert.equal(await page.locator("#roadmap-desk-foundation tbody tr").nth(1).locator("td").nth(3).innerText(), "Shipped, behind flag");
  assert.match(await page.locator("#roadmap-desk-foundation tbody tr").nth(0).innerText(), /#277/);
  assert.equal(await page.locator("#connect-platform-phases tbody tr").nth(0).locator("td").nth(3).innerText(), "Shipped, behind flag");
  assert.match(await page.locator("#e05").innerText(), /SBE and pluggable codecs/);
  assert.match(await page.locator("#page-roadmap").innerText(), /codec_registry/);
  assert.match(await page.locator("#page-roadmap").innerText(), /Protobuf is a later adapter/);
  assert.match(await page.locator("#page-roadmap").innerText(), /Not yet measured/);
  assert.equal(await page.locator("#page-roadmap svg[role=img]").count(), 1);
  assert.ok(await page.locator("#page-roadmap .roadmap-sequence li").count() >= 5);
  await page.selectOption("#roadmap-track", "desk");
  assert.equal(await page.locator("#roadmap-overview tbody tr:not([hidden])").count(), 4);
  await page.selectOption("#roadmap-track", "all");
  await page.selectOption("#roadmap-status", "In progress");
  assert.equal(await page.locator("#roadmap-overview tbody tr:not([hidden])").count(), 4);
  assert.match(await page.locator("#roadmap-overview tbody tr:not([hidden])").nth(0).innerText(), /Multi-topic publish batching/);
  assert.match(await page.locator("#roadmap-overview tbody tr:not([hidden])").nth(1).innerText(), /Pre-serialization conflation with viewport batches/);
  assert.match(await page.locator("#roadmap-overview tbody tr:not([hidden])").nth(2).innerText(), /Shared live queries/);
  assert.match(await page.locator("#roadmap-overview tbody tr:not([hidden])").nth(3).innerText(), /VOLTS Connect platform/);
  await page.selectOption("#roadmap-status", "all");
  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto(base + "#roadmap");
  await page.locator("#roadmap-overview").waitFor();
  assert.ok(
    await page.locator("#roadmap-overview").evaluate((table) => {
      const wrap = table.closest(".tablewrap");
      const article = table.closest("article").getBoundingClientRect();
      const wrapRect = wrap.getBoundingClientRect();
      return wrapRect.left >= article.left - 1 && wrapRect.right <= article.right + 1;
    }),
    "roadmap overview table wrapper should stay inside the column at 390px",
  );
  await page.goto(base + "#roadmap/roadmap-v014");
  await page.locator("#page-changelog").waitFor();
  assert.equal(await page.evaluate(() => document.body.dataset.page), "changelog");
  await page.setViewportSize({ width: 1440, height: 900 });
  await page.goto(base + "#roadmap");
  await page.locator('.globalnav a[data-global-nav="roadmap"][aria-current=page]').waitFor();
  await page.setViewportSize({ width: 402, height: 874 });
  await openChapter("home");
  await page.click(".mobilemenu");
  assert.equal(await page.getAttribute(".mobilemenu", "aria-expanded"), "true");
  assert.equal(await page.locator("body.menu-open .globalnav a").count(), 7);
  await page.keyboard.press("Escape");
  await openChapter("quickstart");
  await page.click(".mobilemenu");
  assert.equal(await page.locator("body.menu-open .rail nav a[data-nav]").count(), 54);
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
  await page.click('.languages a[href="#examples/csharp-readings"]');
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
    "selection table should not clip horizontally on mobile",
  );
  assert.match(
    await page.locator("#page-why-volts").innerText(),
    /One worker to own a job/,
  );
  assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
  assert.deepEqual(await page.context().cookies(), []);
  const storageKeys = await page.evaluate(() => Object.keys(localStorage));
  assert.ok(storageKeys.includes("volts-guide-appearance"));
  assert.ok(storageKeys.every((k) => k.startsWith("volts-guide-")));
  for (const resource of ["llms.txt", "llms-full.txt", "data/sweep_steps.csv", "data/sustained-scaling.csv", "data/placement-checks.csv"]) {
    const expected = await readFile(new URL(resource, root), "utf8");
    const value = await page.evaluate(async (path) => (await fetch(path)).text(), resource);
    assert.equal(value, expected);
  }

  await page.evaluate(() => document.fonts.ready);
  for (const width of [320, 390, 768, 931, 1024, 1280, 1440]) {
    await page.setViewportSize({ width, height: 852 });
    const overflow = await page.evaluate(async (names) => {
      const bad = [];
      for (const name of names) {
        history.replaceState(null, "", "#" + name);
        dispatchEvent(new HashChangeEvent("hashchange"));
        if (name === "api") {
          for (let i = 0; i < 40 && document.getElementById("api-mount")?.dataset.ready !== "1"; i++) {
            await new Promise((resolve) => setTimeout(resolve, 25));
          }
        } else {
          await new Promise((resolve) => setTimeout(resolve, 0));
        }
        if (document.documentElement.scrollWidth > innerWidth + 1) bad.push(name);
      }
      return bad;
    }, chapters);
    assert.deepEqual(overflow, [], "Page overflow at " + width + "px " + overflow);
  }
  await page.setViewportSize({ width: 402, height: 874 });
  const tableOverflow = [];
  for (const chapter of chapters) {
    await openChapter(chapter);
    const bad = await page.locator("#page-" + chapter + " table").evaluateAll((tables) => tables.flatMap((table) => {
      const wrap = table.closest(".tablewrap, .fg-grid");
      const article = table.closest("article") || table.parentElement;
      const column = article.getBoundingClientRect();
      if (!wrap) return [table.id || table.className || "unwrapped table"];
      const wrapRect = wrap.getBoundingClientRect();
      if (wrapRect.left < column.left - 1 || wrapRect.right > column.right + 1) {
        return [table.id || "table wrapper overflows column"];
      }
      return [];
    }));
    if (bad.length) tableOverflow.push(chapter + ": " + bad.join(", "));
  }
  assert.deepEqual(tableOverflow, [], "tables overflow their column at 402px");

  await openChapter("configuration");
  await page.emulateMedia({ media: "print" });
  assert.equal(await page.locator(".page:visible").count(), 1);
  await page.evaluate(() => document.body.classList.add("entire"));
  assert.equal(await page.locator(".page:visible").count(), chapters.length);
  assert.equal(await page.locator(".paper-index a:visible").count(), chapters.length - 1);
  assert.equal(await page.locator(".recipe:visible").count(), programs);
  assert.equal(await page.locator(".trace-point:visible").count(), 7);
  assert.equal(await page.locator("[data-detail]:visible").count(), 9);
  assert.deepEqual(errors, []);
  await page.emulateMedia({ media: "screen" });
  await page.goto(base + "#use-cases");
  await page.locator("#page-use-cases").waitFor();
  const subpath = await page.evaluate(async () => {
    const css = [...document.styleSheets].some((sheet) => String(sheet.href || "").includes("/guide/css/guide.css"));
    const nav = document.querySelector('.rail a[data-nav="use-live-grid"]');
    nav?.click();
    await new Promise((resolve) => setTimeout(resolve, 50));
    const llms = await fetch("llms.txt").then((response) => response.ok);
    return {
      css,
      page: document.body.dataset.page,
      llms,
      path: location.pathname,
    };
  });
  assert.equal(subpath.css, true, "stylesheet must resolve under the /guide/ subpath");
  assert.equal(subpath.page, "use-live-grid");
  assert.equal(subpath.llms, true, "llms.txt must resolve under the subpath");
  assert.equal(subpath.path, "/guide/");

  const previewRoot = fileURLToPath(root);
  const types = { ".html": "text/html", ".css": "text/css", ".js": "text/javascript", ".svg": "image/svg+xml", ".png": "image/png", ".txt": "text/plain", ".json": "application/json", ".csv": "text/csv" };
  const preview = createServer(async (req, res) => {
    const url = new URL(req.url ?? "/", "http://127.0.0.1");
    if (!url.pathname.startsWith("/preview-262/")) {
      res.writeHead(404).end();
      return;
    }
    const rel = url.pathname.slice("/preview-262/".length) || "index.html";
    try {
      const body = await readFile(join(previewRoot, rel));
      res.writeHead(200, { "content-type": types[extname(rel)] ?? "application/octet-stream" }).end(body);
    } catch {
      res.writeHead(404).end();
    }
  });
  await new Promise((resolve) => preview.listen(0, "127.0.0.1", resolve));
  const previewPort = preview.address().port;
  const previewPage = await browser.newPage({ serviceWorkers: "block" });
  try {
    await previewPage.goto(`http://127.0.0.1:${previewPort}/preview-262/#use-cases`);
    await previewPage.locator("#page-use-cases").waitFor();
    const previewState = await previewPage.evaluate(async () => {
      const css = [...document.styleSheets].some((sheet) => String(sheet.href || "").includes("/preview-262/css/guide.css"));
      document.querySelector('.rail a[data-nav="use-replication"]')?.click();
      await new Promise((resolve) => setTimeout(resolve, 50));
      const llms = await fetch("llms.txt").then((response) => response.ok);
      const search = document.querySelector("#search");
      search?.click();
      return {
        css,
        page: document.body.dataset.page,
        llms,
        path: location.pathname,
        hash: location.hash,
      };
    });
    assert.equal(previewState.css, true, "stylesheet must resolve under /preview-262/");
    assert.equal(previewState.page, "use-replication");
    assert.equal(previewState.llms, true, "llms.txt must resolve under /preview-262/");
    assert.equal(previewState.path, "/preview-262/");
    assert.match(previewState.hash, /use-replication/);
  } finally {
    await previewPage.close();
    await new Promise((resolve, reject) => preview.close((error) => error ? reject(error) : resolve()));
  }
  console.log(`Verified ${chapters.length} guide pages, ${programs} example sources and commands, seven widths, print, search, filters, theme, playground, screenshots, diagrams, placement commands, benchmark data and subpath links.`);
} finally {
  await browser.close();
}
