// Recapture the eight console screenshots from a scripted loopback session.
import { spawn } from "node:child_process";
import { mkdir, writeFile, readFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { getJson, waitReady } from "./guide-loopback.mjs";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";

const require = createRequire(new URL("../apps/console/package.json", import.meta.url));
const { chromium } = require("playwright");
const fixture = JSON.parse(await readFile(new URL("../examples/console-capture-fixture.json", import.meta.url), "utf8"));
const outDir = new URL("../website/images/console/", import.meta.url);
const shots = [
  ["overview", "panel-overview", "volts-overview.png"],
  ["stream", "panel-live", "volts-stream.png"],
  ["state", "panel-sow", "volts-state.png"],
  ["sql", "panel-sql", "volts-sql.png"],
  ["joins", "panel-joins", "volts-joins.png"],
  ["subscribers", "panel-subscribers", "volts-subscribers.png"],
  ["metrics", "panel-metrics", "volts-metrics.png"],
  ["health", "panel-broker", "volts-health.png"],
];

function start(cmd, args, cwd, env = {}) {
  return spawn(cmd, args, { cwd, env: { ...process.env, ...env }, stdio: "ignore" });
}

async function waitHttp(url) {
  for (let i = 0; i < 80; i++) {
    try {
      const res = await fetch(url);
      if (res.ok) return;
    } catch {}
    await sleep(100);
  }
  throw new Error("not ready " + url);
}

const dir = await mkdtemp(join(tmpdir(), "volts-console-"));
const broker = spawn(new URL("../target/debug/volts-broker", import.meta.url).pathname, [
  "--ws-bind", "127.0.0.1:9000", "--admin-bind", "127.0.0.1:9100",
], { cwd: dir, env: Object.fromEntries(Object.entries(process.env).filter(([k]) => !k.startsWith("VOLTS_"))), stdio: "ignore" });
try {
  await waitReady(9100, broker, 9000);
  const url = "ws://127.0.0.1:9000/v1/ws";
  const http = "http://127.0.0.1:9100";
  const feed = spawn(process.execPath, ["examples/console-demo.mjs", "--local-demo", "--once"], {
    cwd: new URL("..", import.meta.url),
    env: { ...process.env, VOLTS_WS_URL: url, VOLTS_ADMIN_URL: http },
    stdio: "inherit",
  });
  const feedExit = await new Promise((resolve) => feed.once("exit", resolve));
  if (feedExit !== 0) throw new Error("console demo failed");

  const views = await getJson(http, "/admin/v1/views?topic=orders");
  const sow = await getJson(http, "/admin/v1/sow?topic=orders");
  if ((sow.body.rows ?? []).length !== fixture.sowRows) throw new Error("fixture SOW size");

  const ts = start("npm", ["run", "build"], new URL("../clients/typescript", import.meta.url).pathname);
  if (await new Promise((resolve) => ts.once("exit", resolve)) !== 0) throw new Error("typescript build failed");
  const vite = start("npx", ["vite", "--host", "127.0.0.1", "--port", "8080"], new URL("../apps/console", import.meta.url).pathname);
  try {
    await waitHttp("http://127.0.0.1:8080/");
    const browser = await chromium.launch({ executablePath: process.env.CHROMIUM_PATH || "/usr/bin/google-chrome" });
    const page = await browser.newPage({ viewport: { width: 1920, height: 1280 } });
    await page.goto("http://127.0.0.1:8080/", { waitUntil: "networkidle" });
    await page.waitForFunction(() => document.getElementById("status")?.classList.contains("ok"), { timeout: 30000 });
    await page.evaluate(() => {
      document.body.classList.remove("theme-light");
      document.body.classList.add("theme-dark");
      document.documentElement.dataset.theme = "dark";
    });
    const topic = await page.locator("#topic-select, select").first().inputValue().catch(() => "events");
    await mkdir(outDir, { recursive: true });
    for (const [name, panel, file] of shots) {
      await page.evaluate((id) => document.querySelector(`[data-panel="${id}"]`)?.dispatchEvent(new MouseEvent("click", { bubbles: true })), panel);
      await sleep(700);
      if (name === "state") {
        await page.fill("#filter-expr", fixture.filter);
        await page.click("#filter-apply").catch(() => {});
        await sleep(500);
        await page.getByText(fixture.selectedKey, { exact: true }).first().click().catch(() => {});
      }
      if (name === "sql") {
        await page.click("#sql-run");
        await sleep(800);
      }
      if (name === "stream") {
        await page.locator("#tape tr").first().click().catch(() => {});
      }
      await page.screenshot({ path: join(outDir.pathname, file), fullPage: false });
    }
    await browser.close();
    const manifest = {
      viewport: { width: 1920, height: 1280 },
      topic: fixture.topic,
      filter: fixture.filter,
      selectedKey: fixture.selectedKey,
      sowRows: fixture.sowRows,
      grouped: views.body.grouped,
      selected: fixture.selected,
      files: shots.map(([, , file]) => file),
    };
    await writeFile(new URL("../website/images/console/capture-manifest.json", import.meta.url), JSON.stringify(manifest, null, 2) + "\n");
    console.log("Captured eight console screenshots.");
  } finally {
    vite.kill("SIGINT");
    await new Promise((resolve) => vite.once("exit", resolve));
  }
} finally {
  if (broker.exitCode == null) broker.kill("SIGINT");
  await new Promise((resolve) => broker.once("exit", resolve));
  await rm(dir, { recursive: true, force: true });
}
