import assert from "node:assert/strict";
import { spawn, execFileSync } from "node:child_process";
import { platform, release } from "node:os";
import { chromium } from "playwright";
import { preview } from "vite";

import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { once } from "node:events";
import { rm } from "node:fs/promises";

// Browser test instrumentation. Keep the SDK, app, reducer and worker real.
function trace() {
  window.fetch = async url => Response.json(String(url).endsWith("/topics") ? {topics:["desk.orders"]} : {});
  const metrics = window.metrics = {
    workers: 0, subscriptions: 0, backlog: 0, peakBacklog: 0, updates: 0,
    faults: [], foreground: bucket(), hidden: bucket(), switches: 0,
  };
  function bucket() {
    return { frames: 0, intervals: [], longTasks: 0, maxTask: 0, renders: 0,
      maxLatency: 0, ticks: 0, maxTick: 0 };
  }
  function fault(reason) {
    if (metrics.faults.length < 8) metrics.faults.push(reason);
  }
  const bucketNow = () => document.hidden ? metrics.hidden : metrics.foreground;
  let lastFrame, lastTick, socket, firstPending;
  document.addEventListener("visibilitychange", () => {
    lastFrame = lastTick = undefined;
    metrics.switches++;
  });
  new PerformanceObserver(list => {
    for (const task of list.getEntries()) {
      const b = bucketNow();
      b.longTasks++;
      b.maxTask = Math.max(b.maxTask, task.duration);
    }
  }).observe({ type: "longtask" });

  window.Worker = class extends Worker {
    constructor(...args) {
      super(...args);
      metrics.workers++;
      this.addEventListener("message", ({ data }) => {
        if (data.type === "stats") metrics.backlog--;
      });
    }
    postMessage(data) {
      metrics.peakBacklog = Math.max(metrics.peakBacklog, ++metrics.backlog);
      super.postMessage(data);
    }
    terminate() { metrics.workers--; super.terminate(); }
  };

  const key = i => (i < 80 ? "VISIBLE-" : "OTHER-") + i;
  const row = (i, n, cut) => ({ key: key(i), version: String(n + 1),
    data: { region: "cut-" + cut, status: "WORKING", filled: String(n) } });
  let cut = 0;
  let widths;
  window.WebSocket = class extends EventTarget {
    static OPEN = 1;
    readyState = 0;
    constructor() {
      super();
      socket = this;
      queueMicrotask(() => { this.readyState = 1; this.dispatchEvent(new Event("open")); });
    }
    receive(frame) {
      this.dispatchEvent(new MessageEvent("message", { data: JSON.stringify({ sid: this.sid, epoch: 1, ...frame }) }));
    }
    send(raw) {
      const { op, rid, sid } = JSON.parse(raw);
      if (op === "HELLO") this.receive({ op: "WELCOME", version: 1, rid });
      if (op !== "SUBSCRIBE") return;
      metrics.subscriptions++;
      this.sid = sid;
      this.cut = ++cut;
      this.receive({ op: "ACCEPTED", rid });
      this.receive({ op: "SNAPSHOT_BEGIN", cut: { 0: String(cut) } });
      this.receive({ op: "ROWS", rows: Array.from({length: 40}, (_, i) => row(i, 0, cut)) });
      window.complete = () => {
        for (let i = 40; i < 5000; i += 248) {
          this.receive({ op: "ROWS", rows: Array.from({ length: Math.min(248, 5000 - i) },
            (_, j) => row(i + j, 0, this.cut)) });
        }
        this.committed = true;
        this.receive({ op: "SNAPSHOT_END", count: "5000" });
      };
    }
    close() {
      if (this.readyState === 3) return;
      this.readyState = 3;
      if (this.sid) metrics.subscriptions--;
      this.dispatchEvent(new CloseEvent("close"));
    }
  };
  window.reconnectTrace = () => {
    firstPending = undefined;
    window.complete = undefined;
    document.querySelector("#reconnect").click();
  };
  window.checkTrace = () => {
    const badge = document.querySelector("#live-indicator");
    if (!badge || !socket?.sid) return;
    const live = socket.committed && socket.readyState === 1;
    if (badge.textContent !== (live ? "LIVE" : "STALE") || !badge.getClientRects().length)
      fault("missing or incorrect connection status");
    if (!live) {
      const retained = document.querySelectorAll("#sow-grid tbody tr[data-key]");
      if (retained.length && (retained.length !== 80 || Array.from(retained).some((r,i) =>
        r.dataset.key !== key(i) || r.cells[1].textContent !== "cut-" + (socket.cut - 1)))) {
        fault("partial replacement during snapshot");
      }
      return;
    }
    const current = Array.from(document.querySelectorAll("#sow-grid th, .topbar"),
      el => el.getBoundingClientRect().width).join(",");
    widths ??= current;
    if (current !== widths) fault("stream changed column or header width");
    const rows = document.querySelectorAll("#sow-grid tbody tr[data-key]");
    if (rows.length !== 80 || Array.from(rows).some((r, i) =>
      r.dataset.key !== key(i) || r.cells[1].textContent !== "cut-" + socket.cut)) fault("partial or wrong cut");
    if (rows.length === 80) {
      const bottom = rows[79].getBoundingClientRect().bottom;
      const clip = rows[0].closest(".grid-wrap").getBoundingClientRect().bottom;
      if (bottom > Math.min(innerHeight, clip)) fault("not all 80 rows visible");
    }
    if (firstPending && rows[0]?.cells[3].textContent !== firstPending.previous) {
      const b = bucketNow();
      b.renders++;
      performance.mark("render");
      const latency = performance.measure("model-render", "model", "render").duration;
      b.maxLatency = Math.max(b.maxLatency, latency);
      performance.clearMarks();
      performance.clearMeasures();
      firstPending = undefined;
    }
  };
  function frame(now) {
    const b = bucketNow();
    if (lastFrame !== undefined) {
      const delta = Math.round((now - lastFrame) * 10);
      b.frames++;
      const index = Math.min(delta, 10000);
      b.intervals[index] = (b.intervals[index] ?? 0) + 1;
    }
    lastFrame = now;
    window.checkTrace();
    requestAnimationFrame(frame);
  }
  requestAnimationFrame(frame);
  setInterval(() => {
    const b = bucketNow(), now = performance.now();
    b.ticks++;
    if (lastTick) b.maxTick = Math.max(b.maxTick, now - lastTick);
    lastTick = now;
    if (!socket?.committed || socket.readyState !== 1) return;
    const n = ++metrics.updates;
    if (!firstPending) {
      firstPending = { previous: document.querySelector("#sow-grid tbody tr")?.cells[3]?.textContent };
      performance.mark("model");
    }
    socket.receive({ op: "UPSERT", offset: String(n + cut), ...row(0, n, cut) });
  }, 100);
}

// Use the browser pipe directly. Playwright's focus emulation keeps all tabs visible.
async function launch() {
  const profile = mkdtempSync(join(tmpdir(), "volts-q21-"));
  const child = spawn(process.env.CHROMIUM_PATH || chromium.executablePath(), [
    "--remote-debugging-pipe", ...(process.env.Q21_HEADFUL === "1" ? [] : ["--headless=new"]), "--no-first-run", "--disable-background-networking",
    "--user-data-dir=" + profile, "about:blank",
  ], { stdio: ["ignore", "ignore", "ignore", "pipe", "pipe"], windowsHide: true });
  let sequence = 0, buffer = "";
  const pending = new Map();
  child.stdio[4].setEncoding("utf8").on("data", chunk => {
    buffer += chunk;
    while (buffer.includes("\0")) {
      const end = buffer.indexOf("\0");
      const msg = JSON.parse(buffer.slice(0, end));
      buffer = buffer.slice(end + 1);
      if (msg.method === "Runtime.exceptionThrown") errors.push(msg.params.exceptionDetails.text);
      const request = pending.get(msg.id);
      if (!request) continue;
      pending.delete(msg.id);
      clearTimeout(request.timer);
      if (msg.error) request.reject(Error(msg.error.message));
      else request.resolve(msg.result);
    }
  });
  function send(method, params = {}, sessionId) {
    return new Promise((resolve, reject) => {
      const id = ++sequence;
      const timer = setTimeout(() => { pending.delete(id); reject(Error(method + " timeout")); }, 15000);
      pending.set(id, { resolve, reject, timer });
      child.stdio[3].write(JSON.stringify({ method, params, id, sessionId }) + "\0");
    });
  }
  const version = await send("Browser.getVersion");
  return {
    version: () => version.product,
    async workers() {
      const { targetInfos } = await send("Target.getTargets");
      return targetInfos.filter(t => t.type === "worker").length;
    },
    async newPage() {
      const { targetId } = await send("Target.createTarget", { url: "about:blank" });
      const { sessionId } = await send("Target.attachToTarget", { targetId, flatten: true });
      const call = (method, params) => send(method, params, sessionId);
      await call("Runtime.enable");
      await call("Page.enable");
      await call("Emulation.setDeviceMetricsOverride", { width: 1440, height: 3200, mobile: false, deviceScaleFactor: 1 });
      await call("Page.addScriptToEvaluateOnNewDocument", { source: "(" + trace.toString() + ")()" });
      async function evaluate(fn) {
        const { result, exceptionDetails } = await call("Runtime.evaluate", {
          expression: "(" + fn.toString() + ")()", returnByValue: true,
        });
        if (exceptionDetails) throw Error(result.description);
        return result.value;
      }
      async function waitForFunction(fn) {
        for (let i = 0; i < 150; i++) {
          if (await evaluate(fn)) return;
          await pause(100);
        }
        throw Error("Condition timed out " + fn);
      }
      return {
        evaluate, waitForFunction, send: call,
        close: () => send("Target.closeTarget", {targetId}),
        bringToFront: () => call("Page.bringToFront"),
        async goto(url) {
          await call("Page.navigate", { url });
          await waitForFunction(() => document.readyState === "complete");
        },
      };
    },
    async close() {
      const exited = once(child, "exit");
      await send("Browser.close").catch(() => child.kill());
      await exited;
      await rm(profile, { recursive: true, force: true, maxRetries: 4 });
    },
  };
}

const [seconds = "12", tabs = "2", hz = "60", mode = "smoke"] = process.argv.slice(2);
assert.ok([1,2,5,10].includes(+tabs) && [60,120].includes(+hz) && Number.isFinite(+seconds) && +seconds > 0);
assert.ok(["smoke","negative","nightly","release","benchmark"].includes(mode));
const server = await preview({ logLevel: "error", preview: { host: "127.0.0.1", port: 18460 } });
const url = "http://127.0.0.1:" + server.httpServer.address().port + "/";
const pause = ms => new Promise(resolve => setTimeout(resolve, ms));
const pages = [], errors = [];
const browser = await launch();
const revision = execFileSync("git", ["rev-parse","HEAD"], { encoding: "utf8" }).trim();
console.log(JSON.stringify({ revision, seconds, tabs, hz, mode, os: [platform(), release()],
  browser: browser.version(), command: ["node", "qualification.mjs", ...process.argv.slice(2)] }));

async function start(page) {
  await page.goto(url);
  await page.waitForFunction(() => !!window.complete);
  if (mode === "negative") {
    await page.evaluate(() => {
      document.querySelector("#live-indicator").textContent = "LIVE";
      window.checkTrace();
    });
  }
  await page.evaluate(() => {
    document.querySelector('[data-panel="panel-sow"]').click();
    // The production scrollbox caps its height at 320px. Expand only the test
    // viewport to exercise 80 simultaneously visible rows without scaling text.
    document.querySelector("#panel-sow .grid-wrap").style.maxHeight = "none";
    const input = document.querySelector("#sow-grid-search");
    input.value = "VISIBLE-";
    input.dispatchEvent(new Event("input"));
    window.checkTrace();
    window.complete();
    window.checkTrace();
  });
}
async function sample({ page, cdp }, cycle) {
  await cdp.send("HeapProfiler.collectGarbage");
  const { usedSize } = await cdp.send("Runtime.getHeapUsage");
  const dom = await cdp.send("Memory.getDOMCounters");
  const data = await page.evaluate(() => { window.checkTrace(); return window.metrics; });
  for (const b of [data.foreground, data.hidden]) {
    const histogram = Object.entries(b.intervals).filter(([, count]) => count);
    delete b.intervals;
    const interval = Number(histogram.sort((a,b) => b[1]-a[1])[0]?.[0]) / 10;
    b.observedHz = Math.round(1000 / interval) || null;
    b.frameMisses = interval ? histogram.reduce((sum, [dt,n]) =>
      sum + n * Math.max(0, Math.round(Number(dt) / 10 / interval) - 1), 0) : null;
  }
  console.log(JSON.stringify({ cycle, usedSize, dom, ...data }));
  assert.deepEqual(data.faults, []);
  assert.equal(data.workers, 1);
  assert.equal(data.subscriptions, 1);
  assert.ok(data.peakBacklog > 0 && data.backlog >= 0 && data.backlog < 10);
  assert.ok(data.updates > 0);
  return { ...data, usedSize, ...dom };
}
try {
  for (let i = 0; i < +tabs; i++) {
    const page = await browser.newPage();
    pages.push({ page, cdp: page });
    await page.bringToFront();
    await start(page);
  }
  const begin = Date.now(), end = begin + Number(seconds) * 1000;
  let next = begin + 60000, cycle = 0, current = 0;
  const baseline = [];
  let hidden = false, validRefresh = process.env.Q21_HEADFUL === "1";
  while (true) {
    const { page } = pages[current++ % pages.length];
    await page.bringToFront();
    if (current === 1 && pages.length > 1) {
      const other = pages[1].page;
      hidden = await other.evaluate(() => document.hidden);
      await other.evaluate(() => window.reconnectTrace());
      await other.waitForFunction(() => !!window.complete);
      await pause(1200);
      hidden = hidden && await other.evaluate(() => document.hidden);
      await other.bringToFront();
      hidden = hidden && await other.evaluate(() => !document.hidden && !window.metrics.faults.length);
      await other.evaluate(() => { window.checkTrace(); window.complete(); window.checkTrace(); });
    }
    await pause(250);
    if (Date.now() >= next || Date.now() >= end) {
      assert.equal(await browser.workers(), pages.length);
      for (const [i, tab] of pages.entries()) {
        const data = await sample(tab, cycle);
        if (data.foreground.observedHz !== Number(hz)) validRefresh = false;
        assert.ok(data.foreground.renders > 0);
        baseline[i] ??= data;
        assert.ok(data.usedSize <= baseline[i].usedSize + 8 * 1024 * 1024);
        assert.ok(data.jsEventListeners <= baseline[i].jsEventListeners + 20);
        assert.ok(data.nodes <= baseline[i].nodes + 2000);
      }
      if (Date.now() + 5000 >= end) {
        await pause(Math.max(0, end - Date.now()));
        break;
      }
      for (const {page} of pages) { await page.bringToFront(); await start(page); }
      cycle++;
      next += 60000;
    }
  }
  for (const {page} of pages) await page.close();
  for (let attempt = 0; attempt < 30 && await browser.workers(); attempt++) await pause(100);
  assert.equal(await browser.workers(), 0);
  assert.deepEqual(errors, []);
  console.log(JSON.stringify({ hiddenReconnect: hidden ? "pass" : "blocked", validRefresh,
    cycle, elapsedMs: Date.now() - begin }));
  if (mode === "release") assert.ok(hidden && cycle >= 29 && Date.now() - begin >= 1800000);
  if (mode === "nightly") assert.ok(hidden, "Requires real tab visibility transitions");
  if (mode === "benchmark") {
    assert.ok(validRefresh && process.env.Q21_HEADFUL === "1", "Blocked refresh profile");
    assert.ok(+seconds >= 120 && [1,5,10].includes(+tabs));
  }
} finally {
  await browser.close();
  server.httpServer.close();
}
