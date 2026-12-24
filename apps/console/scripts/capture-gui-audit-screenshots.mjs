import { chromium } from "playwright";
import { mkdir } from "node:fs/promises";
import path from "node:path";

const OUT_DIR = "/opt/cursor/artifacts";
const BASE = process.env.CONSOLE_URL ?? "http://127.0.0.1:8080/";
const VIEWPORT = { width: 1440, height: 900 };

function applyTheme(page, mode) {
  return page.evaluate((theme) => {
    document.body.classList.remove("theme-light", "theme-dark");
    document.body.classList.add(theme === "light" ? "theme-light" : "theme-dark");
    document.documentElement.dataset.theme = theme;
    document.documentElement.style.colorScheme = theme;
    localStorage.setItem("volts-console-theme", theme);
  }, mode);
}

async function waitConnected(page) {
  await page.waitForFunction(
    () => {
      const el = document.getElementById("status");
      return el?.classList.contains("ok");
    },
    { timeout: 60_000 },
  );
}

async function openPanel(page, panelId) {
  await page.evaluate((id) => {
    document.querySelector(`[data-panel="${id}"]`)?.dispatchEvent(
      new MouseEvent("click", { bubbles: true }),
    );
  }, panelId);
  await page.waitForTimeout(600);
}

async function runSqlOk(page) {
  await openPanel(page, "panel-sql");
  await page.click("#sql-run");
  await page.waitForFunction(
    () => {
      const out = document.getElementById("sql-output")?.textContent ?? "";
      return out === "OK" || out === "EXPLAIN";
    },
    { timeout: 30_000 },
  );
}

await mkdir(OUT_DIR, { recursive: true });
const browser = await chromium.launch();
try {
  for (const theme of ["light", "dark"]) {
  const page = await browser.newPage({ viewport: VIEWPORT });
    await page.goto(BASE, { waitUntil: "networkidle", timeout: 60_000 });
    await waitConnected(page);
    await applyTheme(page, theme);
    await openPanel(page, "panel-overview");
    await page.waitForTimeout(2000);
    await page.screenshot({
      path: path.join(OUT_DIR, `volts-console-audit-overview-${theme}.png`),
      fullPage: false,
    });
    await runSqlOk(page);
    await page.screenshot({
      path: path.join(OUT_DIR, `volts-console-audit-sql-${theme}.png`),
      fullPage: false,
    });
    await openPanel(page, "panel-metrics");
    await page.waitForFunction(
      () => document.querySelectorAll("#metrics-table-body tr[data-key]").length > 3,
      { timeout: 30_000 },
    );
    await page.screenshot({
      path: path.join(OUT_DIR, `volts-console-audit-metrics-${theme}.png`),
      fullPage: false,
    });
    await openPanel(page, "panel-subscribers");
    await page.waitForTimeout(1200);
    await page.screenshot({
      path: path.join(OUT_DIR, `volts-console-audit-subscribers-${theme}.png`),
      fullPage: false,
    });
    await page.close();
  }
} finally {
  await browser.close();
}
console.log("saved GUI audit screenshots to", OUT_DIR);