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

async function demoBurst(page) {
  await page.evaluate(() => {
    const emptyBurst = document.querySelector('[data-console-action="demo-burst"]');
    if (emptyBurst) {
      emptyBurst.dispatchEvent(new MouseEvent("click", { bubbles: true }));
      return;
    }
    document.querySelector('[data-panel="panel-demo"]')?.dispatchEvent(
      new MouseEvent("click", { bubbles: true }),
    );
  });
  await page.waitForTimeout(300);
  const onDemo = await page.evaluate(() => document.getElementById("panel-demo")?.classList.contains("active"));
  if (onDemo) {
    await page.click("#demo-burst");
  }
  await page.waitForTimeout(1200);
}

async function captureOverview(browser, theme, outfile) {
  const page = await browser.newPage({ viewport: VIEWPORT });
  await page.goto(BASE, { waitUntil: "networkidle", timeout: 60_000 });
  await waitConnected(page);
  await demoBurst(page);
  await applyTheme(page, theme);
  await page.evaluate(() => {
    document.querySelector('[data-panel="panel-overview"]')?.dispatchEvent(
      new MouseEvent("click", { bubbles: true }),
    );
  });
  await page.waitForTimeout(2500);
  await page.screenshot({ path: outfile, fullPage: false });
  await page.close();
}

async function captureSqlDark(browser, outfile) {
  const page = await browser.newPage({ viewport: VIEWPORT });
  await page.goto(BASE, { waitUntil: "networkidle", timeout: 60_000 });
  await waitConnected(page);
  await applyTheme(page, "dark");
  await page.evaluate(() => {
    document.querySelector('[data-panel="panel-sql"]')?.dispatchEvent(
      new MouseEvent("click", { bubbles: true }),
    );
  });
  await page.waitForTimeout(400);
  await page.selectOption("#topic-select", "td.orders");
  await page.click("#sql-run");
  await page.waitForFunction(
    () => {
      const rows = document.querySelectorAll("#sql-result-body tr").length;
      const status = document.getElementById("sql-output")?.textContent ?? "";
      return rows > 0 || status === "OK";
    },
    { timeout: 30_000 },
  );
  await page.waitForTimeout(600);
  const isDark = await page.evaluate(
    () =>
      document.body.classList.contains("theme-dark") &&
      document.documentElement.dataset.theme === "dark",
  );
  if (!isDark) {
    throw new Error("SQL capture page is not in dark mode");
  }
  await page.screenshot({ path: outfile, fullPage: false });
  await page.close();
}

async function captureMetricsDark(browser, outfile) {
  const page = await browser.newPage({ viewport: VIEWPORT });
  await page.goto(BASE, { waitUntil: "networkidle", timeout: 60_000 });
  await waitConnected(page);
  await applyTheme(page, "dark");
  await page.evaluate(() => {
    document.querySelector('[data-panel="panel-metrics"]')?.dispatchEvent(
      new MouseEvent("click", { bubbles: true }),
    );
  });
  await page.waitForFunction(
    () => document.querySelectorAll("#metrics-table-body tr[data-key]").length > 3,
    { timeout: 30_000 },
  );
  await page.waitForTimeout(800);
  await page.screenshot({ path: outfile, fullPage: false });
  await page.close();
}

await mkdir(OUT_DIR, { recursive: true });
const browser = await chromium.launch();
try {
  await captureOverview(browser, "dark", path.join(OUT_DIR, "volts-console-pass6-dark.png"));
  await captureOverview(browser, "light", path.join(OUT_DIR, "volts-console-pass6-light.png"));
  await captureSqlDark(browser, path.join(OUT_DIR, "volts-console-pass6-sql-dark.png"));
  await captureMetricsDark(browser, path.join(OUT_DIR, "volts-console-pass6-metrics-dark.png"));
} finally {
  await browser.close();
}
console.log("saved pass6 screenshots to", OUT_DIR);