import { chromium } from "playwright";
import { mkdir } from "node:fs/promises";
import path from "node:path";

const OUT_DIR = "/opt/cursor/artifacts";
const BASE = process.env.CONSOLE_URL ?? "http://127.0.0.1:8080/";
const VIEWPORT = { width: 1440, height: 900 };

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
  await page.evaluate((mode) => {
    document.body.classList.remove("theme-light", "theme-dark");
    document.body.classList.add(mode === "light" ? "theme-light" : "theme-dark");
    document.documentElement.dataset.theme = mode;
    localStorage.setItem("volts-console-theme", mode);
    document.querySelector('[data-panel="panel-overview"]')?.dispatchEvent(
      new MouseEvent("click", { bubbles: true }),
    );
  }, theme);
  await page.waitForTimeout(2500);
  await page.screenshot({ path: outfile, fullPage: false });
  await page.close();
}

async function captureSqlDark(browser, outfile) {
  const page = await browser.newPage({ viewport: VIEWPORT });
  await page.goto(BASE, { waitUntil: "networkidle", timeout: 60_000 });
  await waitConnected(page);
  await page.evaluate(() => {
    document.body.classList.add("theme-dark");
    document.documentElement.dataset.theme = "dark";
    localStorage.setItem("volts-console-theme", "dark");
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
  await page.screenshot({ path: outfile, fullPage: false });
  await page.close();
}

await mkdir(OUT_DIR, { recursive: true });
const browser = await chromium.launch();
try {
  await captureOverview(browser, "dark", path.join(OUT_DIR, "volts-console-pass5-dark.png"));
  await captureOverview(browser, "light", path.join(OUT_DIR, "volts-console-pass5-light.png"));
  await captureSqlDark(browser, path.join(OUT_DIR, "volts-console-pass5-sql-dark.png"));
} finally {
  await browser.close();
}
console.log("saved pass5 screenshots to", OUT_DIR);