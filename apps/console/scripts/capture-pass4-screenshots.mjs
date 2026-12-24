import { chromium } from "playwright";
import { mkdir } from "node:fs/promises";
import path from "node:path";

const OUT_DIR = "/opt/cursor/artifacts";
const BASE = process.env.CONSOLE_URL ?? "http://127.0.0.1:8080/";
const VIEWPORT = { width: 1440, height: 900 };

async function capture(browser, theme, outfile) {
  const page = await browser.newPage({ viewport: VIEWPORT });
  await page.goto(BASE, { waitUntil: "networkidle", timeout: 60_000 });
  await page.evaluate((mode) => {
    document.body.classList.remove("theme-light", "theme-dark");
    document.body.classList.add(mode === "light" ? "theme-light" : "theme-dark");
    localStorage.setItem("volts-console-theme", mode);
  }, theme);
  await page.waitForTimeout(3500);
  await page.screenshot({ path: outfile, fullPage: false });
  await page.close();
}

await mkdir(OUT_DIR, { recursive: true });
const browser = await chromium.launch();
try {
  await capture(browser, "dark", path.join(OUT_DIR, "volts-console-pass4-dark.png"));
  await capture(browser, "light", path.join(OUT_DIR, "volts-console-pass4-light.png"));
  const sqlPage = await browser.newPage({ viewport: VIEWPORT });
  await sqlPage.goto(BASE, { waitUntil: "networkidle", timeout: 60_000 });
  await sqlPage.evaluate(() => {
    document.body.classList.add("theme-dark");
    document.querySelector('[data-panel="panel-sql"]')?.click();
  });
  await sqlPage.waitForTimeout(800);
  await sqlPage.screenshot({
    path: path.join(OUT_DIR, "volts-console-pass4-sql-dark.png"),
    fullPage: false,
  });
  await sqlPage.close();
} finally {
  await browser.close();
}
console.log("saved pass4 screenshots to", OUT_DIR);