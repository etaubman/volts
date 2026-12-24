#!/usr/bin/env node
import { spawn } from "node:child_process";
import { mkdir } from "node:fs/promises";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { chromium } from "playwright";

const consoleDir = join(dirname(fileURLToPath(import.meta.url)), "..");
const artifacts = "/opt/cursor/artifacts";

async function waitForHttp(url, timeoutMs = 60_000) {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    try {
      const res = await fetch(url);
      if (res.ok) {
        return;
      }
    } catch {
      /* retry */
    }
    await new Promise((r) => setTimeout(r, 400));
  }
  throw new Error(`Timed out waiting for ${url}`);
}

function previewServer() {
  return spawn("npm", ["run", "preview", "--", "--port", "8099", "--strictPort"], {
    cwd: consoleDir,
    stdio: ["ignore", "pipe", "pipe"],
  });
}

async function capture() {
  await mkdir(artifacts, { recursive: true });
  const preview = previewServer();
  try {
    await waitForHttp("http://127.0.0.1:8099/");
    const browser = await chromium.launch();
    const page = await browser.newPage({ viewport: { width: 1440, height: 900 } });
    await page.goto("http://127.0.0.1:8099/", { waitUntil: "networkidle" });
    await page.waitForTimeout(400);

    await page.evaluate(() => {
      localStorage.setItem("volts-console-theme", "dark");
      document.body.classList.remove("theme-light");
      document.body.classList.add("theme-dark");
      document.documentElement.dataset.theme = "dark";
    });
    await page.screenshot({ path: join(artifacts, "volts-console-pass3-dark.png"), fullPage: false });

    await page.evaluate(() => {
      localStorage.setItem("volts-console-theme", "light");
      document.body.classList.remove("theme-dark");
      document.body.classList.add("theme-light");
      document.documentElement.dataset.theme = "light";
    });
    await page.waitForTimeout(200);
    await page.screenshot({ path: join(artifacts, "volts-console-pass3-light.png"), fullPage: false });

    await browser.close();
  } finally {
    preview.kill("SIGTERM");
  }
}

capture().catch((err) => {
  console.error(err);
  process.exit(1);
});