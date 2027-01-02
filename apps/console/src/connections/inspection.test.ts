import { beforeEach, expect, it, vi } from "vitest";
import html from "../../index.html?raw";
import { parseInspection, wireConnections } from "./inspection.js";

const row = { id: "r", direction: "O", adapter: "http", topic: "events", profile: "events", signature: "b".repeat(64) };
const report = (routes: unknown[]) => JSON.stringify({ inspection: 1, routes });
beforeEach(() => {
  const start = html.indexOf('<section id="panel-connections"');
  document.body.innerHTML = '<button data-panel="panel-connections"></button>' +
    html.slice(start, html.indexOf("</section>", start) + 10);
});

it("removes offline controls by default", () => {
  wireConnections("");
  expect(document.querySelector("#route-list, [data-panel=panel-connections]")).toBeNull();
});

it("rejects extra data, duplicates, invalid signatures and excess routes", () => {
  for (const rows of [[row, row], [{ ...row, credentials_ref: "private" }], [{ ...row, signature: "x" }],
    Array.from({ length: 501 }, (_, i) => ({ ...row, id: String(i) }))]) {
    expect(() => parseInspection(report(rows))).toThrow();
  }
});

it("selects either direction, rejects partial replacement and ignores reads after clear", async () => {
  wireConnections("?connections=offline");
  const input = document.querySelector<HTMLInputElement>("#route-report")!;
  const list = document.querySelector<HTMLSelectElement>("#route-list")!;
  const detail = document.getElementById("route-detail")!;
  async function load(text: () => Promise<string>) {
    Object.defineProperty(input, "files", { configurable: true, value: [{ size: 100, text }] });
    input.dispatchEvent(new Event("change"));
    await Promise.resolve();
  }
  await load(async () => report(Array.from({ length: 500 }, (_, i) => ({
    ...row, id: String(i), direction: i ? "I" : "O",
  }))));
  expect(list.length).toBe(500);
  expect(detail.textContent).toContain("events → http");
  list.selectedIndex = 499;
  list.dispatchEvent(new Event("change"));
  expect(detail.textContent).toContain("http → VOLTS");
  await load(async () => report([row, {}]));
  expect(list.length).toBe(0);
  expect(document.getElementById("route-summary")!.textContent).toContain("refused");
  let finish = vi.fn();
  await load(() => new Promise<string>(resolve => { finish.mockImplementation(resolve); }));
  document.getElementById("route-clear")!.click();
  finish(report([row]));
  await Promise.resolve();
  expect(detail.textContent).toBe("");
});
