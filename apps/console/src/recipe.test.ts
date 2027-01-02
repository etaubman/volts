import { expect, it } from "vitest";
import { languages, readReport, recipeCommand } from "./recipe.js";

const report = {
  version: 1, language: "python", recipe: "snapshot", phase: "venv", exit: 1,
  requirements: "Python 3.11+", cargoCache: "present", clientCache: "cold",
  network: "pip may need packages", remedy: "Install python3-venv",
  probes: [{ name: "cargo", ms: 12, exit: 0 }, { name: "venv", ms: 8, exit: 1 }],
};
const read = (extra = {}) => readReport(JSON.stringify({ ...report, ...extra }), "python", "snapshot");

it("builds commands only for catalog pairs", () => {
  for (const lang of languages) {
    for (const task of lang.recipes) {
      expect(recipeCommand(lang.id, task.id)).toBe(`./examples/run --check --json ${lang.id} ${task.id}`);
    }
  }
  expect(() => recipeCommand("rust", "unsubscribe")).toThrow();
  expect(() => recipeCommand("java", "$(echo injected)")).toThrow();
});

it("reports the failing phase, remedy, cache, network and probe timing", () => {
  const output = read();
  for (const part of ["venv", "exit 1", "Install python3-venv", "present", "cold", "pip", "12 ms"]) {
    expect(output).toContain(part);
  }
  expect(read({ recipe: "publish" })).toContain("different recipe");
  expect(readReport("x".repeat(16385), "python", "snapshot")).toContain("too large");
});

it("rejects contradictory results and keeps execution separate", () => {
  expect(read({ phase: "ready", exit: 0 })).toContain("complete");
  expect(read({ phase: "ready", exit: 0, probes: report.probes.slice(0, 1) })).toContain("unverified");
  expect(read({ probes: null })).toContain("complete");
  expect(read({ exit: -1 })).toContain("complete");
});
