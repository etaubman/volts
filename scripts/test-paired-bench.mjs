#!/usr/bin/env node
/** Unit tests for scripts/paired-bench.mjs */
import assert from "node:assert/strict";
import { writeFile, mkdtemp } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { spawn } from "node:child_process";
import {
  PAIRED_SCHEMA,
  alternatingOrder,
  summarizeNumeric,
  deltaBvsA,
  exceedanceLabel,
  countBooleanExceedance,
  correctnessTotals,
  correctnessGatePassed,
  extractMetrics,
  aggregatePairedRounds,
  practicalSummary,
  renderMarkdown,
  buildFinalReport,
  mockStressReport,
  parseArgs,
} from "./paired-bench.mjs";

// alternating order
assert.deepEqual(alternatingOrder(0), ["A", "B"]);
assert.deepEqual(alternatingOrder(1), ["B", "A"]);
assert.deepEqual(alternatingOrder(2), ["A", "B"]);
assert.deepEqual(alternatingOrder(6), ["A", "B"]);

// median / IQR
const stats = summarizeNumeric([1, 2, 3, 4, 5]);
assert.equal(stats.median, 3);
assert.equal(stats.q1, 2);
assert.equal(stats.q3, 4);
assert.equal(stats.min, 1);
assert.equal(stats.max, 5);
assert.deepEqual(summarizeNumeric([]).median, null);

const even = summarizeNumeric([10, 20, 30, 40]);
assert.equal(even.median, 25);

// delta B vs A
const d = deltaBvsA({ median: 0.4 }, { median: 0.36 });
assert.ok(Math.abs(d.absolute - -0.04) < 1e-9);
assert.ok(Math.abs(d.percent - -10) < 1e-9);

// exceedance counts
assert.equal(exceedanceLabel(5, 7, 400), "5/7 rounds ≤ 400 µs");
const ex = countBooleanExceedance(
  [{ ok: true }, { ok: false }, { ok: true }],
  "ok",
);
assert.equal(ex.pass, 2);
assert.equal(ex.total, 3);

// correctness gate
const good = correctnessTotals({
  cases: [{ passed: true, drops: 0, gaps: 0, duplicates: 0, errors: 0 }],
});
assert.equal(good.lossEvents, 0);
const bad = correctnessTotals({
  cases: [{ passed: false, drops: 1, gaps: 0, duplicates: 0, errors: 0 }],
});
assert.equal(bad.lossEvents, 1);
assert.ok(correctnessGatePassed([good]));
assert.ok(!correctnessGatePassed([good, bad]));

// extractMetrics from mock
const stress = mockStressReport({ label: "A-r1", variant: "A", round: 0 });
const m = extractMetrics(stress);
assert.equal(m.focusCaseId, "ramp.volatile.1sub");
assert.ok(m.p99Ms > 0);
assert.equal(m.correctness.lossEvents, 0);

// aggregate paired rounds (7 rounds simulated)
const roundRows = [];
for (let r = 0; r < 7; r += 1) {
  for (const variant of alternatingOrder(r)) {
    const stressR = mockStressReport({ label: "x", variant, round: r });
    const metrics = extractMetrics(stressR);
    metrics.thresholdPass = metrics.p99Us != null && metrics.p99Us <= 400;
    roundRows.push({ variant, metrics });
  }
}
const agg = aggregatePairedRounds(roundRows, 400);
assert.equal(roundRows.length, 14);
assert.ok(agg.metrics.p99Ms.A.n === 7);
assert.ok(agg.metrics.p99Ms.B.n === 7);
assert.ok(agg.metrics.p99Ms.delta.absolute !== null);
assert.match(agg.exceedance.byP99Ms.A, /^\d+\/7 rounds/);
assert.ok(typeof agg.correctnessGatePassed === "boolean");

// JSON / Markdown rendering
const finalReport = buildFinalReport({
  rounds: 3,
  latencyThresholdUs: 400,
  focusCaseId: "ramp.volatile.1sub",
  variants: {
    A: { label: "baseline", broker: "/tmp/a" },
    B: { label: "candidate", broker: "/tmp/b" },
  },
  roundResults: roundRows.slice(0, 6).map((row, i) => ({
    round: Math.floor(i / 2) + 1,
    order: alternatingOrder(Math.floor(i / 2)),
    variant: row.variant,
    label: row.variant === "A" ? "baseline" : "candidate",
    metrics: row.metrics,
  })),
  dryRun: true,
});
assert.equal(finalReport.schema, PAIRED_SCHEMA);
const md = renderMarkdown(finalReport);
assert.match(md, /^## Paired A\/B benchmark/);
assert.match(md, /p99Ms/);
assert.match(md, /Tail exceedance/);
assert.match(md, /Practical summary/);
const summary = practicalSummary(agg, { A: "baseline", B: "candidate" });
assert.match(summary, /baseline/);
assert.match(summary, /candidate/);

// parseArgs
const p = parseArgs([
  "--rounds",
  "7",
  "--latency-threshold-us",
  "500",
  "--dry-run",
  "--a-label",
  "old",
]);
assert.equal(p.rounds, 7);
assert.equal(p.latencyThresholdUs, 500);
assert.equal(p.dryRun, true);
assert.equal(p.aLabel, "old");

// CLI dry-run integration
const dir = await mkdtemp(join(tmpdir(), "paired-bench-test-"));
const outJson = join(dir, "report.json");
const outMd = join(dir, "report.md");
const child = spawn(
  process.execPath,
  [
    "scripts/paired-bench.mjs",
    "--dry-run",
    "--rounds",
    "3",
    "--out-json",
    outJson,
    "--out-md",
    outMd,
  ],
  { cwd: new URL("../", import.meta.url).pathname, stdio: ["ignore", "pipe", "pipe"] },
);
let err = "";
child.stderr.on("data", (d) => {
  err += d;
});
const code = await new Promise((resolve) => child.on("close", resolve));
assert.equal(code, 0, err);
const saved = JSON.parse(await (await import("node:fs/promises")).readFile(outJson, "utf8"));
assert.equal(saved.rounds, 3);
assert.ok(saved.passed);
assert.match(await (await import("node:fs/promises")).readFile(outMd, "utf8"), /Paired A\/B/);

// gate failure when mock has errors
const failStress = {
  schema: "volts-stress-bench/v4",
  cases: [
    {
      id: "ramp.volatile.1sub",
      passed: false,
      drops: 2,
      gaps: 0,
      duplicates: 0,
      errors: 0,
      latency: { p99Ms: 0.5 },
      details: { operatingPoint: { p99Le400usExact: false } },
    },
  ],
};
await writeFile(join(dir, "bad.json"), JSON.stringify(failStress));
const failTotals = correctnessTotals(failStress);
assert.ok(!correctnessGatePassed([failTotals]));

console.log("scripts/test-paired-bench.mjs: all tests passed");