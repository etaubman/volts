#!/usr/bin/env node
/** Unit tests for scripts/paired-bench.mjs */
import assert from "node:assert/strict";
import { writeFile, mkdtemp, readFile, chmod, mkdir } from "node:fs/promises";
import { join, resolve } from "node:path";
import { tmpdir } from "node:os";
import { spawn } from "node:child_process";
import { fileURLToPath } from "node:url";
import {
  PAIRED_SCHEMA,
  STRESS_SCHEMA,
  alternatingOrder,
  summarizeNumeric,
  deltaBvsA,
  exceedanceLabel,
  countBooleanExceedance,
  correctnessTotals,
  correctnessGatePassed,
  validateStressReport,
  extractMetrics,
  aggregatePairedRounds,
  practicalSummary,
  renderMarkdown,
  buildFinalReport,
  mockStressReport,
  parseArgs,
  resolveCliPaths,
  runStressBench,
} from "./paired-bench.mjs";

const repoRoot = fileURLToPath(new URL("../", import.meta.url));
const pairedScript = fileURLToPath(new URL("./paired-bench.mjs", import.meta.url));

function runNode(args, { cwd = repoRoot } = {}) {
  return new Promise((resolveP, reject) => {
    const child = spawn(process.execPath, args, {
      cwd,
      stdio: ["ignore", "pipe", "pipe"],
    });
    let stdout = "";
    let stderr = "";
    child.stdout.on("data", (d) => {
      stdout += d;
    });
    child.stderr.on("data", (d) => {
      stderr += d;
    });
    child.on("error", reject);
    child.on("close", (code) => resolveP({ code: code ?? 1, stdout, stderr }));
  });
}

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

// validateStressReport / extractMetrics
const stress = mockStressReport({ label: "A-r1", variant: "A", round: 0 });
assert.deepEqual(validateStressReport(stress, "ramp.volatile.1sub"), []);
const m = extractMetrics(stress, "ramp.volatile.1sub");
assert.equal(m.focusCaseId, "ramp.volatile.1sub");
assert.ok(m.p99Ms > 0);
assert.equal(m.correctness.lossEvents, 0);

assert.match(
  validateStressReport({ schema: "volts-stress-bench/v3", cases: [] }, "x")[0],
  /expected schema/,
);
assert.match(validateStressReport({ schema: STRESS_SCHEMA }, "x")[0], /empty cases/);
const wrongCase = mockStressReport({ label: "x", variant: "A", round: 0 });
assert.match(
  validateStressReport(wrongCase, "ramp.durable.10sub")[0],
  /not found/,
);
const noP99 = {
  schema: STRESS_SCHEMA,
  cases: [
    {
      id: "ramp.volatile.1sub",
      passed: true,
      drops: 0,
      gaps: 0,
      duplicates: 0,
      errors: 0,
      latency: {},
      details: { operatingPoint: { p99Le400usExact: false } },
    },
  ],
};
assert.match(validateStressReport(noP99, "ramp.volatile.1sub")[0], /finite p99/);

// exact exceedance: rounded p99 under 400 ms must not pass when flag is false
const misleading = {
  schema: STRESS_SCHEMA,
  cases: [
    {
      id: "ramp.volatile.1sub",
      passed: true,
      drops: 0,
      gaps: 0,
      duplicates: 0,
      errors: 0,
      ingressPerSec: 1,
      egressPerSec: 1,
      latency: { n: 100, p99Ms: 0.35, maxMs: 0.5 },
      details: {
        operatingPoint: {
          p99Le400usExact: false,
          steadyStateHealthy: true,
        },
      },
    },
  ],
};
const misM = extractMetrics(misleading, "ramp.volatile.1sub");
assert.equal(misM.p99Le400usExact, false);
assert.equal(misM.thresholdPass, false);
assert.equal(countBooleanExceedance([misM], "p99Le400usExact").pass, 0);

// aggregate paired rounds (7 rounds simulated)
const roundRows = [];
for (let r = 0; r < 7; r += 1) {
  for (const variant of alternatingOrder(r)) {
    const stressR = mockStressReport({ label: "x", variant, round: r });
    const metrics = extractMetrics(stressR, "ramp.volatile.1sub");
    roundRows.push({ variant, metrics });
  }
}
const agg = aggregatePairedRounds(roundRows, 400);
assert.equal(roundRows.length, 14);
assert.ok(agg.metrics.p99Ms.A.n === 7);
assert.ok(agg.metrics.p99Ms.B.n === 7);
assert.ok(agg.metrics.p99Ms.delta.absolute !== null);
assert.match(agg.exceedance.p99Le400usExact.A, /^\d+\/7 rounds/);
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
    validationErrors: [],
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

// parseArgs: positive integer rounds only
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
assert.throws(() => parseArgs(["--rounds", "2.5"]), /--rounds must be a positive integer/);
assert.throws(() => parseArgs(["--rounds", "0"]), /--rounds must be a positive integer/);

// resolveCliPaths (blocker 1)
const cwd = "/tmp/paired-resolve-cwd";
const resolved = resolveCliPaths(
  {
    bench: "target/release/volts_stress_bench",
    aBroker: "./brokers/a",
    bBroker: "./brokers/b",
    workDir: "bench-work",
    outJson: "out/report.json",
    outMd: "out/report.md",
  },
  cwd,
);
assert.equal(resolved.bench, join(cwd, "target/release/volts_stress_bench"));
assert.equal(resolved.aBroker, resolve(cwd, "./brokers/a"));
assert.equal(resolved.workDir, join(cwd, "bench-work"));

// CLI dry-run integration
const dir = await mkdtemp(join(tmpdir(), "paired-bench-test-"));
const outJson = join(dir, "report.json");
const outMd = join(dir, "report.md");
const dry = await runNode([
  "scripts/paired-bench.mjs",
  "--dry-run",
  "--rounds",
  "3",
  "--out-json",
  outJson,
  "--out-md",
  outMd,
]);
assert.equal(dry.code, 0, dry.stderr);
const saved = JSON.parse(await readFile(outJson, "utf8"));
assert.equal(saved.rounds, 3);
assert.ok(saved.passed);

// relative bench + work-dir with stub stress bench (blocker 1 integration)
const stubDir = await mkdtemp(join(tmpdir(), "paired-stub-"));
const stubWork = join(stubDir, "work");
await mkdir(stubWork, { recursive: true });
const stubBenchRel = "stub-stress-bench.mjs";
const stubBenchPath = join(stubDir, stubBenchRel);
await writeFile(
  stubBenchPath,
  `#!/usr/bin/env node
import { writeFileSync, unlinkSync } from "node:fs";
const argv = process.argv.slice(2);
const jsonFlag = argv.indexOf("--json");
const jsonOut = jsonFlag >= 0 ? argv[jsonFlag + 1] : null;
const writeReport = process.env.STUB_WRITE === "1";
if (writeReport && jsonOut) {
  const label = argv[argv.indexOf("--label") + 1] ?? "stub";
  writeFileSync(jsonOut, JSON.stringify({
    schema: ${JSON.stringify(STRESS_SCHEMA)},
    label,
    cases: [{
      id: "ramp.volatile.1sub",
      passed: true,
      drops: 0, gaps: 0, duplicates: 0, errors: 0,
      ingressPerSec: 1000, egressPerSec: 1000,
      latency: { n: 5000, p99Ms: 0.32, maxMs: 0.4 },
      details: {
        operatingPoint: {
          p99Le400usExact: true,
          worstReaderP99Le400usExact: true,
          steadyStateHealthy: true,
        },
      },
    }],
  }));
} else if (jsonOut) {
  try { unlinkSync(jsonOut); } catch {}
}
process.exit(0);
`,
);
await chmod(stubBenchPath, 0o755);
const fakeBroker = join(stubDir, "volts-broker-stub");
await writeFile(fakeBroker, "#!/bin/sh\necho stub\n");
await chmod(fakeBroker, 0o755);

process.env.STUB_WRITE = "1";
const stubRun = await runNode(
  [
    pairedScript,
    "--rounds",
    "1",
    "--bench",
    stubBenchRel,
    "--a-broker",
    fakeBroker,
    "--b-broker",
    fakeBroker,
    "--work-dir",
    "work",
    "--out-json",
    "paired-out.json",
  ],
  { cwd: stubDir },
);
assert.equal(stubRun.code, 0, stubRun.stderr + stubRun.stdout);

// stale JSON: bench exits 0 but does not write (blocker 3)
process.env.STUB_WRITE = "0";
const stalePath = join(stubWork, "a-round-1.json");
await writeFile(stalePath, JSON.stringify({ stale: true }));
const staleRun = await runNode(
  [
    pairedScript,
    "--rounds",
    "1",
    "--bench",
    stubBenchRel,
    "--a-broker",
    fakeBroker,
    "--b-broker",
    fakeBroker,
    "--work-dir",
    "work",
  ],
  { cwd: stubDir },
);
delete process.env.STUB_WRITE;
assert.equal(staleRun.code, 1, "must fail when JSON missing after spawn");
assert.match(staleRun.stderr, /did not write JSON|validation failed/i);

// wrong schema fails closed (blocker 2) via dry-run CLI path is harder — unit gate on buildFinalReport
const invalidFinal = buildFinalReport({
  rounds: 1,
  latencyThresholdUs: 400,
  focusCaseId: "ramp.volatile.1sub",
  variants: {
    A: { label: "A", broker: "x" },
    B: { label: "B", broker: "y" },
  },
  roundResults: [
    {
      round: 1,
      order: ["A", "B"],
      variant: "A",
      label: "A",
      metrics: null,
      validationErrors: ["expected schema volts-stress-bench/v4, got volts-stress-bench/v3"],
    },
  ],
  dryRun: false,
  validationGatePassed: false,
});
assert.equal(invalidFinal.passed, false);

const failStress = {
  schema: STRESS_SCHEMA,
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

// runStressBench writes fresh JSON when STUB_WRITE=1
process.env.STUB_WRITE = "1";
const jsonOutStub = join(stubWork, "fresh.json");
await writeFile(jsonOutStub, '{"stale":true}');
await runStressBench({
  bench: stubBenchPath,
  broker: fakeBroker,
  scenarios: "ramp.volatile.1sub",
  extraArgs: [],
  workDir: stubWork,
  label: "fresh-test",
  jsonOut: jsonOutStub,
});
const fresh = JSON.parse(await readFile(jsonOutStub, "utf8"));
assert.equal(fresh.schema, STRESS_SCHEMA);
assert.notEqual(fresh.stale, true);
delete process.env.STUB_WRITE;

console.log("scripts/test-paired-bench.mjs: all tests passed");
