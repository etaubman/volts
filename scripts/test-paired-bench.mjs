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
import * as pb from "./paired-bench.mjs";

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
  "400",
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

// ---------------------------------------------------------------------------
// Verdict accuracy. Each case below encodes a required decision. Failures are
// collected so one run lists every mismatch instead of stopping at the first.
// Convention (same as scripts/roadmap_bench.py tail_pass): a sample is late when
// its duration is strictly above the limit, and a limit holds only when
// 100 * late <= eligible samples, for the pooled readers and the worst reader.
// ---------------------------------------------------------------------------
const verdictFailures = [];
async function verdictCase(name, fn) {
  try {
    await fn();
  } catch (err) {
    verdictFailures.push(name + ": " + String(err?.message ?? err).split("\n")[0]);
  }
}
const FOCUS = "ramp.volatile.1sub";
function probeCase(p99Ms = 0.3) {
  return {
    id: FOCUS,
    passed: true,
    drops: 0,
    gaps: 0,
    duplicates: 0,
    errors: 0,
    ingressPerSec: 200000,
    egressPerSec: 200000,
    latency: { n: 10000, p99Ms },
    details: {
      operatingPoint: {
        p99Le400usExact: true,
        worstReaderP99Le400usExact: true,
        steadyStateHealthy: true,
      },
    },
  };
}
function countedCase({ n = 10000, over150 = 0, over400 = 0, worst150 = over150, worst400 = over400 } = {}) {
  const c = probeCase(0.1);
  c.details.operatingPoint = {
    steadyStateHealthy: true,
    validSamples: n,
    over150us: over150,
    worstReaderValidSamples150us: n,
    worstReaderOver150us: worst150,
    over400us: over400,
    worstReaderValidSamples: n,
    worstReaderOver400us: worst400,
  };
  return c;
}
function reportOf(...cases) {
  return { schema: STRESS_SCHEMA, cases };
}
function pairedRows(report, arms = ["A", "B"]) {
  const errors = pb.validateStressReport(report, FOCUS);
  if (errors.length) throw new Error("fixture invalid: " + errors.join(", "));
  const metrics = pb.extractMetrics(report, FOCUS);
  return arms.map((variant) => ({ round: 1, variant, metrics }));
}
function verdictsOf(agg) {
  assert.ok(agg.verdicts, "aggregate has no verdicts object");
  return agg.verdicts;
}

await verdictCase("300 us p99 with only the 400 us flag, scored at 150 us, names 150 and does not pass", () => {
  const agg = pb.aggregatePairedRounds(pairedRows(reportOf(probeCase(0.3))), 150);
  const label = agg.exceedance.withinThreshold?.B ?? "";
  assert.match(label, /≤ 150 µs/, "label must name the configured threshold");
  assert.ok(!label.startsWith("1/1"), "a 300 us p99 cannot count as within 150 us: " + label);
  assert.notEqual(verdictsOf(agg).latency, "PASS");
  assert.notEqual(verdictsOf(agg).overall, "PASS");
  assert.ok(!agg.exceedance.p99Le400usExact.B.startsWith("1/1"), "legacy field still claims 1/1 at 150 us");
});

await verdictCase("150 us counts that exceed 1% give a latency FAIL at 150 us", () => {
  const agg = pb.aggregatePairedRounds(pairedRows(reportOf(countedCase({ over150: 500 }))), 150);
  assert.equal(verdictsOf(agg).latency, "FAIL");
  assert.equal(verdictsOf(agg).overall, "CAPACITY_FAIL");
});

for (const limit of [150, 400]) {
  for (const [late, want] of [[99, "PASS"], [100, "PASS"], [101, "FAIL"]]) {
    await verdictCase("exact count at " + limit + " us with " + late + " of 10,000 late gives " + want, () => {
      const counts = limit === 150 ? { over150: late, over400: 0 } : { over150: 0, over400: late };
      const agg = pb.aggregatePairedRounds(pairedRows(reportOf(countedCase(counts))), limit);
      assert.equal(verdictsOf(agg).latency, want);
    });
  }
}

await verdictCase("worst reader over 1% fails even when the pooled count is healthy", () => {
  const agg = pb.aggregatePairedRounds(pairedRows(reportOf(countedCase({ over400: 20, worst400: 200 }))), 400);
  assert.equal(verdictsOf(agg).latency, "FAIL");
});

await verdictCase("zero samples is INVALID", () => {
  const r = reportOf(probeCase());
  r.cases[0].latency.n = 0;
  const errors = pb.validateStressReport(r, FOCUS);
  assert.ok(errors.some((e) => /latency\.n/.test(e)), "no latency.n diagnostic: " + errors.join(", "));
  const fin = pb.buildFinalReport({
    rounds: 1, latencyThresholdUs: 400, focusCaseId: FOCUS,
    variants: { A: { label: "A" }, B: { label: "B" } },
    roundResults: ["A", "B"].map((variant) => ({ round: 1, order: ["A", "B"], variant, label: variant, metrics: null, validationErrors: errors })),
    validationGatePassed: false,
  });
  assert.equal(fin.verdicts?.overall, "INVALID");
  assert.equal(fin.passed, false);
});

for (const field of ["drops", "gaps", "duplicates", "errors", "passed"]) {
  await verdictCase("missing " + field + " is INVALID with a field diagnostic", () => {
    const r = reportOf(probeCase());
    delete r.cases[0][field];
    const errors = pb.validateStressReport(r, FOCUS);
    assert.ok(errors.some((e) => e.includes(field)), "no diagnostic naming " + field + ": " + errors.join(", "));
  });
}

await verdictCase("explicit zero counters on a passed case stay valid", () => {
  assert.deepEqual(pb.validateStressReport(reportOf(probeCase()), FOCUS), []);
});

await verdictCase("unsupported threshold is rejected by the aggregator", () => {
  assert.throws(() => pb.aggregatePairedRounds(pairedRows(reportOf(probeCase())), 300), /unsupported/i);
});

await verdictCase("unsupported threshold is rejected on the command line", () => {
  assert.throws(() => parseArgs(["--latency-threshold-us", "500", "--dry-run"]), /unsupported|150|400/i);
});

await verdictCase("a missing candidate arm is INVALID and stays visible", () => {
  const agg = pb.aggregatePairedRounds(pairedRows(reportOf(probeCase()), ["A"]), 400);
  assert.equal(verdictsOf(agg).validity, "INVALID");
  assert.equal(verdictsOf(agg).overall, "INVALID");
  assert.match(agg.exceedance.withinThreshold.B, /^0\/0/);
});

await verdictCase("one failed round keeps the report from passing", () => {
  const rows = pairedRows(reportOf(probeCase()));
  rows.push({ round: 2, variant: "A", metrics: rows[0].metrics }, { round: 2, variant: "B", metrics: null, validationErrors: ["boom"] });
  const agg = pb.aggregatePairedRounds(rows, 400);
  assert.equal(verdictsOf(agg).validity, "INVALID");
  assert.equal(agg.correctnessGatePassed, false);
});

await verdictCase("overall PASS needs validity, correctness, load and latency", () => {
  const agg = pb.aggregatePairedRounds(pairedRows(reportOf(countedCase())), 400);
  const v = verdictsOf(agg);
  assert.deepEqual([v.validity, v.correctness, v.load, v.latency, v.overall], ["VALID", "PASS", "PASS", "PASS", "PASS"]);
  const unhealthy = reportOf(countedCase());
  unhealthy.cases[0].details.operatingPoint.steadyStateHealthy = false;
  const u = verdictsOf(pb.aggregatePairedRounds(pairedRows(unhealthy), 400));
  assert.equal(u.load, "FAIL");
  assert.equal(u.latency, "PASS");
  assert.equal(u.overall, "CAPACITY_FAIL");
});

await verdictCase("a loss event is a CORRECTNESS_FAIL that overrides a load miss", () => {
  const r = reportOf(countedCase());
  r.cases[0].drops = 1;
  r.cases[0].details.operatingPoint.steadyStateHealthy = false;
  const v = verdictsOf(pb.aggregatePairedRounds(pairedRows(r), 400));
  assert.equal(v.correctness, "FAIL");
  assert.equal(v.overall, "CORRECTNESS_FAIL");
});

await verdictCase("counters that disagree with themselves are INVALID", () => {
  const r = reportOf(countedCase({ over400: 20000 }));
  const v = verdictsOf(pb.aggregatePairedRounds(pairedRows(r), 400));
  assert.equal(v.latency, "INVALID");
});

// The 18 helper-level probe inputs from the review. The adapter below is the
// probe's own reading of the reporter output, unchanged.
const probeRows = [];
function probeAssess(name, change, expected, us = 400, arms = ["A", "B"]) {
  const r = { schema: STRESS_SCHEMA, cases: [structuredClone(probeCase())] };
  change(r.cases[0], r);
  let valid = false;
  try {
    const errors = pb.validateStressReport(r, FOCUS);
    if (!errors.length) {
      const m = pb.extractMetrics(r, FOCUS);
      const a = pb.aggregatePairedRounds(arms.map((variant) => ({ variant, metrics: m })), us);
      valid = Boolean(a.correctnessGatePassed && m.thresholdPass && a.exceedance.p99Le400usExact.A.startsWith("1/1"));
    }
  } catch {
    valid = false;
  }
  probeRows.push({ name, expected, valid });
}
probeAssess("control", () => {}, true);
probeAssess("mislabel 150", () => {}, false, 150);
probeAssess("no samples", (x) => { x.latency.n = 0; }, false);
probeAssess("negative p99", (x) => { x.latency.p99Ms = -1; }, false);
probeAssess("empty latency string", (x) => { x.latency.p99Ms = ""; }, false);
probeAssess("missing p99", (x) => { delete x.latency.p99Ms; }, false);
probeAssess("missing loss fields", (x) => { for (const k of ["errors", "gaps", "drops", "duplicates"]) delete x[k]; }, false);
probeAssess("missing passed", (x) => { delete x.passed; }, false);
probeAssess("one actual drop", (x) => { x.drops = 1; }, false);
probeAssess("failed case", (x) => { x.passed = false; }, false);
probeAssess("duplicate case id", (x, r) => { r.cases.push(structuredClone(x)); }, false);
probeAssess("no candidate arm", () => {}, false, 400, ["A"]);
probeAssess("negative cancels gap", (x) => { x.drops = -1; x.gaps = 1; }, false);
probeAssess("reader fails limit", (x) => { x.details.operatingPoint.worstReaderP99Le400usExact = false; }, false);
probeAssess("explicit unhealthy", (x) => { x.details.operatingPoint.steadyStateHealthy = false; }, false);
probeAssess("missing operating point", (x) => { delete x.details.operatingPoint; }, false);
probeAssess("wrong schema", (x, r) => { r.schema = "other"; }, false);
probeAssess("zero ingress", (x) => { x.ingressPerSec = 0; }, false);
for (const row of probeRows) {
  if (row.valid !== row.expected) {
    verdictFailures.push("probe " + row.name + ": expected " + row.expected + ", got " + row.valid);
  }
}

await verdictCase("CLI dry run at 150 us reports the 150 us result, not the 400 us flag", async () => {
  const cliDir = await mkdtemp(join(tmpdir(), "paired-bench-150-"));
  const out = join(cliDir, "r.json");
  const run = await runNode(["scripts/paired-bench.mjs", "--dry-run", "--rounds", "2", "--latency-threshold-us", "150", "--out-json", out]);
  const rep = JSON.parse(await readFile(out, "utf8"));
  assert.equal(rep.verdicts?.latency, "FAIL", "dry-run mock p99 is above 150 us");
  assert.equal(rep.passed, false);
  assert.notEqual(run.code, 0);
  assert.match(run.stdout, /≤ 150 µs/);
});

if (verdictFailures.length) {
  console.error("verdict cases failing: " + verdictFailures.length);
  for (const f of verdictFailures) console.error("  - " + f);
  console.error("probe mismatches: " + probeRows.filter((r) => r.valid !== r.expected).length + "/" + probeRows.length);
  process.exit(1);
}
console.log("verdict cases passed; probe mismatches 0/" + probeRows.length);

// Rescore mode: verdicts re-derived from saved JSON without running anything.
{
  const rsDir = await mkdtemp(join(tmpdir(), "paired-rescore-"));
  const rsOut = join(rsDir, "rescore.json");
  const ev = "docs/desk-performance/evidence/";
  const rs = await runNode(["scripts/paired-bench.mjs", "--rescore", "--out-json", rsOut, ev + "p09-b-pair.json", ev + "p09-desk-100-low-wake.json", ev + "identical-builds.json"]);
  assert.equal(rs.code, 0, rs.stderr);
  const doc = JSON.parse(await readFile(rsOut, "utf8"));
  const verdictOf = (file, part) => doc.results.find((r) => r.file.endsWith(file)).rows.find((row) => row.part === part)?.verdict;
  assert.equal(verdictOf("p09-b-pair.json", "sparse p99 reduction >=75%"), "PASS");
  assert.equal(verdictOf("p09-b-pair.json", "no residual backlog"), "PASS");
  assert.equal(verdictOf("p09-b-pair.json", "no missed last write"), "PASS");
  assert.equal(verdictOf("p09-b-pair.json", "mixed p99 <=1.05x control"), "PASS");
  assert.equal(verdictOf("p09-b-pair.json", "busy spin and interior transaction cut"), "INVALID");
  assert.equal(verdictOf("p09-desk-100-low-wake.json", "display p99 <=500 ms"), "FAIL");
  assert.equal(verdictOf("identical-builds.json", "-"), "SKIPPED");
  assert.match(rs.stdout, /\| File \| Threshold \|/);

  // A changed frozen text has no scorer: UNSUPPORTED and a non-zero exit.
  const frozen = JSON.parse(await readFile("docs/desk-performance/frozen-thresholds.json", "utf8"));
  frozen.thresholds.find((t) => t.id === "changed-row-display-p99").value = "<=400 ms";
  const altered = join(rsDir, "altered.json");
  await writeFile(altered, JSON.stringify(frozen));
  const bad = await runNode(["scripts/paired-bench.mjs", "--rescore", "--thresholds", altered, ev + "p09-desk-100-low-wake.json"]);
  assert.notEqual(bad.code, 0);
  assert.match(bad.stdout, /UNSUPPORTED/);

  // Raw stress reports: counted evidence scores; zero samples is INVALID.
  const goodStress = join(rsDir, "good-stress.json");
  await writeFile(goodStress, JSON.stringify(reportOf(countedCase())));
  const zeroStress = join(rsDir, "zero-stress.json");
  const zero = reportOf(countedCase());
  zero.cases[0].latency.n = 0;
  await writeFile(zeroStress, JSON.stringify(zero));
  const sOut = join(rsDir, "stress.json");
  const s = await runNode(["scripts/paired-bench.mjs", "--rescore", "--latency-threshold-us", "150", "--out-json", sOut, goodStress, zeroStress]);
  assert.equal(s.code, 0, s.stderr);
  const sDoc = JSON.parse(await readFile(sOut, "utf8"));
  assert.equal(sDoc.results[0].rows[0].verdict, "PASS");
  assert.equal(sDoc.results[1].rows[0].verdict, "INVALID");

  // A saved paired report without raw round JSON or exact counts cannot pass on rescore.
  const legacy = {
    schema: PAIRED_SCHEMA,
    rounds: 1,
    latencyThresholdUs: 400,
    focusCaseId: FOCUS,
    variants: { A: { label: "A" }, B: { label: "B" } },
    passed: true,
    roundResults: ["A", "B"].map((variant) => ({
      round: 1,
      order: ["A", "B"],
      variant,
      jsonPath: join(rsDir, "missing-" + variant + ".json"),
      metrics: { p99Ms: 0.3, p99Le400usExact: true, thresholdPass: true },
    })),
  };
  const legacyPath = join(rsDir, "legacy-paired.json");
  await writeFile(legacyPath, JSON.stringify(legacy));
  const lOut = join(rsDir, "legacy.json");
  const l = await runNode(["scripts/paired-bench.mjs", "--rescore", "--out-json", lOut, legacyPath]);
  assert.equal(l.code, 0, l.stderr);
  const lRow = JSON.parse(await readFile(lOut, "utf8")).results[0].rows[0];
  assert.equal(lRow.verdict, "INVALID");
  assert.match(lRow.reason, /saved report said passed/);
}

// The benchmark reporter CI job runs this entry point.
const trackA = await runNode(["--test", "scripts/test-track-a-rescore.mjs"]);
assert.equal(trackA.code, 0, trackA.stdout + trackA.stderr);

console.log("scripts/test-paired-bench.mjs: all tests passed");
