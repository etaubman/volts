#!/usr/bin/env node
/**
 * Alternating A/B paired-round runner for `volts_stress_bench`.
 * Compares two broker binaries or configs with order flipped each round
 * so thermal and cache drift tend to cancel out.
 */
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { access } from "node:fs/promises";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { constants } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

export const PAIRED_SCHEMA = "volts-paired-bench/v1";
export const STRESS_SCHEMA = "volts-stress-bench/v4";

/** Round index 0-based: A then B, then B then A, … */
export function alternatingOrder(roundIndex) {
  return roundIndex % 2 === 0 ? ["A", "B"] : ["B", "A"];
}

export function percentile(sorted, p) {
  if (sorted.length === 0) return null;
  if (sorted.length === 1) return sorted[0];
  const idx = (sorted.length - 1) * p;
  const lo = Math.floor(idx);
  const hi = Math.ceil(idx);
  if (lo === hi) return sorted[lo];
  const w = idx - lo;
  return sorted[lo] * (1 - w) + sorted[hi] * w;
}

/** Numeric summary: median, IQR (Q1–Q3), min, max. */
export function summarizeNumeric(values) {
  const samples = values.filter((v) => v != null && Number.isFinite(v));
  const sorted = [...samples].sort((a, b) => a - b);
  if (sorted.length === 0) {
    return { n: 0, median: null, q1: null, q3: null, min: null, max: null, samples: [] };
  }
  return {
    n: sorted.length,
    median: percentile(sorted, 0.5),
    q1: percentile(sorted, 0.25),
    q3: percentile(sorted, 0.75),
    min: sorted[0],
    max: sorted[sorted.length - 1],
    samples: sorted,
  };
}

export function deltaBvsA(summaryA, summaryB) {
  const a = summaryA.median;
  const b = summaryB.median;
  if (a == null || b == null) {
    return { absolute: null, percent: null };
  }
  return {
    absolute: b - a,
    percent: a !== 0 ? ((b - a) / a) * 100 : null,
  };
}

export function exceedanceLabel(passCount, total, thresholdUs) {
  return `${passCount}/${total} rounds ≤ ${thresholdUs} µs`;
}

export function countBooleanExceedance(roundMetrics, key) {
  let pass = 0;
  let total = 0;
  for (const row of roundMetrics) {
    const v = row[key];
    if (v == null) continue;
    total += 1;
    if (v === true) pass += 1;
  }
  return { pass, total };
}

/** Loss / correctness counters from a stress-bench report. */
export function correctnessTotals(report) {
  let drops = 0;
  let gaps = 0;
  let duplicates = 0;
  let errors = 0;
  let failedCases = 0;
  for (const c of report.cases ?? []) {
    drops += Number(c.drops ?? 0);
    gaps += Number(c.gaps ?? 0);
    duplicates += Number(c.duplicates ?? 0);
    errors += Number(c.errors ?? 0);
    if (c.passed === false) failedCases += 1;
  }
  const lossEvents = drops + gaps + duplicates + errors;
  return { drops, gaps, duplicates, errors, lossEvents, failedCases };
}

export function correctnessGatePassed(totalsList) {
  return totalsList.every((t) => t.lossEvents === 0 && t.failedCases === 0);
}

function latencyMs(caseRow) {
  const lat = caseRow?.latency;
  if (!lat) return null;
  const v = lat.p99Ms ?? lat.p99_ms;
  return v == null ? null : Number(v);
}

function numField(obj, ...keys) {
  for (const k of keys) {
    if (obj && obj[k] != null) return Number(obj[k]);
  }
  return null;
}

/** Headline metrics from one stress-bench JSON report. */
export function extractMetrics(report, focusCaseId = "ramp.volatile.1sub") {
  let focus = (report.cases ?? []).find((c) => c.id === focusCaseId);
  if (!focus) {
    focus = (report.cases ?? []).find((c) => String(c.id ?? "").startsWith("ramp."));
  }
  const op = focus?.details?.operatingPoint ?? null;
  const p99Us =
    latencyMs(focus) != null ? latencyMs(focus) * 1000 : null;
  const healthy5ms = numField(focus?.details, "healthy5ms", "healthy_5ms");
  const p99Le400 =
    op?.p99Le400usExact ?? op?.p99_le_400us_exact ?? null;
  const worstReaderP99Le400 =
    op?.worstReaderP99Le400usExact ?? op?.worst_reader_p99_le_400us_exact ?? null;
  const thresholdPass =
    p99Le400 === true ||
    (p99Us != null && p99Us <= 400 && op?.steadyStateHealthy !== false);
  return {
    focusCaseId: focus?.id ?? focusCaseId,
    p99Ms: latencyMs(focus),
    p99Us,
    ingressPerSec: numField(focus, "ingressPerSec", "ingress_per_sec"),
    egressPerSec: numField(focus, "egressPerSec", "egress_per_sec"),
    healthy5msMsgPerSec: healthy5ms,
    p99Le400usExact: p99Le400,
    worstReaderP99Le400usExact: worstReaderP99Le400,
    thresholdPass,
    correctness: correctnessTotals(report),
  };
}

export function aggregatePairedRounds(roundRows, latencyThresholdUs) {
  const byVariant = { A: [], B: [] };
  const correctness = [];
  for (const row of roundRows) {
    byVariant[row.variant].push(row.metrics);
    correctness.push(row.metrics.correctness);
  }
  const numericKeys = [
    ["p99Ms", "p99Ms"],
    ["p99Us", "p99Us"],
    ["ingressPerSec", "ingressPerSec"],
    ["egressPerSec", "egressPerSec"],
    ["healthy5msMsgPerSec", "healthy5msMsgPerSec"],
  ];
  const metrics = {};
  for (const [outKey, field] of numericKeys) {
    const sumA = summarizeNumeric(byVariant.A.map((m) => m[field]));
    const sumB = summarizeNumeric(byVariant.B.map((m) => m[field]));
    metrics[outKey] = { A: sumA, B: sumB, delta: deltaBvsA(sumA, sumB) };
  }
  const gateA = countBooleanExceedance(
    byVariant.A.map((m) => ({ thresholdPass: m.thresholdPass })),
    "thresholdPass",
  );
  const gateB = countBooleanExceedance(
    byVariant.B.map((m) => ({ thresholdPass: m.thresholdPass })),
    "thresholdPass",
  );
  const exactA = countBooleanExceedance(byVariant.A, "p99Le400usExact");
  const exactB = countBooleanExceedance(byVariant.B, "p99Le400usExact");
  return {
    metrics,
    exceedance: {
      latencyThresholdUs,
      byP99Ms: {
        A: exceedanceLabel(gateA.pass, gateA.total, latencyThresholdUs),
        B: exceedanceLabel(gateB.pass, gateB.total, latencyThresholdUs),
      },
      p99Le400usExact: {
        A: `${exactA.pass}/${exactA.total}`,
        B: `${exactB.pass}/${exactB.total}`,
      },
    },
    correctnessGatePassed: correctnessGatePassed(correctness),
  };
}

export function practicalSummary(aggregate, variantLabels = { A: "A", B: "B" }) {
  const p99 = aggregate.metrics.p99Ms;
  const aMed = p99?.A?.median;
  const bMed = p99?.B?.median;
  const d = p99?.delta;
  const parts = [];
  if (aMed != null && bMed != null && d?.percent != null) {
    const dir = d.percent < 0 ? "improves" : d.percent > 0 ? "regresses" : "matches";
    const pct = Math.abs(d.percent).toFixed(1);
    parts.push(
      `${variantLabels.B} ${dir} focus-case p99 by ${pct}% (median ${bMed.toFixed(3)} ms vs ${aMed.toFixed(3)} ms for ${variantLabels.A}).`,
    );
  }
  const ex = aggregate.exceedance;
  parts.push(
    `Tail gate (≤ ${ex.latencyThresholdUs} µs): ${variantLabels.A} ${ex.byP99Ms.A}, ${variantLabels.B} ${ex.byP99Ms.B}.`,
  );
  parts.push(
    `Exact p99≤400 µs flag: ${variantLabels.A} ${ex.p99Le400usExact.A}, ${variantLabels.B} ${ex.p99Le400usExact.B}.`,
  );
  if (!aggregate.correctnessGatePassed) {
    parts.push("Correctness gate **failed** (loss or failed cases in at least one round).");
  } else {
    parts.push("Correctness gate passed (zero loss errors and no failed cases).");
  }
  return parts.join(" ");
}

function fmtNum(v, digits = 3) {
  return v == null ? "—" : Number(v).toFixed(digits);
}

function fmtDelta(d, unit = "") {
  if (d.absolute == null) return "—";
  const pct = d.percent == null ? "" : ` (${d.percent >= 0 ? "+" : ""}${d.percent.toFixed(1)}%)`;
  return `${d.absolute >= 0 ? "+" : ""}${fmtNum(d.absolute)}${unit}${pct}`;
}

export function renderMarkdown(report) {
  const lines = [];
  lines.push(`## Paired A/B benchmark (${report.rounds} round${report.rounds === 1 ? "" : "s"})`);
  lines.push("");
  lines.push(`- Schema: \`${report.schema}\``);
  lines.push(`- Focus case: \`${report.focusCaseId}\``);
  lines.push(`- Variants: **${report.variants.A.label}** (A) vs **${report.variants.B.label}** (B)`);
  lines.push(`- Latency threshold: ${report.latencyThresholdUs} µs`);
  lines.push("");
  lines.push("### Per-metric summary (median, IQR, min–max)");
  lines.push("");
  lines.push("| Metric | A median | A Q1–Q3 | A min–max | B median | B Q1–Q3 | B min–max | Δ B vs A |");
  lines.push("|---|---:|---:|---:|---:|---:|---:|---:|");
  for (const [key, block] of Object.entries(report.aggregate.metrics)) {
    const a = block.A;
    const b = block.B;
    lines.push(
      `| ${key} | ${fmtNum(a.median)} | ${fmtNum(a.q1)}–${fmtNum(a.q3)} | ${fmtNum(a.min)}–${fmtNum(a.max)} | ${fmtNum(b.median)} | ${fmtNum(b.q1)}–${fmtNum(b.q3)} | ${fmtNum(b.min)}–${fmtNum(b.max)} | ${fmtDelta(block.delta)} |`,
    );
  }
  lines.push("");
  lines.push("### Tail exceedance");
  lines.push("");
  lines.push(`- By focus p99 ≤ ${report.latencyThresholdUs} µs: A ${report.aggregate.exceedance.byP99Ms.A}, B ${report.aggregate.exceedance.byP99Ms.B}`);
  lines.push(`- Exact \`p99Le400usExact\` at operating point: A ${report.aggregate.exceedance.p99Le400usExact.A}, B ${report.aggregate.exceedance.p99Le400usExact.B}`);
  lines.push("");
  lines.push("### Practical summary");
  lines.push("");
  lines.push(report.practicalSummary);
  lines.push("");
  lines.push("### Rounds");
  lines.push("");
  lines.push("| Round | Order | Variant | Focus p99 (ms) | ≤ threshold | Loss events |");
  lines.push("|---:|---|---|---:|---|---:|");
  for (const r of report.roundResults) {
    const m = r.metrics;
    lines.push(
      `| ${r.round} | ${r.order.join("→")} | ${r.variant} (${r.label}) | ${fmtNum(m.p99Ms)} | ${m.thresholdPass ? "yes" : "no"} | ${m.correctness.lossEvents} |`,
    );
  }
  lines.push("");
  return lines.join("\n");
}

export function buildFinalReport({
  rounds,
  latencyThresholdUs,
  variants,
  focusCaseId,
  roundResults,
  dryRun,
}) {
  const aggregate = aggregatePairedRounds(roundResults, latencyThresholdUs);
  const practical = practicalSummary(aggregate, {
    A: variants.A.label,
    B: variants.B.label,
  });
  return {
    schema: PAIRED_SCHEMA,
    stressSchema: STRESS_SCHEMA,
    rounds,
    latencyThresholdUs,
    focusCaseId,
    dryRun: !!dryRun,
    variants,
    roundResults,
    aggregate,
    practicalSummary: practical,
    passed: aggregate.correctnessGatePassed,
  };
}

export function mockStressReport({ label, variant, round }) {
  const jitter = ((round * 17 + (variant === "B" ? 3 : 0)) % 11) * 0.002;
  const p99Ms = (variant === "B" ? 0.31 : 0.34) + jitter;
  const p99Le400 = p99Ms <= 0.4;
  return {
    schema: STRESS_SCHEMA,
    label,
    casesPassed: 1,
    cases: [
      {
        id: "ramp.volatile.1sub",
        passed: true,
        drops: 0,
        gaps: 0,
        duplicates: 0,
        errors: 0,
        ingressPerSec: 50_000 - (variant === "B" ? 500 : 0),
        egressPerSec: 50_000,
        latency: { n: 10_000, p99Ms, maxMs: p99Ms * 1.2 },
        details: {
          healthy5ms: 48_000,
          operatingPoint: {
            offered: "50000",
            steadyStateHealthy: true,
            p99Le400usExact: p99Le400,
            worstReaderP99Le400usExact: p99Le400,
            latency: { n: 10_000, p99Ms, maxMs: p99Ms * 1.2 },
          },
        },
      },
    ],
  };
}

async function executableExists(path) {
  try {
    await access(path, constants.X_OK);
    return true;
  } catch {
    return false;
  }
}

async function runProcess(cmd, args, { cwd } = {}) {
  return new Promise((resolve, reject) => {
    const child = spawn(cmd, args, { cwd, stdio: ["ignore", "pipe", "pipe"] });
    let stdout = "";
    let stderr = "";
    child.stdout.on("data", (d) => {
      stdout += d;
    });
    child.stderr.on("data", (d) => {
      stderr += d;
    });
    child.on("error", reject);
    child.on("close", (code) => {
      resolve({ code: code ?? 1, stdout, stderr });
    });
  });
}

async function tasksetAvailable() {
  if (process.platform !== "linux") return false;
  return executableExists("/usr/bin/taskset");
}

export async function runStressBench({
  bench,
  broker,
  brokerCpus,
  driverCpus,
  scenarios,
  warmupSecs,
  quick,
  extraArgs,
  workDir,
  label,
  jsonOut,
}) {
  const args = [
    "--broker",
    broker,
    "--scenarios",
    scenarios,
    "--label",
    label,
    "--json",
    jsonOut,
  ];
  if (brokerCpus) args.push("--broker-cpus", brokerCpus);
  if (driverCpus) args.push("--publisher-cpus", driverCpus);
  if (quick) args.push("--quick");
  if (warmupSecs != null && warmupSecs > 0) {
    args.push("--step-secs", String(Math.max(1, Math.min(warmupSecs, 30))));
  }
  args.push(...extraArgs);
  let cmd = bench;
  let spawnArgs = args;
  if (brokerCpus && (await tasksetAvailable())) {
    cmd = "taskset";
    spawnArgs = ["-c", brokerCpus, bench, ...args];
  }
  const { code, stdout, stderr } = await runProcess(cmd, spawnArgs, { cwd: workDir });
  if (code !== 0) {
    const msg = stderr.trim() || stdout.trim() || `exit ${code}`;
    throw new Error(`volts_stress_bench failed for ${label}: ${msg}`);
  }
  const text = await readFile(jsonOut, "utf8");
  return JSON.parse(text);
}

function printHelp() {
  console.log(`Usage: node scripts/paired-bench.mjs [options]

Alternating paired rounds compare variant A vs B using volts_stress_bench.

Options:
  --rounds <n>              Paired rounds (3 engineering, 7 sign-off). Default 3.
  --a-broker <path>         Broker binary for A (required unless --dry-run).
  --b-broker <path>         Broker binary for B (required unless --dry-run).
  --a-label <name>          Report label for A. Default "A".
  --b-label <name>          Report label for B. Default "B".
  --bench <path>            volts_stress_bench executable. Default target/release/volts_stress_bench.
  --scenarios <expr>        Passed to --scenarios. Default "ramp.volatile.1sub".
  --broker-cpus <list>      taskset-style list for brokers (--broker-cpus).
  --driver-cpus <list>      Pacer CPUs (--publisher-cpus).
  --warmup-secs <n>         Shorter --step-secs cap for warmup runs (optional).
  --quick                   Pass --quick to stress bench.
  --latency-threshold-us <n>  Tail gate in µs. Default 400.
  --focus-case <id>         Case id for headline metrics. Default ramp.volatile.1sub.
  --out-json <path>         Write machine-readable JSON report.
  --out-md <path>           Write Markdown report (also printed to stdout).
  --work-dir <path>         Temp JSON and data root parent.
  --dry-run                 Mock stress-bench JSON (no subprocess).
  --help                    Show this help.
`);
}

export function parseArgs(argv) {
  const opts = {
    rounds: 3,
    aBroker: null,
    bBroker: null,
    aLabel: "A",
    bLabel: "B",
    bench: "target/release/volts_stress_bench",
    scenarios: "ramp.volatile.1sub",
    brokerCpus: null,
    driverCpus: null,
    warmupSecs: null,
    quick: false,
    latencyThresholdUs: 400,
    focusCaseId: "ramp.volatile.1sub",
    outJson: null,
    outMd: null,
    workDir: null,
    dryRun: false,
    extraArgs: [],
  };
  const rest = [...argv];
  while (rest.length) {
    const a = rest.shift();
    if (a === "--help" || a === "-h") {
      opts.help = true;
      continue;
    }
    if (a === "--dry-run") {
      opts.dryRun = true;
      continue;
    }
    if (a === "--quick") {
      opts.quick = true;
      continue;
    }
    const need = (flag) => {
      const v = rest.shift();
      assert(v != null && !v.startsWith("-"), `Missing value for ${flag}`);
      return v;
    };
    switch (a) {
      case "--rounds":
        opts.rounds = Number(need(a));
        break;
      case "--a-broker":
        opts.aBroker = need(a);
        break;
      case "--b-broker":
        opts.bBroker = need(a);
        break;
      case "--a-label":
        opts.aLabel = need(a);
        break;
      case "--b-label":
        opts.bLabel = need(a);
        break;
      case "--bench":
        opts.bench = need(a);
        break;
      case "--scenarios":
        opts.scenarios = need(a);
        break;
      case "--broker-cpus":
        opts.brokerCpus = need(a);
        break;
      case "--driver-cpus":
        opts.driverCpus = need(a);
        break;
      case "--warmup-secs":
        opts.warmupSecs = Number(need(a));
        break;
      case "--latency-threshold-us":
        opts.latencyThresholdUs = Number(need(a));
        break;
      case "--focus-case":
        opts.focusCaseId = need(a);
        break;
      case "--out-json":
        opts.outJson = need(a);
        break;
      case "--out-md":
        opts.outMd = need(a);
        break;
      case "--work-dir":
        opts.workDir = need(a);
        break;
      default:
        opts.extraArgs.push(a);
        break;
    }
  }
  assert(Number.isFinite(opts.rounds) && opts.rounds >= 1, "--rounds must be ≥ 1");
  assert(
    Number.isFinite(opts.latencyThresholdUs) && opts.latencyThresholdUs > 0,
    "--latency-threshold-us must be > 0",
  );
  return opts;
}

async function main() {
  const opts = parseArgs(process.argv.slice(2));
  if (opts.help) {
    printHelp();
    return;
  }
  if (!opts.dryRun) {
    assert(opts.aBroker && opts.bBroker, "--a-broker and --b-broker are required (or use --dry-run)");
  }
  const workDir = opts.workDir ?? join(tmpdir(), `volts-paired-bench-${Date.now()}`);
  await mkdir(workDir, { recursive: true });

  const variants = {
    A: { label: opts.aLabel, broker: opts.aBroker ?? "(dry-run)" },
    B: { label: opts.bLabel, broker: opts.bBroker ?? "(dry-run)" },
  };
  const roundResults = [];

  for (let r = 0; r < opts.rounds; r += 1) {
    const order = alternatingOrder(r);
    for (const variant of order) {
      const v = variants[variant];
      const label = `${v.label}-r${r + 1}`;
      const jsonOut = join(workDir, `${variant.toLowerCase()}-round-${r + 1}.json`);
      let stress;
      if (opts.dryRun) {
        stress = mockStressReport({ label, variant, round: r });
        await writeFile(jsonOut, JSON.stringify(stress, null, 2));
      } else {
        stress = await runStressBench({
          bench: opts.bench,
          broker: v.broker,
          brokerCpus: opts.brokerCpus,
          driverCpus: opts.driverCpus,
          scenarios: opts.scenarios,
          warmupSecs: opts.warmupSecs,
          quick: opts.quick,
          extraArgs: opts.extraArgs,
          workDir,
          label,
          jsonOut,
        });
      }
      const metrics = extractMetrics(stress, opts.focusCaseId);
      metrics.thresholdPass =
        metrics.p99Us != null && metrics.p99Us <= opts.latencyThresholdUs;
      roundResults.push({
        round: r + 1,
        order,
        variant,
        label: v.label,
        stressLabel: label,
        jsonPath: jsonOut,
        metrics,
      });
    }
  }

  const finalReport = buildFinalReport({
    rounds: opts.rounds,
    latencyThresholdUs: opts.latencyThresholdUs,
    variants,
    focusCaseId: opts.focusCaseId,
    roundResults,
    dryRun: opts.dryRun,
  });
  const md = renderMarkdown(finalReport);
  if (opts.outJson) {
    await writeFile(opts.outJson, JSON.stringify(finalReport, null, 2));
  }
  if (opts.outMd) {
    await writeFile(opts.outMd, md);
  }
  console.log(md);
  if (!finalReport.passed) {
    console.error("paired-bench: correctness gate failed");
    process.exitCode = 1;
  }
}

const isMain =
  process.argv[1] && pathToFileURL(process.argv[1]).href === import.meta.url;
if (isMain) {
  main().catch((err) => {
    console.error(err.message ?? err);
    process.exitCode = 1;
  });
}