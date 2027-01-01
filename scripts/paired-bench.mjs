#!/usr/bin/env node
/**
 * Alternating A/B paired-round runner for `volts_stress_bench`.
 * Compares two broker binaries or configs with order flipped each round
 * so thermal and cache drift tend to cancel out.
 */
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { access } from "node:fs/promises";
import { mkdir, readFile, writeFile, access as accessFile } from "node:fs/promises";
import { constants, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import {
  loadFrozenThresholds,
  rescoreFile,
  renderRescoreMarkdown,
} from "./lib/bench-rescore.mjs";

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

export function exceedanceLabel(passCount, total, thresholdUs, unscored = 0) {
  const base = `${passCount}/${total} rounds ≤ ${thresholdUs} µs`;
  return unscored > 0 ? `${base} (${unscored} without ${thresholdUs} µs evidence)` : base;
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

/** Latency limits the stress bench counts exactly. Any other limit cannot be scored. */
export const SUPPORTED_THRESHOLDS_US = Object.freeze([150, 400]);

export function assertSupportedThreshold(thresholdUs) {
  if (!SUPPORTED_THRESHOLDS_US.includes(thresholdUs)) {
    throw new Error(
      `unsupported latency threshold ${thresholdUs} µs: the stress bench counts late samples only at ${SUPPORTED_THRESHOLDS_US.join(" and ")} µs`,
    );
  }
  return thresholdUs;
}

const isCount = (v) => Number.isInteger(v) && v >= 0;

/**
 * Exact-count tail rule shared with scripts/roadmap_bench.py (tail_pass): a sample is
 * late when its duration is strictly above the limit, and the limit holds only when
 * 100 * late <= eligible samples. Returns null when the counts cannot support a decision.
 */
export function exactTailHolds(total, late) {
  if (!isCount(total) || !isCount(late) || total === 0 || late > total) return null;
  return 100 * late <= total;
}

const LOSS_FIELDS = ["drops", "gaps", "duplicates", "errors"];

/** Loss / correctness counters from a stress-bench report. Absent or malformed counters are recorded, never read as zero. */
export function correctnessTotals(report) {
  const totals = { drops: 0, gaps: 0, duplicates: 0, errors: 0 };
  let failedCases = 0;
  const invalidFields = [];
  const cases = Array.isArray(report?.cases) ? report.cases : [];
  for (const c of cases) {
    for (const k of LOSS_FIELDS) {
      if (isCount(c?.[k])) totals[k] += c[k];
      else invalidFields.push(`${c?.id ?? "?"}.${k}`);
    }
    if (typeof c?.passed !== "boolean") invalidFields.push(`${c?.id ?? "?"}.passed`);
    else if (c.passed === false) failedCases += 1;
  }
  const lossEvents = totals.drops + totals.gaps + totals.duplicates + totals.errors;
  return {
    ...totals,
    lossEvents,
    failedCases,
    invalidFields,
    complete: cases.length > 0 && invalidFields.length === 0,
  };
}

export function correctnessGatePassed(totalsList) {
  return (
    totalsList.length > 0 &&
    totalsList.every(
      (t) => t != null && t.complete !== false && t.lossEvents === 0 && t.failedCases === 0,
    )
  );
}

function latencyMs(caseRow) {
  const lat = caseRow?.latency;
  if (!lat) return null;
  const v = lat.p99Ms ?? lat.p99_ms;
  return typeof v === "number" && Number.isFinite(v) ? v : null;
}

function numField(obj, ...keys) {
  for (const k of keys) {
    if (obj && typeof obj[k] === "number" && Number.isFinite(obj[k])) return obj[k];
  }
  return null;
}

function field(obj, ...keys) {
  for (const k of keys) {
    if (obj && obj[k] !== undefined && obj[k] !== null) return obj[k];
  }
  return undefined;
}

/** Fail-closed checks on stress-bench JSON before metrics are trusted. */
export function validateStressReport(report, focusCaseId) {
  const errors = [];
  if (report?.schema !== STRESS_SCHEMA) {
    errors.push(
      `expected schema ${STRESS_SCHEMA}, got ${String(report?.schema ?? "missing")}`,
    );
  }
  const cases = report?.cases;
  if (!Array.isArray(cases) || cases.length === 0) {
    errors.push("stress report has missing or empty cases");
    return errors;
  }
  const seen = new Set();
  for (const c of cases) {
    if (seen.has(c?.id)) errors.push(`duplicate case id ${c?.id}`);
    seen.add(c?.id);
  }
  const focus = cases.find((c) => c.id === focusCaseId);
  if (!focus) {
    errors.push(`focus case ${focusCaseId} not found in report`);
    return errors;
  }
  const p99Ms = latencyMs(focus);
  if (p99Ms == null) {
    errors.push(`focus case ${focusCaseId} has no finite p99 latency`);
  } else if (p99Ms < 0) {
    errors.push(`focus case ${focusCaseId} has negative p99 latency ${p99Ms}`);
  }
  const n = focus.latency?.n;
  if (!Number.isInteger(n) || n <= 0) {
    errors.push(`focus case ${focusCaseId} latency.n must be a positive integer sample count, got ${JSON.stringify(n)}`);
  }
  const ingress = numField(focus, "ingressPerSec", "ingress_per_sec");
  if (ingress == null || ingress <= 0) {
    errors.push(`focus case ${focusCaseId} ingressPerSec must be > 0`);
  }
  for (const c of cases) {
    if (typeof c?.passed !== "boolean") {
      errors.push(`case ${c?.id}: passed must be true or false`);
    }
    for (const k of LOSS_FIELDS) {
      if (!isCount(c?.[k])) {
        errors.push(`case ${c?.id}: ${k} must be a non-negative integer, got ${JSON.stringify(c?.[k])}`);
      }
    }
  }
  return errors;
}

const TAIL_FIELDS = {
  150: {
    total: ["validSamples", "valid_samples"],
    late: ["over150us", "over_150us"],
    flag: ["p99Le150usExact", "p99_le_150us_exact"],
    worstTotal: ["worstReaderValidSamples150us", "worst_reader_valid_samples_150us"],
    worstLate: ["worstReaderOver150us", "worst_reader_over_150us"],
    worstFlag: ["worstReaderP99Le150usExact", "worst_reader_p99_le_150us_exact"],
  },
  400: {
    total: ["validSamples", "valid_samples"],
    late: ["over400us", "over_400us"],
    flag: ["p99Le400usExact", "p99_le_400us_exact"],
    worstTotal: ["worstReaderValidSamples", "worst_reader_valid_samples"],
    worstLate: ["worstReaderOver400us", "worst_reader_over_400us"],
    worstFlag: ["worstReaderP99Le400usExact", "worst_reader_p99_le_400us_exact"],
  },
};

function tailSide(op, totalKeys, lateKeys, flagKeys, who) {
  const total = field(op, ...totalKeys);
  const late = field(op, ...lateKeys);
  const flag = field(op, ...flagKeys);
  if (total !== undefined || late !== undefined) {
    const holds = exactTailHolds(total, late);
    if (holds == null) {
      return { verdict: "INVALID", source: "counts", total, late, reason: `${who} tail counts cannot support a decision (late ${JSON.stringify(late)} of ${JSON.stringify(total)})` };
    }
    const out = { verdict: holds ? "PASS" : "FAIL", source: "counts", total, late };
    if (typeof flag === "boolean" && flag !== holds) out.note = `${who} bench flag says ${flag}; the exact count decides`;
    return out;
  }
  if (typeof flag === "boolean") return { verdict: flag ? "PASS" : "FAIL", source: "flag" };
  return { verdict: "INVALID", source: "missing", reason: `${who} evidence missing` };
}

/** Threshold-specific tail evidence from one operating point. */
export function tailEvidence(op, thresholdUs) {
  assertSupportedThreshold(thresholdUs);
  const f = TAIL_FIELDS[thresholdUs];
  if (!op || typeof op !== "object") {
    return { thresholdUs, verdict: "INVALID", reasons: ["operating point missing"] };
  }
  const pooled = tailSide(op, f.total, f.late, f.flag, `pooled ${thresholdUs} µs`);
  const worst = tailSide(op, f.worstTotal, f.worstLate, f.worstFlag, `worst-reader ${thresholdUs} µs`);
  const sides = [pooled, worst];
  const verdict = sides.some((s) => s.verdict === "INVALID")
    ? "INVALID"
    : sides.some((s) => s.verdict === "FAIL")
      ? "FAIL"
      : "PASS";
  const reasons = sides.flatMap((s) => [s.reason, s.note].filter(Boolean));
  return { thresholdUs, verdict, pooled, worst, reasons };
}

function loadEvidence(op) {
  if (!op || typeof op !== "object") return { verdict: "INVALID", reasons: ["operating point missing"] };
  const reasons = [];
  let verdict = "PASS";
  const healthy = field(op, "steadyStateHealthy", "steady_state_healthy");
  if (typeof healthy !== "boolean") {
    verdict = "INVALID";
    reasons.push("steadyStateHealthy missing");
  } else if (!healthy) {
    verdict = "FAIL";
    reasons.push("operating point not steady-state healthy");
  }
  const debt = field(op, "drainDebt", "drain_debt");
  if (debt !== undefined && (!isCount(debt) || debt > 0)) {
    if (verdict === "PASS") verdict = "FAIL";
    reasons.push(`drain debt ${JSON.stringify(debt)}`);
  }
  const offered = Number(field(op, "offeredRate", "offered_rate"));
  const achieved = Number(field(op, "achievedIngressRate", "achieved_in"));
  if (Number.isFinite(offered) && offered > 0 && Number.isFinite(achieved) && achieved < 0.95 * offered) {
    if (verdict === "PASS") verdict = "FAIL";
    reasons.push(`achieved ${achieved.toFixed(0)}/s is below 95% of offered ${offered}/s`);
  }
  return { verdict, reasons };
}

/** Headline metrics from one stress-bench JSON report (call after validateStressReport). */
export function extractMetrics(report, focusCaseId = "ramp.volatile.1sub") {
  const focus = (report.cases ?? []).find((c) => c.id === focusCaseId);
  const op = focus?.details?.operatingPoint ?? null;
  const p99Ms = latencyMs(focus);
  const p99Us = p99Ms != null ? p99Ms * 1000 : null;
  const healthy5ms = numField(focus?.details, "healthy5ms", "healthy_5ms");
  const p99Le400 = field(op, "p99Le400usExact", "p99_le_400us_exact") ?? null;
  const worstReaderP99Le400 = field(op, "worstReaderP99Le400usExact", "worst_reader_p99_le_400us_exact") ?? null;
  const tail = {};
  for (const us of SUPPORTED_THRESHOLDS_US) tail[us] = tailEvidence(op, us);
  const load = loadEvidence(op);
  const mismatched = field(op, "mismatched");
  const brokerRejected = field(op, "broker_rejected", "brokerRejected");
  return {
    focusCaseId,
    p99Ms,
    p99Us,
    samples: focus?.latency?.n ?? null,
    ingressPerSec: numField(focus, "ingressPerSec", "ingress_per_sec"),
    egressPerSec: numField(focus, "egressPerSec", "egress_per_sec"),
    healthy5msMsgPerSec: healthy5ms,
    p99Le400usExact: p99Le400,
    worstReaderP99Le400usExact: worstReaderP99Le400,
    tail,
    load,
    operatingPointLoss: {
      mismatched: mismatched === undefined ? null : mismatched,
      brokerRejected: brokerRejected === undefined ? null : brokerRejected,
    },
    // Round qualifies at 400 µs: exact pooled and worst-reader tail plus a healthy load point.
    thresholdPass: tail[400].verdict === "PASS" && load.verdict === "PASS",
    correctness: correctnessTotals(report),
  };
}

/** Four independent verdicts for one round at the requested threshold. */
export function evaluateRound(metrics, thresholdUs) {
  assertSupportedThreshold(thresholdUs);
  if (!metrics) {
    return { validity: "INVALID", correctness: "INVALID", load: "INVALID", latency: "INVALID", reasons: ["no valid stress report"] };
  }
  const reasons = [];
  const c = metrics.correctness;
  let correctness = "PASS";
  if (!c || c.complete === false) {
    correctness = "INVALID";
    reasons.push(`correctness counters missing: ${(c?.invalidFields ?? []).join(", ") || "all"}`);
  }
  const extraLoss = [metrics.operatingPointLoss?.mismatched, metrics.operatingPointLoss?.brokerRejected];
  if (c && (c.lossEvents > 0 || c.failedCases > 0 || extraLoss.some((v) => typeof v === "number" && v > 0))) {
    correctness = "FAIL";
    reasons.push(`loss events ${c.lossEvents}, failed cases ${c.failedCases}`);
  }
  const load = metrics.load?.verdict ?? "INVALID";
  reasons.push(...(metrics.load?.reasons ?? []));
  const tail = metrics.tail?.[thresholdUs];
  const latency = tail?.verdict ?? "INVALID";
  reasons.push(...(tail?.reasons ?? [`no ${thresholdUs} µs evidence`]));
  const validity = correctness === "INVALID" || load === "INVALID" || latency === "INVALID" ? "INVALID" : "VALID";
  return { validity, correctness, load, latency, reasons };
}

function combine(values) {
  if (values.length === 0) return "INVALID";
  if (values.includes("FAIL")) return "FAIL";
  if (values.includes("INVALID")) return "INVALID";
  return "PASS";
}

/** Overall classification: a correctness failure wins, then missing or invalid evidence, then a capacity or latency miss. */
export function overallVerdict({ validity, correctness, load, latency }) {
  if (correctness === "FAIL") return "CORRECTNESS_FAIL";
  if (validity !== "VALID" || [correctness, load, latency].includes("INVALID")) return "INVALID";
  if (load === "FAIL" || latency === "FAIL") return "CAPACITY_FAIL";
  return "PASS";
}

export function aggregatePairedRounds(roundRows, latencyThresholdUs) {
  assertSupportedThreshold(latencyThresholdUs);
  const byVariant = { A: [], B: [] };
  const evaluated = { A: [], B: [] };
  const correctness = [];
  const reasons = [];
  let validity = "VALID";
  const perRound = new Map();
  for (const row of roundRows) {
    if (row.variant !== "A" && row.variant !== "B") {
      validity = "INVALID";
      reasons.push(`unknown arm ${JSON.stringify(row.variant)}`);
      continue;
    }
    const ev = evaluateRound(row.metrics, latencyThresholdUs);
    evaluated[row.variant].push(ev);
    if (row.round != null) {
      const seen = perRound.get(row.round) ?? [];
      seen.push(row.variant);
      perRound.set(row.round, seen);
    }
    if (!row.metrics) {
      validity = "INVALID";
      reasons.push(`round ${row.round ?? "?"} arm ${row.variant} has no valid report`);
      continue;
    }
    byVariant[row.variant].push(row.metrics);
    correctness.push(row.metrics.correctness);
  }
  if (evaluated.A.length === 0 || evaluated.B.length === 0 || evaluated.A.length !== evaluated.B.length) {
    validity = "INVALID";
    reasons.push(`unpaired arms: ${evaluated.A.length} A vs ${evaluated.B.length} B`);
  }
  for (const [round, arms] of perRound) {
    if (arms.length !== 2 || !arms.includes("A") || !arms.includes("B")) {
      validity = "INVALID";
      reasons.push(`round ${round} arms ${arms.join(",")}`);
    }
  }
  const numericKeys = [
    ["p99Ms", "p99Ms"],
    ["p99Us", "p99Us"],
    ["ingressPerSec", "ingressPerSec"],
    ["egressPerSec", "egressPerSec"],
    ["healthy5msMsgPerSec", "healthy5msMsgPerSec"],
  ];
  const metrics = {};
  for (const [outKey, key] of numericKeys) {
    const sumA = summarizeNumeric(byVariant.A.map((m) => m[key]));
    const sumB = summarizeNumeric(byVariant.B.map((m) => m[key]));
    metrics[outKey] = { A: sumA, B: sumB, delta: deltaBvsA(sumA, sumB) };
  }
  const labelFor = (arm) => {
    const rows = evaluated[arm];
    const pass = rows.filter((e) => e.latency === "PASS").length;
    const unscored = rows.filter((e) => e.latency === "INVALID").length;
    return exceedanceLabel(pass, rows.length, latencyThresholdUs, unscored);
  };
  const withinThreshold = { A: labelFor("A"), B: labelFor("B") };
  const all = [...evaluated.A, ...evaluated.B];
  let correctnessVerdict = combine(all.map((e) => e.correctness));
  if (correctnessVerdict === "PASS" && validity === "INVALID") correctnessVerdict = "INVALID";
  const loadVerdict = combine(all.map((e) => e.load));
  // Latency is decided on the candidate arm (B); the control arm's count is reported beside it.
  const latencyVerdict = combine(evaluated.B.map((e) => e.latency));
  for (const e of all) reasons.push(...e.reasons);
  const verdicts = {
    validity,
    correctness: correctnessVerdict,
    load: loadVerdict,
    latency: latencyVerdict,
  };
  verdicts.overall = overallVerdict(verdicts);
  return {
    metrics,
    exceedance: {
      latencyThresholdUs,
      withinThreshold,
      // Legacy key name. It holds the count at the configured threshold, not at 400 µs.
      p99Le400usExact: withinThreshold,
    },
    verdicts,
    verdictReasons: [...new Set(reasons)],
    correctnessGatePassed: correctnessVerdict === "PASS" && correctnessGatePassed(correctness),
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
    `Exact p99 ≤ ${ex.latencyThresholdUs} µs (pooled and worst reader, 100 × late ≤ samples): ${variantLabels.A} ${ex.withinThreshold.A}, ${variantLabels.B} ${ex.withinThreshold.B}.`,
  );
  const v = aggregate.verdicts;
  if (v) {
    parts.push(
      `Verdict **${v.overall}** (validity ${v.validity}, correctness ${v.correctness}, load ${v.load}, latency ${v.latency}).`,
    );
  }
  if (!aggregate.correctnessGatePassed) {
    parts.push("Correctness gate **failed** (loss, failed cases or missing counters in at least one round).");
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
  lines.push(
    `- Exact p99 ≤ ${report.latencyThresholdUs} µs, pooled and worst reader (100 × late ≤ samples): A ${report.aggregate.exceedance.withinThreshold.A}, B ${report.aggregate.exceedance.withinThreshold.B}`,
  );
  const v = report.verdicts ?? report.aggregate.verdicts;
  lines.push("");
  lines.push("### Verdicts");
  lines.push("");
  lines.push("| Validity | Correctness | Load | Latency (B) | Overall |");
  lines.push("|---|---|---|---|---|");
  lines.push(`| ${v.validity} | ${v.correctness} | ${v.load} | ${v.latency} | **${v.overall}** |`);
  for (const reason of (report.aggregate.verdictReasons ?? []).slice(0, 20)) {
    lines.push(`- ${reason}`);
  }
  lines.push("");
  lines.push("### Practical summary");
  lines.push("");
  lines.push(report.practicalSummary);
  lines.push("");
  lines.push("### Rounds");
  lines.push("");
  lines.push(`| Round | Order | Variant | Focus p99 (ms) | Within ${report.latencyThresholdUs} µs | Loss events |`);
  lines.push("|---:|---|---|---:|---|---:|");
  for (const r of report.roundResults) {
    const m = r.metrics;
    const tailVerdict = m?.tail?.[report.latencyThresholdUs]?.verdict;
    const exact =
      tailVerdict === "PASS" ? "yes" : tailVerdict === "FAIL" ? "no" : tailVerdict ? "no evidence" : "—";
    lines.push(
      `| ${r.round} | ${r.order.join("→")} | ${r.variant} (${r.label}) | ${m ? fmtNum(m.p99Ms) : "—"} | ${exact} | ${m?.correctness?.lossEvents ?? "—"} |`,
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
  validationGatePassed = true,
}) {
  const aggregate = aggregatePairedRounds(roundResults, latencyThresholdUs);
  const verdicts = { ...aggregate.verdicts };
  if (!validationGatePassed) verdicts.validity = "INVALID";
  verdicts.overall = overallVerdict(verdicts);
  aggregate.verdicts = verdicts;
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
    verdicts,
    practicalSummary: practical,
    validationGatePassed,
    passed: verdicts.overall === "PASS",
  };
}

export function mockStressReport({ label, variant, round }) {
  const jitter = ((round * 17 + (variant === "B" ? 3 : 0)) % 11) * 0.002;
  const p99Ms = (variant === "B" ? 0.31 : 0.34) + jitter;
  const n = 10_000;
  // Mock counts stay consistent with the p99: nothing above 400 µs, most samples above 150 µs.
  const over400 = p99Ms <= 0.4 ? 0 : n;
  const over150 = 6_000;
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
        latency: { n, p99Ms, maxMs: p99Ms * 1.2 },
        details: {
          healthy5ms: 48_000,
          operatingPoint: {
            offered: "50000",
            steadyStateHealthy: true,
            drainDebt: 0,
            validSamples: n,
            over150us: over150,
            p99Le150usExact: false,
            worstReaderValidSamples150us: n,
            worstReaderOver150us: over150,
            worstReaderP99Le150usExact: false,
            over400us: over400,
            p99Le400usExact: over400 === 0,
            worstReaderValidSamples: n,
            worstReaderOver400us: over400,
            worstReaderP99Le400usExact: over400 === 0,
            latency: { n, p99Ms, maxMs: p99Ms * 1.2 },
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
  args.push(...(extraArgs ?? []));
  rmSync(jsonOut, { force: true });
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
  try {
    await accessFile(jsonOut, constants.F_OK);
  } catch {
    throw new Error(
      `volts_stress_bench exited 0 but did not write JSON at ${jsonOut} (${label})`,
    );
  }
  const text = await readFile(jsonOut, "utf8");
  return JSON.parse(text);
}


const DEFAULT_FROZEN_THRESHOLDS = fileURLToPath(
  new URL("../docs/desk-performance/frozen-thresholds.json", import.meta.url),
);

/** Rescore one raw stress report at a supported threshold. */
export function rescoreStressReport(doc, latencyThresholdUs = 400, focusCaseId = "ramp.volatile.1sub") {
  assertSupportedThreshold(latencyThresholdUs);
  const part = "exact p99 <= " + latencyThresholdUs + " us";
  const errors = validateStressReport(doc, focusCaseId);
  if (errors.length) {
    return { thresholdId: "stress-tail", part, verdict: "INVALID", measured: "", reason: errors.join("; ") };
  }
  const ev = evaluateRound(extractMetrics(doc, focusCaseId), latencyThresholdUs);
  const verdict = overallVerdict(ev);
  return {
    thresholdId: "stress-tail",
    part,
    verdict,
    measured: "validity " + ev.validity + ", correctness " + ev.correctness + ", load " + ev.load + ", latency " + ev.latency,
    reason: ev.reasons.join("; "),
  };
}

/** Rescore a saved paired report from its raw round JSON, or from stored counts when the raw file is gone. */
export async function rescorePairedReport(doc, baseDir = process.cwd()) {
  const us = doc.latencyThresholdUs;
  const part = "paired p99 <= " + us + " us";
  try {
    assertSupportedThreshold(us);
  } catch (err) {
    return { thresholdId: "paired-tail", part, verdict: "UNSUPPORTED", measured: "", reason: err.message };
  }
  const focus = doc.focusCaseId ?? "ramp.volatile.1sub";
  const roundResults = [];
  let validationGatePassed = true;
  for (const row of doc.roundResults ?? []) {
    let metrics = null;
    let validationErrors = [];
    let raw = null;
    if (row.jsonPath) {
      try {
        raw = JSON.parse(await readFile(resolve(baseDir, row.jsonPath), "utf8"));
      } catch {
        raw = null;
      }
    }
    if (raw) {
      validationErrors = validateStressReport(raw, focus);
      if (validationErrors.length === 0) metrics = extractMetrics(raw, focus);
    } else if (row.metrics?.tail && row.metrics?.load) {
      metrics = row.metrics;
    } else {
      validationErrors = ["round " + row.round + " arm " + row.variant + ": raw JSON not found and the saved row has no exact tail counts"];
    }
    if (validationErrors.length) validationGatePassed = false;
    roundResults.push({ ...row, metrics, validationErrors });
  }
  const fin = buildFinalReport({
    rounds: doc.rounds,
    latencyThresholdUs: us,
    variants: doc.variants ?? { A: { label: "A" }, B: { label: "B" } },
    focusCaseId: focus,
    roundResults,
    dryRun: doc.dryRun,
    validationGatePassed,
  });
  const v = fin.verdicts;
  const stored = doc.passed === true ? "saved report said passed" : doc.passed === false ? "saved report said failed" : "";
  const reasons = [stored, ...roundResults.flatMap((r) => r.validationErrors), ...fin.aggregate.verdictReasons].filter(Boolean);
  return {
    thresholdId: "paired-tail",
    part,
    verdict: v.overall,
    measured: "A " + fin.aggregate.exceedance.withinThreshold.A + ", B " + fin.aggregate.exceedance.withinThreshold.B + "; validity " + v.validity + ", correctness " + v.correctness + ", load " + v.load + ", latency " + v.latency,
    reason: [...new Set(reasons)].slice(0, 6).join("; "),
  };
}

export async function runRescore({ files, thresholdsPath = DEFAULT_FROZEN_THRESHOLDS, latencyThresholdUs = 400 }) {
  assert(files.length > 0, "--rescore needs at least one result JSON file");
  const frozen = await loadFrozenThresholds(thresholdsPath);
  const results = [];
  for (const file of files) {
    results.push(
      await rescoreFile(file, frozen, {
        scoreStress: rescoreStressReport,
        scorePaired: rescorePairedReport,
        latencyThresholdUs,
      }),
    );
  }
  return results;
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
  --latency-threshold-us <n>  Tail gate in µs: 150 or 400 (exact counts exist only there). Default 400.
  --focus-case <id>         Case id for headline metrics. Default ramp.volatile.1sub.
  --out-json <path>         Write machine-readable JSON report.
  --out-md <path>           Write Markdown report (also printed to stdout).
  --work-dir <path>         Temp JSON and data root parent.
  --dry-run                 Mock stress-bench JSON (no subprocess).
  --rescore <file...>       Re-derive verdicts from saved result JSON without running anything.
                            Accepts stress-bench, paired-bench and Desk Performance evidence JSON.
  --thresholds <path>       Frozen threshold file for --rescore.
                            Default docs/desk-performance/frozen-thresholds.json.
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
    rescore: false,
    thresholdsPath: null,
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
    if (a === "--rescore") {
      opts.rescore = true;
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
      case "--rounds": {
        const raw = need(a);
        const n = Number(raw);
        assert(Number.isInteger(n) && n >= 1, "--rounds must be a positive integer");
        opts.rounds = n;
        break;
      }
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
      case "--thresholds":
        opts.thresholdsPath = need(a);
        break;
      case "--work-dir":
        opts.workDir = need(a);
        break;
      default:
        opts.extraArgs.push(a);
        break;
    }
  }
  assertSupportedThreshold(opts.latencyThresholdUs);
  return opts;
}

/** Resolve filesystem paths before spawning with a different cwd. */
export function resolveCliPaths(opts, cwd = process.cwd()) {
  const abs = (p) => (p == null ? null : resolve(cwd, p));
  return {
    ...opts,
    bench: abs(opts.bench),
    aBroker: abs(opts.aBroker),
    bBroker: abs(opts.bBroker),
    workDir: opts.workDir ? abs(opts.workDir) : null,
    outJson: abs(opts.outJson),
    outMd: abs(opts.outMd),
    thresholdsPath: abs(opts.thresholdsPath),
  };
}

async function main() {
  const opts = resolveCliPaths(parseArgs(process.argv.slice(2)));
  if (opts.help) {
    printHelp();
    return;
  }
  if (opts.rescore) {
    const results = await runRescore({
      files: opts.extraArgs,
      thresholdsPath: opts.thresholdsPath ?? undefined,
      latencyThresholdUs: opts.latencyThresholdUs,
    });
    if (opts.outJson) await writeFile(opts.outJson, JSON.stringify({ rescoredWith: opts.thresholdsPath ?? "docs/desk-performance/frozen-thresholds.json", results }, null, 2));
    console.log(renderRescoreMarkdown(results));
    if (results.some((r) => r.rows.some((row) => row.verdict === "UNSUPPORTED"))) {
      console.error("paired-bench: at least one gate has no scorer for its frozen threshold text");
      process.exitCode = 1;
    }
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
  let validationGatePassed = true;

  for (let r = 0; r < opts.rounds; r += 1) {
    const order = alternatingOrder(r);
    for (const variant of order) {
      const v = variants[variant];
      const label = `${v.label}-r${r + 1}`;
      const jsonOut = join(workDir, `${variant.toLowerCase()}-round-${r + 1}.json`);
      let stress;
      let validationErrors = [];
      if (opts.dryRun) {
        stress = mockStressReport({ label, variant, round: r });
        rmSync(jsonOut, { force: true });
        await writeFile(jsonOut, JSON.stringify(stress, null, 2));
      } else {
        try {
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
        } catch (err) {
          validationGatePassed = false;
          validationErrors = [String(err.message ?? err)];
          roundResults.push({
            round: r + 1,
            order,
            variant,
            label: v.label,
            stressLabel: label,
            jsonPath: jsonOut,
            metrics: null,
            validationErrors,
          });
          continue;
        }
      }
      validationErrors = validateStressReport(stress, opts.focusCaseId);
      if (validationErrors.length > 0) {
        validationGatePassed = false;
      }
      const metrics =
        validationErrors.length === 0
          ? extractMetrics(stress, opts.focusCaseId)
          : null;
      roundResults.push({
        round: r + 1,
        order,
        variant,
        label: v.label,
        stressLabel: label,
        jsonPath: jsonOut,
        metrics,
        validationErrors,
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
    validationGatePassed,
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
    if (!finalReport.validationGatePassed) {
      console.error("paired-bench: stress report validation failed");
    }
    if (!finalReport.aggregate.correctnessGatePassed) {
      console.error("paired-bench: correctness gate failed");
    }
    console.error(`paired-bench: verdict ${finalReport.verdicts.overall}`);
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
