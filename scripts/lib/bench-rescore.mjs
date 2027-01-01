/**
 * Re-derive Desk Performance and paired-benchmark verdicts from raw result JSON,
 * without rerunning anything. Used by `node scripts/paired-bench.mjs --rescore`.
 *
 * Each gate names the frozen threshold it implements and the exact frozen text it
 * was written against. If the frozen file says anything else the gate is reported
 * UNSUPPORTED instead of guessing. Verdicts follow the benchmark protocol:
 * PASS, FAIL (a capacity, latency or benefit miss), CORRECTNESS_FAIL, INVALID
 * (missing or unusable evidence) and UNSUPPORTED (no scorer for this threshold text).
 */
import { readFile } from "node:fs/promises";
import { dirname, resolve } from "node:path";

const median = (xs) => {
  const s = [...xs].sort((a, b) => a - b);
  if (s.length === 0) return null;
  const mid = Math.floor(s.length / 2);
  return s.length % 2 ? s[mid] : (s[mid - 1] + s[mid]) / 2;
};
const finite = (v) => typeof v === "number" && Number.isFinite(v);
const pct = (v) => (v * 100).toFixed(1) + "%";
const ms = (v) => v.toFixed(3) + " ms";

/** Threshold text each scorer was written against (docs/desk-performance/frozen-thresholds.json). */
export const SCORED_THRESHOLDS = Object.freeze({
  "A-benefit": ">=15% more sustainable correctly acknowledged writes/s at the same latency ceiling, or >=20% less broker CPU per million writes at a fixed fully driven rate",
  "A-guardrail": "p99 ACK <=1.05x control at fixed matched load; per-topic FIFO, strict fallback and serial default unchanged",
  "B-benefit": ">=75% lower p99 commit-to-worker-start on sparse DX streams; no polling-dependent residual backlog",
  "B-guardrail": "no missed last write, busy spin or interior transaction cut; p99 regression <=5% on protected mixed streams",
  "C-benefit": ">=90% fewer market application messages and >=50% fewer projected row constructions vs fully driven exact streams",
  "C-guardrail": "exact protected trace; <=500 ms model freshness; zero partial windows",
  "D-benefit": ">=80% fewer predicate evaluations and >=20% lower broker CPU at identical output semantics",
  "D-guardrail": "no private result divergence; unique-plan workload within 5% CPU and p99, or sharing disabled for that class",
  "changed-row-display-p99": "<=500 ms",
  "rate-gate": "generator >=95% of requested rate; exact total ACK count per lane",
  "broker-memory-cap": "3072 MiB",
});

export async function loadFrozenThresholds(path) {
  const doc = JSON.parse(await readFile(path, "utf8"));
  if (doc.frozen !== true || !Array.isArray(doc.thresholds)) {
    throw new Error(path + " is not a frozen threshold file");
  }
  return new Map(doc.thresholds.map((t) => [t.id, t.value]));
}

function gate(frozen, thresholdId, part, fn) {
  const expected = SCORED_THRESHOLDS[thresholdId];
  const actual = frozen.get(thresholdId);
  if (expected === undefined || actual !== expected) {
    return {
      thresholdId,
      part,
      verdict: "UNSUPPORTED",
      measured: "",
      reason: actual === undefined ? "threshold not in frozen file" : "frozen text differs from the scored text",
    };
  }
  try {
    const out = fn();
    return { thresholdId, part, ...out };
  } catch (err) {
    return { thresholdId, part, verdict: "INVALID", measured: "", reason: String(err.message ?? err) };
  }
}

function need(cond, msg) {
  if (!cond) throw new Error(msg);
}

// Track B paired rounds: control and candidate sparse/mixed latency plus backlog drain.
function scoreTrackBPair(doc, frozen) {
  const rounds = doc.rounds;
  const arms = (r, arm) => r[arm];
  const check = () => {
    need(Array.isArray(rounds) && rounds.length > 0, "no rounds");
    rounds.forEach((r, i) => {
      for (const arm of ["control", "candidate"]) {
        const a = arms(r, arm);
        need(a && a.sparse && a.mixed && a.backlog, "round " + (i + 1) + " " + arm + " incomplete");
        for (const k of ["sparse", "mixed"]) {
          need(Number.isInteger(a[k].n) && a[k].n > 0 && finite(a[k].p99Ms) && a[k].p99Ms >= 0, "round " + (i + 1) + " " + arm + " " + k + " samples");
          need(Number.isInteger(a[k].missed) && a[k].missed >= 0, "round " + (i + 1) + " " + arm + " " + k + " missed counter");
        }
      }
      need(Array.isArray(r.order) && r.order.length === 2 && r.order.includes("control") && r.order.includes("candidate"), "round " + (i + 1) + " order");
    });
  };
  const tailNote = () => {
    const n = Math.min(...rounds.flatMap((r) => [r.control.sparse.n, r.candidate.sparse.n]));
    return n < 10000 ? " Descriptive tail: " + n + " samples per arm per round, fewer than 100 above p99." : "";
  };
  const sparseCtrl = () => median(rounds.map((r) => r.control.sparse.p99Ms));
  const sparseCand = () => median(rounds.map((r) => r.candidate.sparse.p99Ms));
  return [
    gate(frozen, "B-benefit", "sparse p99 reduction >=75%", () => {
      check();
      const c = sparseCtrl();
      const b = sparseCand();
      const red = 1 - b / c;
      if (finite(doc.sparseReduction)) need(Math.abs(doc.sparseReduction - red) < 1e-9, "stored sparseReduction disagrees with the rounds");
      return { verdict: red >= 0.75 ? "PASS" : "FAIL", measured: "control median p99 " + ms(c) + ", candidate " + ms(b) + ", " + pct(red) + " lower." + tailNote() };
    }),
    gate(frozen, "B-benefit", "no residual backlog", () => {
      check();
      const ok = rounds.every((r) => r.candidate.backlog.complete === true && r.candidate.backlog.seen === r.candidate.backlog.rows && r.candidate.backlog.rows > 0);
      const seen = rounds.map((r) => r.candidate.backlog.seen + "/" + r.candidate.backlog.rows).join(", ");
      return { verdict: ok ? "PASS" : "FAIL", measured: "candidate drain " + seen };
    }),
    gate(frozen, "B-guardrail", "no missed last write", () => {
      check();
      const missed = rounds.reduce((s, r) => s + r.candidate.sparse.missed + r.candidate.mixed.missed, 0);
      return { verdict: missed === 0 ? "PASS" : "CORRECTNESS_FAIL", measured: missed + " candidate misses" };
    }),
    gate(frozen, "B-guardrail", "mixed p99 <=1.05x control", () => {
      check();
      const c = median(rounds.map((r) => r.control.mixed.p99Ms));
      const b = median(rounds.map((r) => r.candidate.mixed.p99Ms));
      const ratio = b / c;
      if (finite(doc.mixedP99Ratio)) need(Math.abs(doc.mixedP99Ratio - ratio) < 1e-9, "stored mixedP99Ratio disagrees with the rounds");
      return { verdict: ratio <= 1.05 ? "PASS" : "FAIL", measured: "ratio " + ratio.toFixed(3) + " (" + ms(b) + " vs " + ms(c) + ")." + tailNote() };
    }),
    gate(frozen, "B-guardrail", "busy spin and interior transaction cut", () => ({
      verdict: "INVALID",
      measured: "",
      reason: "not in this JSON; covered by tests, not by this result file",
    })),
  ];
}

// Desk load report from scripts/dx_desk_load.py.
function scoreDeskLoad(doc, frozen) {
  const cfg = doc.configuration ?? {};
  const mc = doc.mixedCounts ?? {};
  const rows = [];
  rows.push(
    gate(frozen, "changed-row-display-p99", "display p99 <=500 ms", () => {
      need(doc.status === "reconciled", "run status " + JSON.stringify(doc.status) + ", not reconciled");
      const d = doc.display ?? {};
      need(Number.isInteger(d.samples) && d.samples > 0 && finite(d.p99Ms), "no display samples");
      const note = d.samples < 10000 ? " (descriptive tail)" : "";
      return { verdict: d.p99Ms <= 500 ? "PASS" : "FAIL", measured: "p99 " + ms(d.p99Ms) + " over " + d.samples + " samples" + note };
    }),
  );
  rows.push(
    gate(frozen, "rate-gate", "generator >=95% and exact ACKs", () => {
      need(Number.isInteger(cfg.protected) && Number.isInteger(cfg.market) && Number.isInteger(cfg.seconds), "configuration incomplete");
      const lanes = [
        ["fills", mc.fillsIngress, cfg.protected, mc.fillsAck, mc.fillsSent],
        ["quotes", mc.quotesIngress, cfg.market, mc.quotesAck, mc.quotesSent],
      ];
      const parts = [];
      const missing = [];
      let miss = false;
      for (const [lane, ingress, requested, ack, sent] of lanes) {
        if (!finite(ingress)) {
          missing.push(lane + " ingress");
        } else {
          parts.push(lane + " " + ingress + "/s of " + requested);
          if (ingress < 0.95 * requested) miss = true;
        }
        if (Number.isInteger(ack) && Number.isInteger(sent)) {
          parts.push(lane + " ACK " + ack + "/" + sent);
          if (ack !== sent) miss = true;
        } else {
          missing.push(lane + " ACK count");
        }
      }
      const measured = parts.join(", ");
      if (miss) return { verdict: "FAIL", measured, reason: missing.length ? "also missing: " + missing.join(", ") : undefined };
      if (missing.length) return { verdict: "INVALID", measured, reason: "missing: " + missing.join(", ") };
      return { verdict: "PASS", measured };
    }),
  );
  rows.push(
    gate(frozen, "broker-memory-cap", "peak broker memory <=3072 MiB", () => {
      need(Number.isInteger(doc.peakBrokerKiB) && doc.peakBrokerKiB > 0, "peakBrokerKiB missing");
      const mib = doc.peakBrokerKiB / 1024;
      return { verdict: mib <= 3072 ? "PASS" : "FAIL", measured: mib.toFixed(0) + " MiB" };
    }),
  );
  return rows;
}

// A fixed-work run can prove CPU savings and matched latency. It cannot
// establish sustainable capacity. Keep legacy closed-loop evidence separate.
export function scorePacedTrackA(doc, frozen) {
  const valid = () => {
    need(["volatile", "journal"].includes(doc.mode), "strict fallback receives no optimization credit");
    need(doc.binary_sha256 && doc.revision && doc.host, "missing run identity");
    need(doc.noise?.length >= 2 && doc.pairs.length === doc.rounds && doc.rounds >= 5, "need A/A then five or more complete pairs");
    const perLane = doc.rate * doc.seconds / doc.publishers;
    need(Number.isInteger(perLane) && perLane > 0, "invalid work count");
    for (const phase of ["noise", "pairs"]) {
      for (const [i, row] of doc[phase].entries()) {
        const label = phase + " " + (i + 1);
        const order = i % 2 ? "candidate,control" : "control,candidate";
        need(row.order?.join(",") === order, label + " arm order");
        for (const name of ["control", "candidate"]) {
          const a = row[name];
          const enabled = phase === "pairs" && name === "candidate";
          const key = label + " " + name;
          need(a?.enabled === enabled && !a.error && a.offered_per_s === doc.rate, key + " unmatched or failed arm");
          need(a.lanes?.length === doc.publishers && a.acks === perLane * doc.publishers, key + " total ACK count");
          need(finite(a.elapsed_s) && a.elapsed_s >= doc.seconds && a.acks >= .95 * doc.rate * a.elapsed_s, key + " excessive drain");
          need(a.gather?.readyItems === (enabled ? a.acks + a.warmup : 0), key + " inactive or unexpected staging");
          need(a.rss_bytes > 0 && a.rss_bytes <= 3072 * 1024 ** 2, key + " RSS");
          for (const l of a.lanes) {
            need(l.acks === perLane && l.sent_in_window >= .95 * perLane && l.sent_in_window <= perLane &&
              l.in_window >= .95 * perLane && l.in_window <= l.sent_in_window, key + " underdrive or ACK debt");
            const receipts = doc.mode === "volatile" ? l.levels.APPLIED : (l.levels.WRITTEN ?? 0) + (l.levels.DURABLE ?? 0);
            need(receipts === perLane, key + " receipt level");
            need(finite(l.p99_ms) && l.p99_ms > 0, key + " missing latency");
          }
        }
      }
    }
  };
  const compare = (metric, ceiling, unit) => {
    valid();
    const ratio = (r) => metric(r.candidate) / metric(r.control);
    const control = median(doc.pairs.map((r) => metric(r.control)));
    const candidate = median(doc.pairs.map((r) => metric(r.candidate)));
    const ratios = (rows) => rows.map((r) => ratio(r).toFixed(3)).join(", ");
    const adverse = doc.pairs.flatMap((r, i) => ratio(r) > ceiling ? [i + 1] : []);
    return {
      verdict: candidate / control <= ceiling ? "PASS" : "FAIL",
      measured: "control " + control.toFixed(3) + ", candidate " + candidate.toFixed(3) + " " + unit +
        ", ratio " + (candidate / control).toFixed(4) + " (" + pct(candidate / control - 1) + ")",
      reason: "A/A ratios " + ratios(doc.noise) + ". Paired ratios " + ratios(doc.pairs) +
        (adverse.length ? ". Outside gate in rounds " + adverse.join(", ") : "") +
        (doc.rounds < 10 && unit === "ms" ? ". Small-n p99 is descriptive" : ""),
    };
  };
  return [
    gate(frozen, "A-benefit", ">=15% more ACK writes/s", () => ({
      verdict: "INVALID", measured: "", reason: "fixed offered rate, no capacity sweep",
    })),
    gate(frozen, "A-benefit", ">=20% less CPU per million writes", () => compare((a) => {
      need(finite(a.cpu_s) && a.cpu_s > 0, "missing broker CPU");
      return a.cpu_s * 1e6 / a.acks;
    }, .8, "CPU s/M")),
    gate(frozen, "A-guardrail", "p99 ACK <=1.05x control at matched load", () =>
      compare((a) => Math.max(...a.lanes.map((l) => l.p99_ms)), 1.05, "ms")),
  ];
}

// Track A paired ACK-rate runs.
function scoreTrackAPair(doc, frozen) {
  const pairs = doc.pairs;
  const check = () => {
    need(Array.isArray(pairs) && pairs.length > 0, "no pairs");
    for (const [i, p] of pairs.entries()) {
      for (const arm of ["control", "candidate"]) {
        const a = p[arm];
        need(a && Number.isInteger(a.acks) && a.acks > 0 && finite(a.elapsed_s) && a.elapsed_s > 0 && finite(a.p99_ms), "pair " + (i + 1) + " " + arm + " incomplete");
      }
      need(p.control.enabled === false && p.candidate.enabled === true, "pair " + (i + 1) + " arm switch mismatch");
    }
  };
  const rate = (a) => a.acks / a.elapsed_s;
  return [
    gate(frozen, "A-benefit", ">=15% more ACK writes/s", () => {
      check();
      const c = median(pairs.map((p) => rate(p.control)));
      const b = median(pairs.map((p) => rate(p.candidate)));
      const lift = b / c - 1;
      const nominal = pairs.some((p) => ["control", "candidate"].some((arm) => finite(p[arm].acks_per_s) && Math.abs(p[arm].acks_per_s - rate(p[arm])) / rate(p[arm]) > 1e-6));
      return {
        verdict: lift >= 0.15 ? "PASS" : "FAIL",
        measured: "median " + b.toFixed(0) + " vs " + c.toFixed(0) + " ACK/s over measured elapsed time (" + (lift >= 0 ? "+" : "") + pct(lift) + ")",
        reason: nominal ? "stored acks_per_s uses a different denominator than elapsed_s; rescored with elapsed_s" : undefined,
      };
    }),
    gate(frozen, "A-benefit", ">=20% less CPU per million writes", () => ({
      verdict: "INVALID",
      measured: "",
      reason: "CPU arm not in this JSON",
    })),
    gate(frozen, "A-guardrail", "p99 ACK <=1.05x control at matched load", () => {
      check();
      const c = median(pairs.map((p) => p.control.p99_ms));
      const b = median(pairs.map((p) => p.candidate.p99_ms));
      const ratio = b / c;
      const rates = median(pairs.map((p) => rate(p.candidate))) / median(pairs.map((p) => rate(p.control))) - 1;
      const measured = "ratio " + ratio.toFixed(2) + " (" + ms(b) + " vs " + ms(c) + "); candidate median ACK/s " + (rates >= 0 ? "+" : "") + pct(rates) + " vs control";
      const fixed = pairs.every((p) => finite(p.control.offered_per_s) && p.control.offered_per_s === p.candidate.offered_per_s);
      if (!fixed) {
        return { verdict: "INVALID", measured, reason: "no fixed offered rate recorded; the threshold is defined at fixed matched load and these arms ran closed-loop" };
      }
      return { verdict: ratio <= 1.05 ? "PASS" : "FAIL", measured };
    }),
  ];
}

// Track C exact vs latest-state pairs.
function scoreTrackCPair(doc, frozen) {
  const rounds = doc.rounds;
  const check = () => {
    need(Array.isArray(rounds) && rounds.length > 0, "no rounds");
    for (const [i, r] of rounds.entries()) {
      for (const arm of ["exact", "latest"]) {
        const a = r[arm];
        need(a && Number.isInteger(a.messages) && a.messages > 0 && Number.isInteger(a.rows) && a.rows > 0 && Number.isInteger(a.samples) && a.samples > 0, "round " + (i + 1) + " " + arm + " incomplete");
      }
      need(r.exact.lastQty === r.latest.lastQty, "round " + (i + 1) + " final image differs");
    }
  };
  return [
    gate(frozen, "C-benefit", ">=90% fewer market messages", () => {
      check();
      const e = median(rounds.map((r) => r.exact.messages));
      const l = median(rounds.map((r) => r.latest.messages));
      const red = 1 - l / e;
      return { verdict: red >= 0.9 ? "PASS" : "FAIL", measured: "median " + e + " to " + l + " (" + pct(red) + " fewer)" };
    }),
    gate(frozen, "C-benefit", ">=50% fewer row constructions", () => {
      check();
      const e = median(rounds.map((r) => r.exact.rows));
      const l = median(rounds.map((r) => r.latest.rows));
      const red = 1 - l / e;
      return { verdict: red >= 0.5 ? "PASS" : "FAIL", measured: "median " + e + " to " + l + " (" + pct(red) + " fewer)" };
    }),
    gate(frozen, "C-guardrail", "model freshness <=500 ms", () => {
      check();
      need(doc.paced && finite(doc.paced.p99AgeMs), "paced freshness missing");
      const burstMax = Math.max(...rounds.map((r) => r.latest.maxAgeMs));
      const worst = Math.max(burstMax, doc.paced.p99AgeMs, doc.paced.maxAgeMs ?? 0);
      const minSamples = Math.min(...rounds.map((r) => r.latest.samples));
      return {
        verdict: worst <= 500 ? "PASS" : "FAIL",
        measured: "burst max age " + ms(burstMax) + ", paced p99 " + ms(doc.paced.p99AgeMs) + ". Descriptive tail: " + minSamples + " latest sample(s) per burst round, " + doc.paced.batches + " paced batches.",
      };
    }),
    gate(frozen, "C-guardrail", "exact protected trace and zero partial windows", () => ({
      verdict: "INVALID",
      measured: "",
      reason: "not in this JSON; needs test evidence",
    })),
    gate(frozen, "changed-row-display-p99", "display p99 <=500 ms", () => ({
      verdict: "INVALID",
      measured: "",
      reason: "this JSON measures publish-to-batch age, not changed-row display paint",
    })),
  ];
}

// Track D CPU screens.
function scoreTrackDScreen(doc, frozen, name) {
  const unique = /unique/i.test(name) || "within_5pct" in doc;
  const arms = () => {
    need(Array.isArray(doc.control) && Array.isArray(doc.candidate) && doc.control.length > 0 && doc.control.length === doc.candidate.length, "unpaired screen");
    for (const r of [...doc.control, ...doc.candidate]) need(finite(r.cpu_s) && r.cpu_s > 0 && Number.isInteger(r.diff_ends), "screen row incomplete");
    return { c: median(doc.control.map((r) => r.cpu_s)), b: median(doc.candidate.map((r) => r.cpu_s)) };
  };
  const sameOutput = () => doc.control.every((r, i) => r.diff_ends === doc.candidate[i].diff_ends && (r.expected_diffs === undefined || r.diff_ends === r.expected_diffs));
  if (unique) {
    return [
      gate(frozen, "D-guardrail", "unique-plan CPU within 5%", () => {
        const { c, b } = arms();
        need(sameOutput(), "output counts differ");
        return { verdict: b / c <= 1.05 ? "PASS" : "FAIL", measured: "CPU ratio " + (b / c).toFixed(2) + " (" + b + " s vs " + c + " s)" };
      }),
      gate(frozen, "D-guardrail", "unique-plan p99 within 5%", () => ({ verdict: "INVALID", measured: "", reason: "no p99 in this JSON" })),
    ];
  }
  return [
    gate(frozen, "D-benefit", ">=20% lower broker CPU at identical output", () => {
      const { c, b } = arms();
      need(sameOutput(), "output counts differ");
      const red = 1 - b / c;
      return { verdict: red >= 0.2 ? "PASS" : "FAIL", measured: "median " + c + " s to " + b + " s (" + pct(red) + " less); output " + doc.control[0].diff_ends + " = " + doc.candidate[0].diff_ends + "." + (doc.note ? " " + doc.note + "." : "") };
    }),
    gate(frozen, "D-benefit", ">=80% fewer predicate evaluations", () => ({ verdict: "INVALID", measured: "", reason: "no predicate counts in this JSON" })),
  ];
}

/** Classify a parsed result document by shape. */
export function detectShape(doc) {
  if (doc?.schema === "volts-stress-bench/v4") return "stress";
  if (doc?.schema === "volts-paired-bench/v1") return "paired";
  if (Array.isArray(doc?.rounds) && doc.rounds[0]?.control?.sparse && doc.rounds[0]?.candidate?.sparse) return "track-b-pair";
  if (Array.isArray(doc?.rounds) && doc.rounds[0]?.exact && doc.rounds[0]?.latest) return "track-c-pair";
  if (doc?.format === "track-a-paced-v1") return "track-a-paced";
  if (Array.isArray(doc?.pairs) && doc.pairs[0]?.control && "acks" in (doc.pairs[0].control ?? {})) return "track-a-pair";
  if (Array.isArray(doc?.control) && Array.isArray(doc?.candidate) && "cpu_s" in (doc.control[0] ?? {})) return "track-d-screen";
  if (doc?.configuration && "users" in doc.configuration && "status" in doc) return "desk-load";
  return null;
}

/**
 * Rescore one result file. `scorePaired` is injected by paired-bench.mjs so this module
 * stays free of the runner. Returns { file, shape, rows }.
 */
export async function rescoreFile(path, frozen, { scoreStress, scorePaired, latencyThresholdUs }) {
  const doc = JSON.parse(await readFile(path, "utf8"));
  const shape = detectShape(doc);
  let rows;
  switch (shape) {
    case "stress":
      rows = [scoreStress(doc, latencyThresholdUs)];
      break;
    case "paired":
      rows = [await scorePaired(doc, dirname(resolve(path)))];
      break;
    case "track-b-pair":
      rows = scoreTrackBPair(doc, frozen);
      break;
    case "track-c-pair":
      rows = scoreTrackCPair(doc, frozen);
      break;
    case "track-a-paced":
      rows = scorePacedTrackA(doc, frozen);
      break;
    case "track-a-pair":
      rows = scoreTrackAPair(doc, frozen);
      break;
    case "track-d-screen":
      rows = scoreTrackDScreen(doc, frozen, path);
      break;
    case "desk-load":
      rows = scoreDeskLoad(doc, frozen);
      break;
    default:
      rows = [{ thresholdId: "-", part: "-", verdict: "SKIPPED", measured: "", reason: "not a benchmark result shape this scorer knows" }];
  }
  return { file: path, shape: shape ?? "unknown", rows };
}

export function renderRescoreMarkdown(results) {
  const lines = ["| File | Threshold | Part | Verdict | Measured | Reason |", "|---|---|---|---|---|---|"];
  for (const r of results) {
    for (const row of r.rows) {
      lines.push("| " + [r.file, row.thresholdId, row.part, "**" + row.verdict + "**", row.measured ?? "", row.reason ?? ""].map((c) => String(c).replaceAll("|", "\\|")).join(" | ") + " |");
    }
  }
  return lines.join("\n");
}
