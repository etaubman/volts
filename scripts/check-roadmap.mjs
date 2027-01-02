// Validate website/data/roadmap.json and fail if generated Roadmap HTML drifted.
import { readFile } from "node:fs/promises";
import { loadRoadmap, renderRoadmapBody, renderRoadmapMarkdown } from "./roadmap-page.mjs";

const root = new URL("../", import.meta.url);
const data = await loadRoadmap(root);
const errors = [];

function fail(message) {
  errors.push(message);
}

const allowed = new Set(data.allowedStatuses);
if ([...allowed].join("|") !== "Planned|In progress|Blocked|Shipped, behind flag|Default") {
  fail("allowedStatuses must be Planned, In progress, Blocked, Shipped, behind flag, Default");
}

function checkStatus(label, status) {
  if (!allowed.has(status)) fail(`${label} has disallowed status ${status}`);
}

function checkPrs(label, status, prs) {
  if (!Array.isArray(prs)) {
    fail(`${label} prs must be an array`);
    return;
  }
  for (const pr of prs) {
    if (!pr?.url || !/^https:\/\/github\.com\/etaubman\/volts\/pull\/\d+$/.test(pr.url)) {
      fail(`${label} has an invalid PR url`);
    }
  }
  if ((status === "Shipped, behind flag" || status === "Default") && !prs.some((pr) => pr.merged === true)) {
    fail(`${label} is ${status} without a merged PR link`);
  }
}

function checkResults(label, results) {
  if (results == null) return;
  if (!results.summary || !results.source) fail(`${label} results require a summary and a source`);
}

function checkPhase(phase) {
  checkStatus(phase.id, phase.status);
  checkPrs(phase.id, phase.status, phase.prs ?? []);
}

if (!Array.isArray(data.enhancements) || data.enhancements.length !== 36) {
  fail(`expected 36 enhancements, found ${data.enhancements?.length}`);
}

if (!data.testCoverage?.rows?.length) {
  fail("testCoverage rows are missing");
} else {
  const csv = await readFile(new URL("testing/review-backlog.csv", root), "utf8");
  const lines = csv.trim().split(/\r?\n/);
  const header = lines[0].split(",");
  const statusIdx = header.indexOf("mapping_status");
  const cadenceIdx = header.indexOf("cadence");
  if (statusIdx < 0 || cadenceIdx < 0) fail("testing/review-backlog.csv is missing mapping_status or cadence");
  const parse = (line) => {
    const cells = [];
    let cur = "";
    let quoted = false;
    for (let i = 0; i < line.length; i += 1) {
      const ch = line[i];
      if (quoted) {
        if (ch === '"' && line[i + 1] === '"') {
          cur += '"';
          i += 1;
        } else if (ch === '"') quoted = false;
        else cur += ch;
      } else if (ch === '"') quoted = true;
      else if (ch === ",") {
        cells.push(cur);
        cur = "";
      } else cur += ch;
    }
    cells.push(cur);
    return cells;
  };
  const cases = lines.slice(1).map(parse);
  const count = (pred) => cases.filter(pred).length;
  const statuses = ["existing", "partial", "new", "blocked"];
  const totals = data.testCoverage.totals;
  if (cases.length !== 200) fail(`expected 200 backlog cases, found ${cases.length}`);
  if (totals.cases !== cases.length) fail("testCoverage totals.cases does not match the backlog");
  for (const status of statuses) {
    const n = count((row) => row[statusIdx] === status);
    if (totals[status] !== n) fail(`testCoverage totals.${status} is ${totals[status]}, backlog has ${n}`);
  }
  const groups = {
    "All cases": () => true,
    "PR checks": (row) => row[cadenceIdx] === "PR",
    "Nightly checks": (row) => row[cadenceIdx] === "Nightly",
    "Release checks": (row) => row[cadenceIdx] === "Release",
  };
  for (const row of data.testCoverage.rows) {
    const pred = groups[row.name];
    if (!pred) {
      fail(`unknown test coverage group ${row.name}`);
      continue;
    }
    const subset = cases.filter(pred);
    if (row.cases !== subset.length) fail(`${row.name} cases ${row.cases} != ${subset.length}`);
    for (const status of statuses) {
      const n = subset.filter((item) => item[statusIdx] === status).length;
      if (row[status] !== n) fail(`${row.name} ${status} ${row[status]} != ${n}`);
    }
  }
}

const ids = new Set();
for (const item of data.enhancements ?? []) {
  if (ids.has(item.id)) fail(`duplicate enhancement ${item.id}`);
  ids.add(item.id);
  checkStatus(item.id, item.status);
  checkPrs(item.id, item.status, item.prs ?? []);
  checkResults(item.id, item.results);
  if (!item.flag) fail(`${item.id} is missing an opt-in flag`);
  if (!item.gates?.count || !item.gates?.href) fail(`${item.id} is missing acceptance gates`);
  if (!Array.isArray(item.phases) || !item.phases.length) fail(`${item.id} has no phases`);
  for (const phase of item.phases ?? []) checkPhase(phase);
}

for (const group of Object.values(data.supporting ?? {})) {
  for (const phase of group) checkPhase(phase);
}

const required = [
  "desk-1", "desk-2", "desk-3", "desk-4",
  "e05", "e06", "e07", "e08", "e09", "e10", "e11", "e12", "e13", "e14", "e15",
  "connect-platform",
  ...Array.from({ length: 20 }, (_, i) => `a${String(i + 1).padStart(2, "0")}`),
];
for (const id of required) {
  if (!ids.has(id)) fail(`missing enhancement ${id}`);
}

const html = await readFile(new URL("website/index.html", root), "utf8");
const page = html.match(/<section class="page articlepage" data-key="roadmap"[\s\S]*?<div class="prose">([\s\S]*?)<\/div>\s*<div class="pager">/);
if (!page) fail("generated roadmap page is missing from website/index.html");
else if (page[1].trim() !== renderRoadmapBody(data).trim()) {
  fail("website/index.html roadmap body drifted from website/data/roadmap.json");
}

const roadmapMd = await readFile(new URL("ROADMAP.md", root), "utf8");
if (roadmapMd.trim() !== renderRoadmapMarkdown(data).trim()) {
  fail("ROADMAP.md drifted from website/data/roadmap.json");
}

if (errors.length) {
  for (const error of errors) console.error(error);
  process.exit(1);
}

console.log(`Roadmap JSON is valid and generated output matches (${data.enhancements.length} enhancements).`);
