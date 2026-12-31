// Acceptance checks for guide findings V25 and V30–V33.
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

const root = new URL("../", import.meta.url);
const read = (path) => readFile(new URL(path, root), "utf8");

const html = await read("website/index.html");
const full = await read("website/llms-full.txt");
const profile = await read("crates/volts-model/src/memory_profile.rs");
const format = await read("crates/volts-storage/src/format.rs");
const journal = await read("crates/volts-storage/src/journal.rs");

assert.match(profile, /wal_segment_bytes: 8 \* 1024 \* 1024/);
assert.match(profile, /n\.max\(4096\)/);
assert.match(format, /DEFAULT_SEGMENT_BYTES: u64 = 256 \* 1024 \* 1024/);
assert.match(journal, /max_segment_bytes: 8 \* 1024 \* 1024/);
for (const page of ["architecture-detail", "configuration", "sizing", "recovery", "durability"]) {
  const chunk = html.slice(html.indexOf(`data-key="${page}"`), html.indexOf(`data-key="${page}"`) + 20000);
  assert.ok(chunk.includes("8 MiB") || html.includes("8 MiB"), page + " should mention the 8 MiB runtime segment size");
}
assert.ok(html.includes("VOLTS_WAL_SEGMENT_BYTES"));
assert.ok(html.includes("4,096"));
assert.ok(!/architecture table cites the 256 MiB/.test(html));
assert.ok(html.includes("DEFAULT_SEGMENT_BYTES"));
assert.ok(html.includes("48-byte header") || html.includes("48 bytes"));

function median(values) {
  const sorted = [...values].sort((a, b) => a - b);
  const mid = Math.floor(sorted.length / 2);
  return sorted.length % 2 ? sorted[mid] : (sorted[mid - 1] + sorted[mid]) / 2;
}

const sweep = (await read("website/data/sweep_steps.csv")).trim().split(/\r?\n/);
const sweepHeader = sweep[0].split(",");
const sweepRows = sweep.slice(1).map((line) => Object.fromEntries(line.split(",").map((v, i) => [sweepHeader[i], v])));
const measured = sweepRows.filter((row) => row.warmup === "0");
const groups = new Map();
for (const row of measured) {
  const key = [row.sweep, row.wait, row.window_per_sender].join("|");
  if (!groups.has(key)) groups.set(key, []);
  groups.get(key).push(row);
}
for (const [key, rows] of groups) {
  assert.equal(rows.length, 6, key + " should have six measured steps");
}
const first128 = median(groups.get("window|timer|128").map((row) => +row.p99_ms));
const first2048 = median(groups.get("window|timer|2048").map((row) => +row.p99_ms));
const second128 = median(groups.get("credit|timer|128").map((row) => +row.p99_ms));
assert.equal(first2048.toFixed(3), "93.478");
assert.equal(first128.toFixed(3), "7.556");
assert.equal(second128.toFixed(3), "7.393");
assert.ok(html.includes("93.478"));
assert.ok(html.includes("7.556"));
assert.ok(html.includes("7.393"));
assert.ok(!/93\.478 ms with 7\.393/.test(html));
assert.ok(html.includes("sweep=window") || html.includes("first archived sweep") || html.includes("First archived window sweep"));
assert.ok(html.includes("sweep=credit") || html.includes("second test"));

const scaling = (await read("website/data/sustained-scaling.csv")).trim().split(/\r?\n/);
const scaleHeader = scaling[0].split(",");
const trials = scaling.slice(1).map((line) => Object.fromEntries(line.split(",").map((v, i) => [scaleHeader[i], v])));
assert.equal(trials.length, 18);
let acks = 0;
let deliveries = 0;
let ten = 0;
for (const row of trials) {
  const subscribers = +row.subscribers;
  assert.equal(+row.deliveries, +row.acks * subscribers, row.label);
  acks += +row.acks;
  deliveries += +row.deliveries;
  if (subscribers === 10) ten += +row.deliveries;
  assert.equal(+row.p99_us, Math.max(+row.pooled_p99_us, +row.worst_p99_us), row.label);
}
assert.equal(acks, 108_000_000);
assert.equal(deliveries, 540_000_000);
assert.equal(ten, 180_000_000);
const byCount = new Map();
for (const row of trials) {
  const n = +row.subscribers;
  if (!byCount.has(n)) byCount.set(n, []);
  byCount.get(n).push(+row.p99_us);
}
assert.equal(median(byCount.get(1)), 124);
assert.equal(median(byCount.get(10)), 256);
for (const needle of ["108 million", "540 million", "180 million", "1, 2, 4, 5, 8 and 10"]) {
  assert.ok(html.includes(needle), "missing workload label: " + needle);
}
assert.ok(!html.includes("different sensors"));
assert.ok(html.includes("different run orders"));
assert.ok(html.includes("31 Dec") || html.includes("did not pass"));
assert.ok(html.includes("500-user"));

assert.ok(html.includes("sizing-worksheet"));
assert.ok(html.includes("BYTES_PER_RETENTION_ENTRY"));
assert.ok(!html.includes("keys × 512"));
assert.ok(!html.includes("RAM formula"));
assert.ok(html.includes("processRssBytes"));
assert.ok(html.includes("3.125 GiB"));
assert.match(profile, /BYTES_PER_RETENTION_ENTRY: usize = 512/);
assert.match(profile, /delivery_queue_capacity: 65_536/);

assert.ok(html.includes('id="ai-copy-page"'));
assert.ok(html.includes("Copy this page"));
const exampleBlock = full.slice(full.indexOf("<!-- BEGIN EXAMPLES (scripts/sync-examples.mjs) -->"));
const exampleHeads = [...exampleBlock.matchAll(/^### .+ · .+$/gm)];
assert.equal(exampleHeads.length, 39, "full export should list 39 canonical examples once");
assert.equal((full.match(/<!-- BEGIN EXAMPLES \(scripts\/sync-examples\.mjs\) -->/g) || []).length, 1);
assert.ok(!full.includes("ShellCopy"));

console.log("Guide claim checks passed for V25 and V30–V33.");
