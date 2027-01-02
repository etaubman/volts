// Rebuild navigation, home, generated chapters, use cases and llms exports.
import { readFile, writeFile } from "node:fs/promises";
import { loadRoadmap, renderRoadmapBody, renderRoadmapMarkdown } from "./roadmap-page.mjs";

const root = new URL("../", import.meta.url);
const read = (path) => readFile(new URL(path, root), "utf8");
const html = (s) => String(s).replaceAll("&", "&amp;").replaceAll("<", "&lt;")
  .replaceAll(">", "&gt;").replaceAll('"', "&quot;");

const globalNav = {
  "Get started": "quickstart",
  Guides: "guides",
  "Use cases": "use-cases",
  "API reference": "api",
  Architecture: "architecture",
  Operations: "operations",
  Roadmap: "roadmap",
};

const aliases = {
  "first-order": "first-reading",
  sources: "about",
  "examples/rust-orders": "examples/rust-readings",
  "examples/typescript-orders": "examples/typescript-readings",
  "examples/python-orders": "examples/python-readings",
  "examples/c-orders": "examples/c-readings",
  "examples/cpp-orders": "examples/cpp-readings",
  "examples/java-orders": "examples/java-readings",
  "examples/csharp-orders": "examples/csharp-readings",
  "examples/javascript-orders": "examples/javascript-readings",
  "roadmap/roadmap-packages": "roadmap/overview",
  "roadmap/roadmap-desk-performance": "roadmap/desk-foundation",
  "roadmap/roadmap-enhancements": "roadmap/perf-baseline",
  "roadmap/roadmap-cadence": "roadmap",
  "roadmap/roadmap-shipped": "changelog",
  "roadmap/roadmap-v010": "changelog",
  "roadmap/roadmap-v011": "changelog",
  "roadmap/roadmap-v012": "changelog",
  "roadmap/roadmap-v013": "changelog",
  "roadmap/roadmap-v014": "changelog",
  "roadmap/roadmap-upcoming": "roadmap",
  "roadmap/roadmap-v015": "roadmap",
  "roadmap/roadmap-v016": "roadmap",
  "roadmap/roadmap-v020": "performance",
};

const chapters = [
  ["home", "Get started", "What is Volts?"],
  ["quickstart", "Get started", "Install and run"],
  ["first-reading", "Get started", "Publish and subscribe"],
  ["whats-new", "Get started", "What's new"],
  ["why-volts", "Get started", "When to use Volts"],
  ["lab", "Get started", "Inspect frames locally"],
  ["concepts", "Get started", "Data model"],
  ["use-cases", "Use cases", "Use cases"],
  ["use-live-grid", "Use cases", "Live grid UI"],
  ["use-replication", "Use cases", "Inter-host state sync"],
  ["use-cache", "Use cases", "Shared-state cache"],
  ["use-dashboards", "Use cases", "Dashboards and metrics"],
  ["use-queues", "Use cases", "Work queue and jobs"],
  ["use-config", "Use cases", "Config and feature flags"],
  ["use-replay", "Use cases", "Event replay and audit"],
  ["use-collab", "Use cases", "Collaborative app state"],
  ["guides", "Guides", "Task recipes"],
  ["publishing", "Guides", "Publish a document"],
  ["subscriptions", "Guides", "Subscribe with a snapshot"],
  ["filters", "Guides", "Subscribe with a filter"],
  ["query", "Guides", "Query with the fluent builder"],
  ["views", "Guides", "Views, joins and SQL Studio"],
  ["queues", "Guides", "Claim work from a queue"],
  ["reconnect", "Guides", "Resume a subscription"],
  ["durability", "Guides", "Persist state across restarts"],
  ["clustering", "Guides", "Replicate and fail over"],
  ["examples", "Guides", "Run SDK examples"],
  ["sdks", "Guides", "Choose a client"],
  ["typescript", "Guides", "TypeScript client"],
  ["rust", "Guides", "Rust client"],
  ["binary", "Guides", "Decode a binary frame"],
  ["tools", "Guides", "Generate fixtures"],
  ["api", "API reference", "API reference"],
  ["query-builders", "API reference", "Query builders"],
  ["wire", "API reference", "WebSocket commands"],
  ["http", "API reference", "HTTP endpoints"],
  ["errors", "API reference", "Error codes"],
  ["architecture", "Architecture", "System map"],
  ["write-path", "Architecture", "Write path"],
  ["read-path", "Architecture", "Read and subscription path"],
  ["architecture-detail", "Architecture", "Architecture deep dive"],
  ["latency", "Architecture", "Latency"],
  ["guarantees", "Architecture", "Guarantees and limits"],
  ["recovery", "Architecture", "Storage and recovery"],
  ["configuration", "Operations", "Configure the broker"],
  ["sizing", "Operations", "Hardware sizing"],
  ["monitoring", "Operations", "Health and metrics"],
  ["incidents", "Operations", "Troubleshoot"],
  ["console", "Operations", "Operations console"],
  ["screens", "Operations", "Console screenshots"],
  ["performance", "Operations", "Performance"],
  ["changelog", "Operations", "Changelog"],
  ["about", "Operations", "About this guide"],
  ["roadmap", "Roadmap", "Roadmap"],
];

const leads = {
  "why-volts": "Use Volts when a client needs the current keyed document and later changes on one subscription.",
  quickstart: "Run one temporary-broker example, then keep a broker only if you need to inspect the result.",
  home: "Volts is a Rust broker that stores the latest JSON document for each key and streams later changes to subscribers.",
  "first-reading": "Publish one document, subscribe with a filter, then match the live update to the ACK.",
  lab: "Step through HELLO, PUBLISH, SUBSCRIBE and FILTER_EXIT frames in the browser. This page does not connect to a broker.",
  concepts: "A topic stores the latest JSON document for each key. A subscription can snapshot matching rows, then receive later changes.",
  architecture: "One broker process owns topics. Clients use the JSON WebSocket. Operators use the admin HTTP listener.",
  "write-path": "A publish is checked on the session, ordered by the topic owner, and acknowledged with a receipt.",
  "read-path": "A snapshot records a cut, then later changes follow on the same subscription.",
  guarantees: "This matrix lists documented contracts, observed local results, and features that remain opt-in.",
  recovery: "Restart recovery, subscriber reconnect and replica promotion use different positions.",
  durability: "Start a journaled broker, publish one row, restart, and compare the recovered document.",
  reconnect: "Save generation and offset. Replay while history remains, or take a new snapshot after CURSOR_EXPIRED.",
  clustering: "Run a primary and a replica, confirm a named offset reached the replica, then promote in an isolated exercise.",
  publishing: "Publish a full document at a stable key. The write receipt and the subscriber event are separate observations.",
  subscriptions: "Take a snapshot at a known cut, wait for SNAPSHOT_END, then apply later frames.",
  filters: "A where predicate selects rows. A later write that stops matching produces REMOVE with FILTER_EXIT.",
  views: "Grouped views, joined views and admin SQL read current keys. Negotiated application queries are a separate opt-in path.",
  queues: "Named leased queues need --work-queues, authentication and a data directory.",
  sdks: "Each SDK in this checkout speaks JSON over WebSocket for live traffic.",
  examples: "Each program starts a fresh broker, runs one task, and checks the frames it receives.",
  typescript: "Open a TypeScript session, publish one document, and match the live update.",
  rust: "Open a Rust failover session, publish one document, and match the live event.",
  binary: "Decode the golden flux.bin.v1 fixture before using a binary adapter.",
  performance: "Recorded WSL2 measurements, methods and CSV archives.",
  roadmap: "Planned Desk Performance, Enhancements 05–15 and VOLTS Connect work. Status comes from this file. Measured results stay empty until a sourced number is recorded.",
  console: "The console reads the client WebSocket and the admin HTTP listener.",
  screens: "Eight console screenshots from an isolated development broker.",
  configuration: "Set bind addresses, storage mode and readiness checks.",
  monitoring: "Check probes, topic offsets, current rows and subscriber queues.",
  incidents: "Compare the receipt, topic row and subscriber frame, then retest the first divergence.",
  wire: "The JSON listener accepts one UTF-8 object per text frame on flux.json.v1.",
  http: "The admin listener exposes the routes listed below. The client WebSocket upgrade is a separate path.",
  errors: "Match the error code to the connection, a single write, or the local subscriber copy.",
  tools: "Offline fixtures check codecs and traces. Live checks need an isolated broker.",
  guides: "Short task recipes with the commands and programs in this checkout.",
  changelog: "Release notes for Volts, starting with v0.1.4.",
  about: "Developer documentation for Volts JSON v1 and broker operation.",
  "whats-new": "Changes in v0.3.0 since tag v0.2.0. The changelog has the release notes.",
  "use-cases": "Each page is a deployment pattern with real flags, client calls and limits.",
  "use-live-grid": "A browser grid needs the current rows, then later changes, including when a slow tab cannot apply every intermediate value.",
  "use-replication": "A second host needs the same keyed documents and a rehearsed promotion path.",
  "use-cache": "Services need the current document for a key and a stream of later changes, without a separate cache plus pub/sub pair.",
  "use-dashboards": "A dashboard needs the latest reading per device and a live update stream.",
  "use-queues": "One worker should claim a job, finish it, and acknowledge the lease.",
  "use-config": "Processes need the current flag document and a live update when it changes.",
  "use-replay": "An auditor needs changes after a saved offset. If history expired, stop and reconcile the missing interval; a snapshot restores current state only.",
  "use-collab": "Several clients edit the same keyed documents and need the current value plus later changes.",
  query: "TypeScript Topic.query() returns a fluent Query. Other SDKs send a JSON plan.",
  api: "Public items extracted from source. Each entry lists owner, signature, parameters, returns, errors, evidence level and one example.",
  "query-builders": "Each builder method below exists on TypeScript Query. Plan-based clients send the same fields as JSON.",
  "architecture-detail": "Implementation facts from this checkout. Numbers cite source constants or recorded tests.",
  latency: "End-to-end delivery stages, recorded WSL2 percentiles, and what remains unmeasured.",
  sizing: "Size a host from measured RSS, then from the memory-profile bounds. The 512-byte constant is a retention estimate, not a resident document size.",
};

const starters = {
  quickstart: ["Shell", "git clone https://github.com/etaubman/volts.git\ncd volts\ngit rev-parse HEAD\n./examples/run javascript"],
  "first-reading": ["Shell", "VOLTS_WS_URL=ws://127.0.0.1:9000/v1/ws ./examples/javascript/run.sh"],
  publishing: ["JSON", '{"op":"PUBLISH","rid":"p1","topic":"sensors","key":"S-1048","data":{"status":"ONLINE","value":"0"}}'],
  subscriptions: ["JSON", '{"op":"SUBSCRIBE","rid":"s1","sid":"online","topic":"sensors","mode":"snapshot_live"}'],
  filters: ["JSON", '{"op":"SUBSCRIBE","rid":"s1","sid":"online","topic":"sensors","mode":"snapshot_live","where":"/status = \'ONLINE\'"}'],
  durability: ["Shell", "cargo run --locked -p volts-broker --bin volts-broker -- --data-dir ./volts-data"],
  clustering: ["Shell", "cargo run --locked -p volts-broker --bin volts-broker -- --data-dir ./replica --ws-bind 127.0.0.1:9001 --admin-bind 127.0.0.1:9101 --replicate-from ws://127.0.0.1:9100"],
  configuration: ["Shell", "cargo run --locked -p volts-broker --bin volts-broker -- --ws-bind 127.0.0.1:9000 --admin-bind 127.0.0.1:9100"],
  monitoring: ["Shell", "curl -fsS http://127.0.0.1:9100/healthz\ncurl -fsS http://127.0.0.1:9100/readyz\ncurl -fsS http://127.0.0.1:9100/metrics"],
  wire: ["JSON", '{"op":"HELLO","rid":"h1","versions":[1],"client":"docs","capabilities":["snapshot","progress"]}'],
  http: ["Shell", "curl -fsS http://127.0.0.1:9100/admin/v1/topics"],
  rust: ["Shell", "./examples/run rust"],
  typescript: ["Shell", "./examples/run typescript"],
  examples: ["Shell", "./examples/run rust"],
  query: ["Shell", "./examples/run typescript query"],
};

function codebox(label, text) {
  return `<div class="codebox"><div><span>${html(label)}</span><button class="copy">Copy</button></div><pre tabindex="0"><code>${html(text)}</code></pre></div>`;
}

function topo(id, desc, viewBox, body) {
  const [,, w, h] = viewBox.split(" ");
  return `<figure class="arch-diagram"><svg role="img" aria-labelledby="${id}-t ${id}-d" viewBox="${viewBox}" width="${w}" height="${h}"><title id="${id}-t">${html(id)}</title><desc id="${id}-d">${html(desc)}</desc><defs><marker id="${id}-arrow" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M0 0 L10 5 L0 10 Z" fill="currentColor"/></marker></defs>${body}</svg><figcaption>${html(desc)}</figcaption></figure>`;
}
function box(x, y, w, h, label) {
  return `<rect x="${x}" y="${y}" width="${w}" height="${h}" rx="4" fill="none" stroke="currentColor"/><text x="${x + w / 2}" y="${y + h / 2 + 4}" text-anchor="middle" fill="currentColor" font-size="12">${html(label)}</text>`;
}
function arrow(id, d, label, lx, ly) {
  return `<path d="${d}" fill="none" stroke="currentColor" marker-end="url(#${id}-arrow)"/>${label ? `<text x="${lx}" y="${ly}" text-anchor="middle" fill="currentColor" font-size="11">${html(label)}</text>` : ""}`;
}
function thumbBox(x, y, w, h, label) {
  return `<rect x="${x}" y="${y}" width="${w}" height="${h}" rx="3" fill="none" stroke="currentColor"/><text x="${x + w / 2}" y="${y + h / 2 + 3}" text-anchor="middle" fill="currentColor" font-size="10">${html(label)}</text>`;
}
function thumbArrow(d) {
  return `<path d="${d}" fill="none" stroke="currentColor"/>`;
}
const thumbs = {
  "use-live-grid": `${thumbBox(8, 12, 70, 28, "Publisher")}${thumbBox(8, 80, 70, 28, "Publisher")}${thumbBox(140, 46, 80, 32, "Broker")}${thumbBox(276, 8, 76, 28, "Browser")}${thumbBox(276, 46, 76, 28, "Browser")}${thumbBox(276, 84, 76, 28, "Slow tab")}${thumbArrow("M78 26 H110 V62 H140")}${thumbArrow("M78 94 H110 V62 H140")}${thumbArrow("M220 54 H276")}${thumbArrow("M220 62 H276")}${thumbArrow("M220 70 H250 V98 H276")}`,
  "use-replication": `${thumbBox(10, 18, 160, 84, "")}${thumbBox(190, 18, 160, 84, "")}${thumbBox(22, 46, 60, 28, "Primary")}${thumbBox(98, 46, 60, 28, "Journal")}${thumbBox(202, 46, 60, 28, "Replica")}${thumbBox(278, 46, 60, 28, "Journal")}${thumbArrow("M82 60 H98")}${thumbArrow("M158 60 H202")}${thumbArrow("M262 60 H278")}<text x="90" y="16" text-anchor="middle" fill="currentColor" font-size="10">Host A</text><text x="270" y="16" text-anchor="middle" fill="currentColor" font-size="10">Host B</text>`,
  "use-cache": `${thumbBox(8, 12, 78, 28, "Service A")}${thumbBox(8, 80, 78, 28, "Service C")}${thumbBox(140, 46, 80, 32, "Broker")}${thumbBox(274, 12, 78, 28, "Service B")}${thumbBox(274, 80, 78, 28, "Service D")}${thumbArrow("M86 26 H112 V62 H140")}${thumbArrow("M86 94 H112 V62 H140")}${thumbArrow("M220 54 H248 V26 H274")}${thumbArrow("M220 70 H248 V94 H274")}`,
  "use-dashboards": `${thumbBox(8, 8, 72, 24, "Device")}${thumbBox(8, 48, 72, 24, "Device")}${thumbBox(8, 88, 72, 24, "Collector")}${thumbBox(140, 46, 80, 32, "Topic")}${thumbBox(276, 8, 76, 24, "Dash")}${thumbBox(276, 48, 76, 24, "Dash")}${thumbBox(276, 88, 76, 24, "Metrics")}${thumbArrow("M80 20 H110 V62 H140")}${thumbArrow("M80 60 H140")}${thumbArrow("M80 100 H110 V62 H140")}${thumbArrow("M220 54 H248 V20 H276")}${thumbArrow("M220 62 H276")}${thumbArrow("M220 70 H248 V100 H276")}`,
  "use-queues": `${thumbBox(8, 16, 78, 28, "Producer")}${thumbBox(140, 44, 84, 32, "Queue")}${thumbBox(276, 16, 76, 28, "Worker")}${thumbBox(276, 76, 76, 28, "Worker")}${thumbArrow("M86 30 H140")}${thumbArrow("M224 52 H276")}${thumbArrow("M276 90 H224")}`,
  "use-config": `${thumbBox(8, 46, 78, 28, "Operator")}${thumbBox(140, 20, 84, 32, "Config")}${thumbBox(140, 72, 84, 28, "Journal")}${thumbBox(276, 12, 76, 28, "Process")}${thumbBox(276, 80, 76, 28, "Process")}${thumbArrow("M86 60 H140")}${thumbArrow("M182 52 V72")}${thumbArrow("M224 32 H250 V26 H276")}${thumbArrow("M224 44 H250 V94 H276")}`,
  "use-replay": `${thumbBox(8, 16, 78, 28, "Publisher")}${thumbBox(140, 16, 80, 28, "Broker")}${thumbBox(140, 76, 80, 28, "Journal")}${thumbBox(276, 46, 76, 28, "Auditor")}${thumbArrow("M86 30 H140")}${thumbArrow("M180 44 V76")}${thumbArrow("M220 90 H250 V60 H276")}${thumbArrow("M220 30 H250 V52 H276")}`,
  "use-collab": `${thumbBox(8, 12, 78, 28, "Client A")}${thumbBox(8, 80, 78, 28, "Client C")}${thumbBox(140, 46, 80, 32, "Topic")}${thumbBox(274, 12, 78, 28, "Client B")}${thumbBox(274, 80, 78, 28, "Client D")}${thumbArrow("M86 26 H112 V62 H140")}${thumbArrow("M220 54 H248 V26 H274")}${thumbArrow("M274 94 H248 V70 H220")}${thumbArrow("M140 70 H112 V94 H86")}`,
};

function eyebrow(key) {
  const group = chapters.find((c) => c[0] === key)?.[1] ?? "Guide";
  return `<div class="eyebrow caps"><a href="#home">Guide</a> <span>/</span> ${html(group)}</div>`;
}

function pageShell(key, title, body, prev, next) {
  const toc = [...body.matchAll(/<h2 id="([^"]+)">([^<]+)/g)]
    .map(([, id, text]) => `<a href="#${key}/${id}">${text}</a>`).join("");
  return `<section class="page articlepage" data-key="${key}" hidden="" id="page-${key}"><article>
${eyebrow(key)}
<h1 tabindex="-1">${html(title)}</h1>
<div class="prose">${body}</div>
<div class="pager"><a href="#${prev[0]}"><small>← Previous</small>${html(prev[2])}</a><a href="#${next[0]}"><small>Next →</small>${html(next[2])}</a></div></article>
<aside class="toc"><div class="caps">On this page</div>${toc || `<a href="#${key}">${html(title)}</a>`}</aside></section>`;
}

function useCase({ id, title, problem, diagram, topics, config, client, guarantees, scaling, limits, recipe }) {
  const run = recipe ?? {
    precondition: "Start a loopback broker and keep this page open beside the terminal.",
    command: config.split("\n")[0],
    observe: "The command starts or the client prints the documented observation.",
    failure: "Stop the process and re-read the current row before retrying a write.",
    cleanup: "Stop the broker. Delete any temporary data directory created for the exercise.",
    unqualified: "This pattern is a local lab recipe. Cross-host and production load remain unqualified unless a recorded measurement is cited.",
  };
  return `<p class="lead">${html(problem)}</p>
<h2 id="${id}-recipe">Reproduce this pattern<a class="anchor" href="#${id}/${id}-recipe">#</a></h2>
<p><strong>Precondition.</strong> ${run.precondition}</p>
${codebox("Shell", run.command)}
<p><strong>Expected observation.</strong> ${run.observe}</p>
<p><strong>Failure drill.</strong> ${run.failure}</p>
<p><strong>Cleanup.</strong> ${run.cleanup}</p>
<p><strong>Still unqualified.</strong> ${run.unqualified}</p>
<p>Hardware and latency estimates live on Hardware sizing and <a href="#latency">Latency</a>.</p>
<h2 id="${id}-diagram">Deployment<a class="anchor" href="#${id}/${id}-diagram">#</a></h2>
${diagram}
<h2 id="${id}-topics">Topic and key design<a class="anchor" href="#${id}/${id}-topics">#</a></h2>
${topics}
<h2 id="${id}-config">Broker config<a class="anchor" href="#${id}/${id}-config">#</a></h2>
${codebox("Shell", config)}
<h2 id="${id}-client">Client<a class="anchor" href="#${id}/${id}-client">#</a></h2>
${codebox(client.label, client.code)}
<h2 id="${id}-guarantees">Guarantees<a class="anchor" href="#${id}/${id}-guarantees">#</a></h2>
${guarantees}
<h2 id="${id}-scaling">Scaling and failover<a class="anchor" href="#${id}/${id}-scaling">#</a></h2>
${scaling}
<h2 id="${id}-limits">Limits<a class="anchor" href="#${id}/${id}-limits">#</a></h2>
${limits}
<p>Use the shared tables on <a href="#sizing/${profileFor[id][0]}">${html(profileFor[id][1])}</a> rather than a second copy of the same estimates.</p>`;
}

const profileFor = {
  "use-live-grid": ["sizing-live-grid", "Live grid UI"],
  "use-replication": ["sizing-replica", "Inter-host sync with a replica"],
  "use-cache": ["sizing-cache", "Shared-state cache"],
  "use-dashboards": ["sizing-dashboards", "High-rate dashboards and metrics"],
  "use-queues": ["sizing-queue", "Work queue"],
  "use-config": ["sizing-method", "Hardware sizing"],
  "use-replay": ["sizing-replay", "Event replay with a large journal"],
  "use-collab": ["sizing-live-grid", "Live grid UI"],
};

const hardwareRows = {
  "sizing-live-grid": [
    ["CPU", `Recorded run used 5 broker workers. Broker CPU was 370% at 1 subscriber and 436% at 10 subscribers. <a href="https://github.com/etaubman/volts/blob/main/docs/operations/subscriber-scaling.md">Scaling protocol</a>. <a href="https://github.com/etaubman/volts/blob/main/docs/operations/wsl2-performance.md">WSL2 results</a>.`],
    ["RAM", `Use the <a href="#sizing/sizing-worksheet">sizing worksheet</a>. <code>BYTES_PER_RETENTION_ENTRY = 512</code> estimates a retention entry. <code>desktop-8g</code> bounds each delivery queue at 65,536 slots. Neither figure is measured RSS.`],
    ["Disk", "Estimate. Volatile unless the grid must survive restart. No IOPS figure is recorded."],
    ["Network", "Estimate. Recorded path was loopback. No NIC figure is recorded."],
  ],
  "sizing-replica": [
    ["CPU", "Estimate. No two-host CPU measurement is recorded."],
    ["RAM", `Measure each host with the <a href="#sizing/sizing-worksheet">sizing worksheet</a>.`],
    ["Disk", "Both hosts need <code>--data-dir</code>. No replica disk IOPS figure is recorded. Estimate."],
    ["Network", "Estimate. No cross-host bandwidth or latency figure is recorded."],
  ],
  "sizing-cache": [
    ["CPU", `Estimate from the volatile scorecard: 1,004,045 writes/s with one reader. <a href="#performance/scorecard">WSL2 scorecard</a>.`],
    ["RAM", `Use the <a href="#sizing/sizing-worksheet">sizing worksheet</a>. The 512-byte constant estimates a retention entry, not resident document size.`],
    ["Disk", "None for a volatile cache. Durable cache: no IOPS figure is recorded. Estimate."],
    ["Network", "Estimate. No service-to-service bandwidth figure is recorded."],
  ],
  "sizing-dashboards": [
    ["CPU", `Recorded: 200,000 writes/s with 10 readers, broker CPU 436%. <a href="#performance/scaling">Subscriber scaling</a>. <a href="https://github.com/etaubman/volts/blob/main/docs/operations/wsl2-performance.md">WSL2 results</a>.`],
    ["RAM", `Use the <a href="#sizing/sizing-worksheet">sizing worksheet</a>. Ten readers were the largest published subscriber count. <a href="#performance/scaling">Subscriber scaling</a>.`],
    ["Disk", `Journaled 10-reader throughput was 409,338 writes/s. No IOPS figure is recorded. <a href="#performance/scorecard">WSL2 scorecard</a>.`],
    ["Network", `2,000,000 deliveries/s across ten readers on loopback. <a href="#why-volts">When to use Volts</a>. No NIC figure is recorded.`],
  ],
  "sizing-queue": [
    ["CPU", "Estimate. No named-queue throughput measurement is recorded."],
    ["RAM", `Use the <a href="#sizing/sizing-worksheet">sizing worksheet</a>. Named-queue occupancy is not recorded in this checkout.`],
    ["Disk", "Named queues require <code>--data-dir</code>. No queue IOPS figure is recorded. Estimate."],
    ["Network", "Estimate. No queue bandwidth figure is recorded."],
  ],
  "use-config": [
    ["CPU", `Estimate from the volatile scorecard: 1,004,045 writes/s with one reader. <a href="#performance/scorecard">WSL2 scorecard</a>.`],
    ["RAM", `Use the <a href="#sizing/sizing-worksheet">sizing worksheet</a>. The 512-byte constant estimates a retention entry, not resident document size.`],
    ["Disk", "Use <code>--data-dir</code> if flags must survive restart. No IOPS figure is recorded. Estimate."],
    ["Network", "Estimate. No flag-update bandwidth figure is recorded."],
  ],
  "use-collab": [
    ["CPU", `Recorded run used 5 broker workers. Broker CPU was 370% at 1 subscriber and 436% at 10 subscribers. <a href="https://github.com/etaubman/volts/blob/main/docs/operations/subscriber-scaling.md">Scaling protocol</a>. <a href="https://github.com/etaubman/volts/blob/main/docs/operations/wsl2-performance.md">WSL2 results</a>.`],
    ["RAM", `Use the <a href="#sizing/sizing-worksheet">sizing worksheet</a>. <code>BYTES_PER_RETENTION_ENTRY = 512</code> estimates a retention entry. <code>desktop-8g</code> bounds each delivery queue at 65,536 slots. Neither figure is measured RSS.`],
    ["Disk", "Estimate. Volatile unless the room must survive restart. No IOPS figure is recorded."],
    ["Network", "Estimate. Recorded path was loopback. No NIC figure is recorded."],
  ],
  "sizing-replay": [
    ["CPU", `Recorded memory replay 6,008,043 messages/s, or 1,609,616/s with client validation. <a href="https://github.com/etaubman/volts/blob/main/docs/operations/wsl2-performance.md">WSL2 results</a>.`],
    ["RAM", `Use the <a href="#sizing/sizing-worksheet">sizing worksheet</a>. Catch-up is bounded separately by <code>snapshot_catchup_bytes</code>.`],
    ["Disk", `Journal bytes ≈ writes × (8 + payload). Checkpoint defaults 30 s, 5000 commits, retain 2. <a href="https://github.com/etaubman/volts/blob/main/crates/volts-broker/src/main.rs#L43">Broker CLI</a>. No IOPS figure is recorded.`],
    ["Network", "Estimate. Replay rate above is loopback. No WAN figure is recorded."],
  ],
};

function suggestedHardware(id) {
  const [anchor, name] = profileFor[id];
  const rows = (hardwareRows[id] ?? hardwareRows[anchor]).map(([item, value]) => `<tr><td>${item}</td><td>${value}</td></tr>`).join("");
  return `<h2 id="${id}-hardware">Suggested hardware<a class="anchor" href="#${id}/${id}-hardware">#</a></h2>
<div class="tablewrap"><table><thead><tr><th>Item</th><th>Value</th></tr></thead><tbody>${rows}</tbody></table></div>
<p>Full profile: <a href="#sizing/${anchor}">${html(name)}</a>.</p>`;
}

const latencyFor = {
  "use-live-grid": {
    budget: "Publish-to-subscriber delivery p99, and snapshot time to SNAPSHOT_END.",
    contributors: "Filter evaluation, snapshot scan, fan-out, and slow-tab conflation.",
    tune: `<code>SUBSCRIBE.slowClient</code> <code>conflate</code> drops intermediate values. <code>--memory-profile desktop-8g</code> raises <code>delivery_queue_capacity</code> to 65,536. <a href="https://github.com/etaubman/volts/blob/main/crates/volts-model/src/memory_profile.rs#L59">Queue slots</a>.`,
    monitor: `<code>slow_clients</code>, <code>snapshot_overruns</code>, <code>gauges.activeSubscribers</code>`,
  },
  "use-replication": {
    budget: "Replica apply lag after a primary commit. No cross-host latency figure is recorded.",
    contributors: `Async shipping lag, or <code>--replication-sync-ack</code> wait up to <code>--replication-sync-timeout-ms</code> (default 1000). <a href="https://github.com/etaubman/volts/blob/main/crates/volts-broker/src/main.rs#L70">Broker CLI</a>.`,
    tune: `<code>--replicate-from</code>, <code>--replication-sync-ack</code>, <code>--replica-stall-after-ms</code> (default 5000). Sync-ack waits for a replica journal write; remote fsync can still be pending.`,
    monitor: `<code>gauges.replicaLagEntries</code>, <code>gauges.replicaLagBytes</code>, <code>GET /readyz</code> <code>replication.replicasStalled</code>`,
  },
  "use-cache": {
    budget: "GET or snapshot time, then live UPSERT delivery p99.",
    contributors: "Topic-owner commit and fan-out. Volatile mode skips journal fsync.",
    tune: `<code>--memory-profile desktop-8g</code>. Add <code>--data-dir</code> only if the cache must survive restart; journaled writes use WRITTEN receipts.`,
    monitor: `<code>committed</code>, <code>gauges.sowRowCount</code>, <code>slow_clients</code>`,
  },
  "use-dashboards": {
    budget: "Delivery p99 at the offered write rate. The recorded 200,000 writes/s run is the closest published point.",
    contributors: "Fan-out to each filtered dashboard, plus conflation if a browser falls behind.",
    tune: `<code>SUBSCRIBE.slowClient</code> and <code>VOLTS_SLOW_CLIENT_POLICY</code>. Conflation lowers update count and can skip intermediate samples.`,
    monitor: `<code>committed</code>, <code>transmitted</code>, <code>slow_clients</code>`,
  },
  "use-queues": {
    budget: "Enqueue-to-claim time. No queue latency percentile is recorded in this checkout.",
    contributors: "Lease claim, handler time, and journal writes. Named queues require <code>--data-dir</code>.",
    tune: `<code>--work-queues</code>, <code>--auth-file</code>, <code>--data-dir</code>. A restart invalidates prior leases.`,
    monitor: `<code>GET /admin/v1/queues</code>, <code>committed</code>, <code>gauges.walBytes</code>`,
  },
  "use-config": {
    budget: "Publish-to-subscriber delivery for a flag change. No separate config-path percentile is recorded.",
    contributors: "Commit, optional journal append, and one subscription per process.",
    tune: `<code>--data-dir</code> if flags must survive restart. <code>expectedVersion</code> rejects a stale write and does not add a measured latency budget.`,
    monitor: `<code>committed</code>, <code>rejected</code>, <code>gauges.activeSubscribers</code>`,
  },
  "use-replay": {
    budget: "Replay catch-up rate after a saved offset. Snapshot time if the cursor expired.",
    contributors: "Journal read, checkpoint load, and catch-up hold. Volatile history disappears on restart.",
    tune: `<code>--data-dir</code>, <code>--exact-history</code>, <code>--checkpoint-interval-secs</code>, <code>--checkpoint-every-commits</code>, <code>--checkpoint-retain</code>.`,
    monitor: `<code>gauges.walBytes</code>, <code>checkpoints</code>, <code>retention_floor</code>, <code>snapshot_overruns</code>`,
  },
  "use-collab": {
    budget: "Publish-to-other-client delivery p99. No collaborative-session percentile is recorded.",
    contributors: "Per-key commit and fan-out to every room subscriber.",
    tune: `<code>SUBSCRIBE.slowClient</code>. Last write wins unless the client sends <code>expectedVersion</code>.`,
    monitor: `<code>committed</code>, <code>slow_clients</code>, <code>gauges.activeSubscribers</code>`,
  },
};

function latencyConsiderations(id) {
  const item = latencyFor[id];
  return `<h2 id="${id}-latency">Latency considerations<a class="anchor" href="#${id}/${id}-latency">#</a></h2>
<div class="tablewrap"><table><thead><tr><th>Item</th><th>Detail</th></tr></thead><tbody>
<tr><td>Budget</td><td>${item.budget}</td></tr>
<tr><td>Main contributors</td><td>${item.contributors}</td></tr>
<tr><td>Settings</td><td>${item.tune}</td></tr>
<tr><td>Monitor</td><td>${item.monitor}. See <a href="#monitoring">Health and metrics</a>.</td></tr>
</tbody></table></div>
<p>Stage notes and recorded percentiles: <a href="#latency">Latency</a>.</p>`;
}

const tsPubSub = `import { VoltsSession } from "./clients/typescript/dist/index.js";
const session = new VoltsSession({ url: "ws://127.0.0.1:9000/v1/ws", hello: { rid: "hello", client: "docs" } });
await session.open();
session.onData((msg) => { if (msg.op === "UPSERT") console.log(msg.key, msg.data); });
await session.subscribe("live", "sensors");
await session.publish("sensors", "S-1048", { status: "ONLINE", value: "0" });`;

const useCases = {
  "use-live-grid": {
    title: "Live grid UI",
    problem: "A browser grid needs the current rows, then later changes, including when a slow tab cannot apply every intermediate value.",
    examples: ["Order blotter for an equities trading desk, with fills updating each order row in place", "Positions and P&L grid for a risk desk, filtered to the books that desk watches", "Fleet status board for a logistics operator, one row per vehicle with its latest location and state"],
    diagram: topo("live-grid", "Publishers write keyed rows. Each browser opens a filtered subscription, receives a snapshot, then deltas. A slow tab can conflate by key.", "0 0 760 250",
      box(16, 28, 120, 44, "Publisher") + box(16, 168, 120, 44, "Publisher") +
      box(250, 92, 180, 56, "Broker topic grid") +
      box(560, 20, 170, 44, "Browser A filter") + box(560, 98, 170, 44, "Browser B filter") + box(560, 176, 170, 44, "Slow tab conflate") +
      arrow("live-grid", "M136 50 H190 V120 H250", "PUBLISH", 168, 42) +
      arrow("live-grid", "M136 190 H190 V120 H250", "PUBLISH", 168, 206) +
      arrow("live-grid", "M430 108 H500 V42 H560", "snapshot + deltas", 500, 34) +
      arrow("live-grid", "M430 120 H560", "deltas", 495, 112) +
      arrow("live-grid", "M430 132 H500 V198 H560", "conflated", 500, 214)),
    topics: `<div class="tablewrap"><table><thead><tr><th>Topic</th><th>Key</th><th>Document</th></tr></thead><tbody><tr><td><code>grid</code></td><td>Stable row id</td><td>Current row fields used by the UI</td></tr></tbody></table></div><p>One filtered subscription per user or desk. A trading blotter is one grid; the same pattern applies to any live table.</p>`,
    config: "cargo run --locked -p volts-broker --bin volts-broker -- --ws-bind 127.0.0.1:9000 --admin-bind 127.0.0.1:9100",
    client: { label: "TypeScript", code: `const session = new VoltsSession({ url: "ws://127.0.0.1:9000/v1/ws", hello: { rid: "hello", client: "grid" } });
await session.open();
await session.subscribe("desk", "grid", "/status = 'ONLINE'");` },
    recipe: {
      precondition: "From the repository root, start a disposable loopback broker. The TypeScript snippet needs a built client; otherwise run the JavaScript readings example.",
      command: "cargo run --locked -p volts-broker --bin volts-broker -- --ws-bind 127.0.0.1:9000 --admin-bind 127.0.0.1:9100",
      observe: "Publish three ONLINE rows whose key order and sort field disagree, open a two-row viewport, then move it by one. Compare the visible keys with a fresh sorted read.",
      failure: "Pause rendering, reconnect, rebuild from a snapshot, and keep the previous image marked stale until SNAPSHOT_END. A FILTER_EXIT must remove only the key that left the filter.",
      cleanup: "Stop the broker with Ctrl+C. No data directory is required for this volatile lab.",
      unqualified: "Viewport sort uses <code>orderBy</code> or the <code>sort</code> alias. Cross-host grids are not qualified here.",
    },
    guarantees: `<p>Snapshot-then-delta consistency is described on <a href="#read-path">Read and subscription path</a> and <a href="#architecture-detail/arch-read">Architecture deep dive</a>. Filter exit is <code>REMOVE</code> with <code>FILTER_EXIT</code>. See <a href="#guarantees">Guarantees and limits</a>.</p>`,
    scaling: `<p>Set <code>SUBSCRIBE.slowClient</code> to <code>conflate</code> when the UI only needs the latest document per key. Check <code>dseq</code> for gaps. A replica can serve reads after promotion; see <a href="#clustering">Replicate and fail over</a>.</p>`,
    limits: `<p>Conflation and <code>drop_newest</code> can skip intermediate values. Volts does not provide a CRDT or operational transform. Timed conflation uses <code>mode:"conflated"</code> or <code>conflationScope:"replaceable_state"</code> as documented in <code>docs/protocol.md</code>. Raw viewport sorting uses <code>orderBy</code> or the <code>sort</code> alias.</p>`,
  },
  "use-replication": {
    title: "Inter-host state sync",
    problem: "A second host needs the same keyed documents and a rehearsed promotion path.",
    examples: ["Warm standby broker on a second host for a trading desk's order and position state", "Read replica in a second data center that serves reporting queries from the same keyed documents", "Disaster-recovery copy of a monitoring system's current device state, promoted after a rehearsed failover"],
    diagram: topo("replication", "Host A runs the primary and its journal. Host B runs the replica. The replication link ships committed entries. A planned promotion requires independent isolation of the former writer.", "0 0 740 240",
      `<rect x="16" y="16" width="330" height="208" rx="6" fill="none" stroke="currentColor" stroke-dasharray="4 3"/><text x="32" y="38" fill="currentColor" font-size="12">Host A / region A</text>` +
      `<rect x="394" y="16" width="330" height="208" rx="6" fill="none" stroke="currentColor" stroke-dasharray="4 3"/><text x="410" y="38" fill="currentColor" font-size="12">Host B / region B</text>` +
      box(36, 78, 110, 44, "Clients") + box(186, 78, 120, 44, "Primary") + box(186, 156, 120, 44, "Journal A") +
      box(430, 78, 120, 44, "Replica") + box(590, 78, 110, 44, "Readers") + box(430, 156, 120, 44, "Journal B") +
      arrow("replication", "M146 100 H186", "PUBLISH", 166, 70) +
      arrow("replication", "M246 122 V156", "append", 272, 142) +
      arrow("replication", "M306 100 H430", "REPL_ENTRIES", 368, 70) +
      arrow("replication", "M490 122 V156", "append", 516, 142) +
      arrow("replication", "M550 100 H590", "snapshot", 570, 70)),
    topics: `<p>Replicate the same topic names and keys. Save generation and offset on each reader.</p>`,
    config: "cargo run --locked -p volts-broker --bin volts-broker -- --data-dir ./primary --ws-bind 127.0.0.1:9000 --admin-bind 127.0.0.1:9100\ncargo run --locked -p volts-broker --bin volts-broker -- --data-dir ./replica --ws-bind 127.0.0.1:9001 --admin-bind 127.0.0.1:9101 --replicate-from ws://127.0.0.1:9100",
    client: { label: "Shell", code: "curl -fsS http://127.0.0.1:9100/admin/v1/replication | jq '{role,epoch,ownership,connected,topics,pendingReseed,lastError}'\ncurl -fsS http://127.0.0.1:9101/admin/v1/replication | jq '{role,epoch,ownership,connected,topics,pendingReseed,lastError}'" },
    recipe: {
      precondition: "Use two loopback processes with distinct data directories and ports. This short recipe only observes replication status.",
      command: "curl -fsS http://127.0.0.1:9100/admin/v1/replication | jq '{role,epoch,ownership,connected,topics,pendingReseed,lastError}'\ncurl -fsS http://127.0.0.1:9101/admin/v1/replication | jq '{role,epoch,ownership,connected,topics,pendingReseed,lastError}'",
      observe: "Each response reports role, epoch, ownership, connected state and per-topic offsets. A unique key published on the primary should appear in the follower offset after catch-up.",
      failure: "If a topic is missing, lagging, or reseed is pending, stop. Do not fence or promote from this page. Planned promotion is the guarded exercise on Replicate and fail over.",
      cleanup: "Stop both processes. Delete the temporary data directories.",
      unqualified: "Cross-host production HA is not qualified in the v0.1.4 notes. A peer fence requires communication with the former writer.",
    },
    guarantees: `<p>Asynchronous replication can lag acknowledged writes. A local sync receipt does not prove the replica has the commit. Peer fencing requires communication; a partition can leave two writers. Follow the <a href="#clustering/clustering-rehearse-a-planned-promotion">guarded planned promotion</a>. See <a href="#architecture-detail/arch-replication">Architecture deep dive</a> and <a href="#guarantees">Guarantees and limits</a>.</p>`,
    scaling: `<p>Inspect replica offsets on every topic before promotion. Independently isolate the former writer. A fence request acts on the broker that receives it and cannot prove the old writer has stopped. <code>--replication-sync-ack</code> waits for one replica journal write.</p>`,
    limits: `<p><code>--transactions</code> and <code>--work-queues</code> cannot combine with <code>--cluster-dir</code>. Cross-host production HA is not qualified in the v0.1.4 notes.</p>`,
  },
  "use-cache": {
    title: "Shared-state cache",
    problem: "Services need the current document for a key and a stream of later changes, without a separate cache plus pub/sub pair.",
    examples: ["Current instrument reference data shared by pricing, risk and order-routing services", "Latest user session and entitlement records read by several API services", "Current inventory levels per SKU shared by a storefront and its warehouse services"],
    diagram: topo("cache", "Services publish the current document for a key. Other services snapshot the topic and then apply live changes.", "0 0 720 220",
      box(24, 28, 140, 44, "Service A") + box(24, 148, 140, 44, "Service C") +
      box(270, 88, 180, 56, "Broker topic") +
      box(540, 28, 150, 44, "Service B") + box(540, 148, 150, 44, "Service D") +
      arrow("cache", "M164 50 H270 V100", "PUBLISH", 210, 42) + arrow("cache", "M164 170 H270 V140", "PUBLISH", 210, 186) +
      arrow("cache", "M450 104 H540 V50", "snapshot + live", 500, 42) + arrow("cache", "M450 128 H540 V170", "GET / subscribe", 510, 186)),
    topics: `<p>One topic per entity type. Key is the entity id. Document is the current state.</p>`,
    config: "cargo run --locked -p volts-broker --bin volts-broker -- --ws-bind 127.0.0.1:9000 --admin-bind 127.0.0.1:9100",
    recipe: {
      precondition: "Start a disposable loopback broker. Seed two keys before the reader connects so the snapshot is not empty.",
      command: "./examples/run javascript",
      observe: "The snapshot contains the seeded rows. An UPSERT replaces one key. A delete or expire removes it. Rebuild after a gap and compare keys with a fresh snapshot.",
      failure: "Discard an incomplete staging map. After rebuild, the application map must match a new snapshot, including removals.",
      cleanup: "The launcher stops its temporary broker. If you started a manual broker, stop it and delete any data directory.",
      unqualified: "Top-level <code>expiration</code> is parsed in seconds. This cache recipe is not a Redis protocol server.",
    },
    guarantees: `<p>Latest document per key, snapshot cut, then live UPSERT/REMOVE. See <a href="#concepts">Data model</a> and <a href="#guarantees">Guarantees and limits</a>.</p>`,
    scaling: `<p>Add subscribers on the same topic. Use <code>--data-dir</code> if the cache must survive restart. Use a replica for a second host.</p>`,
    limits: `<p>Volts is not a Redis protocol server. There is no Redis command set or Redis cluster mode. A publish can set top-level <code>expiration</code> in seconds. Stage every initial <code>ROWS</code> batch, apply <code>UPSERT</code> and <code>REMOVE</code>, and rebuild after a gap. Default storage is volatile.</p>`,
    client: { label: "TypeScript", code: `const cache = new Map();
session.onData((msg) => {
  if (msg.op === "ROWS") for (const row of msg.rows) cache.set(row.key, row);
  if (msg.op === "SNAPSHOT_END") ready = true;
  if (msg.op === "UPSERT") cache.set(msg.key, msg);
  if (msg.op === "REMOVE") cache.delete(msg.key);
});
await session.subscribe("live", "sensors");` },
  },
  "use-dashboards": {
    title: "Dashboards and metrics",
    problem: "A dashboard needs the latest reading per device and a live update stream.",
    examples: ["Risk dashboard showing current exposure and limit usage per trading book", "Operations dashboard with the latest CPU, memory and queue depth for each server", "Building monitoring panel with the latest temperature and power reading per sensor"],
    diagram: topo("dashboards", "Many producers publish into one metrics topic. Many browser dashboards subscribe with filters. Operators can also read admin /metrics.", "0 0 740 250",
      box(20, 24, 130, 40, "Device 1") + box(20, 104, 130, 40, "Device 2") + box(20, 184, 130, 40, "Collector") +
      box(270, 96, 180, 56, "Topic metrics") +
      box(560, 24, 150, 40, "Dashboard 1") + box(560, 104, 150, 40, "Dashboard 2") + box(560, 184, 150, 40, "Admin /metrics") +
      arrow("dashboards", "M150 44 H270 V110", "PUBLISH", 200, 36) + arrow("dashboards", "M150 124 H270", "PUBLISH", 210, 116) + arrow("dashboards", "M150 204 H270 V140", "PUBLISH", 200, 220) +
      arrow("dashboards", "M450 110 H560 V44", "filtered snapshot", 510, 36) + arrow("dashboards", "M450 124 H560", "deltas", 505, 116) + arrow("dashboards", "M450 140 H560 V204", "GET /metrics", 520, 220)),
    topics: `<p>Topic <code>metrics</code> or <code>sensors</code>. Key is device id. Fields are the latest sample.</p>`,
    config: "cargo run --locked -p volts-broker --bin volts-broker -- --ws-bind 127.0.0.1:9000 --admin-bind 127.0.0.1:9100",
    client: { label: "TypeScript", code: `await session.subscribe("dash", "sensors", "/value >= 2");
await session.publish("sensors", "S-2", { status: "ONLINE", value: 2 });
await session.publish("sensors", "S-10", { status: "ONLINE", value: 10 });` },
    recipe: {
      precondition: "Start a disposable loopback broker. Publish numeric samples 2 and 10 on topic sensors.",
      command: "cargo run --locked -p volts-broker --bin volts-broker -- --ws-bind 127.0.0.1:9000 --admin-bind 127.0.0.1:9100",
      observe: "A numeric filter <code>/value &gt;= 2</code> includes both samples. Removing one key produces REMOVE for that key only.",
      failure: "Slow the reader or use conflation. Record displayed data age separately from transport time. A conflated dashboard can skip intermediate samples.",
      cleanup: "Stop the broker.",
      unqualified: "No dashboard frame-time percentile is recorded in this checkout.",
    },
    guarantees: `<p>Filtered snapshot then live changes. See <a href="#filters">Subscribe with a filter</a> and <a href="#read-path">Read and subscription path</a>.</p>`,
    scaling: `<p>Use conflation for slow dashboards. Broker process counters are on <code>GET /metrics</code>.</p>`,
    limits: `<p>Volts is not a time-series database. History is the retained journal or volatile window, not arbitrary long-range downsampling.</p>`,
  },
  "use-queues": {
    title: "Work queue and jobs",
    problem: "One worker should claim a job, finish it, and acknowledge the lease.",
    examples: ["End-of-day report generation, with each report job claimed by one worker", "Trade confirmation delivery, where one worker owns each confirmation until it is sent", "Nightly data-import jobs for a back office, each processed once by a single worker"],
    diagram: topo("queues", "A producer sends ENQUEUE. The broker stores the job in the named queue and journal. A worker CLAIMs a lease and later COMPLETE or RELEASE.", "0 0 740 220",
      box(20, 40, 140, 44, "Producer") + box(20, 140, 140, 44, "Worker B") +
      box(260, 80, 200, 56, "Named queue + journal") +
      box(560, 40, 150, 44, "Worker A") + box(560, 140, 150, 44, "Admin /queues") +
      arrow("queues", "M160 62 H260 V96", "ENQUEUE", 200, 54) +
      arrow("queues", "M460 96 H560 V62", "CLAIM lease", 520, 54) +
      arrow("queues", "M560 84 H460", "COMPLETE", 510, 100) +
      arrow("queues", "M160 162 H260 V124", "CLAIM", 200, 178) +
      arrow("queues", "M460 124 H560 V162", "counters", 520, 178)),
    topics: `<p>Queue name is declared in the <code>--work-queues</code> file. Job id is unique. Payload is a JSON object.</p>`,
    config: "cargo run --locked -p volts-broker --bin volts-broker -- --data-dir ./volts-data --auth-file ./auth.json --work-queues ./queues.json",
    client: { label: "Python", code: `async with VoltsSession(url, dx=True, token=token) as session:
    queue = session.queue("fills")
    jobs = await queue.claim()
    if not jobs:
        print("empty claim")
    else:
        effects[jobs[0].job_id] = jobs[0].payload
        await jobs[0].complete()` },
    recipe: {
      precondition: "Create a temporary data directory, an auth file and a queue declaration. Named queues need <code>--work-queues</code>, authentication and <code>--data-dir</code>.",
      command: "cargo run --locked -p volts-broker --bin volts-broker -- --data-dir ./volts-data --auth-file ./auth.json --work-queues ./queues.json",
      observe: "An empty CLAIM returns no jobs. After ENQUEUE, one worker receives the lease. Inspect <code>GET /admin/v1/queues</code> under <code>named</code>.",
      failure: "Lose the lease after the external effect is committed. A second attempt must find the effect already stored, avoid duplication, and complete with the current token.",
      cleanup: "Stop the broker. Delete the temporary data directory, auth file and queue file.",
      unqualified: "Replicated queue handoff is not qualified. In-process WorkQueue is a library API.",
    },
    guarantees: `<p>Named queue delivery is at least once. Complete after the handler's own idempotent effects. See <a href="#queues">Claim work from a queue</a>.</p>`,
    scaling: `<p>Several workers can CLAIM. A restart invalidates prior leases. Inspect <code>GET /admin/v1/queues</code>.</p>`,
    limits: `<p>Named queues need authentication and <code>--data-dir</code>. They cannot combine with <code>--cluster-dir</code>. Replicated handoff is not qualified. In-process <code>WorkQueue</code> is a library API, not a network protocol by itself.</p>`,
  },
  "use-config": {
    title: "Config and feature flags",
    problem: "Processes need the current flag document and a live update when it changes.",
    examples: ["Maintenance-mode flag that every API process reads at startup and updates live", "Trading gateway connection settings changed by operators and picked up by each gateway", "Log-level setting rolled out to a fleet of services without restarting them"],
    diagram: topo("config", "An operator publishes the current flag document. Processes subscribe to topic config, take a snapshot, then apply later changes. The journal keeps the last document across restart.", "0 0 740 220",
      box(20, 88, 140, 44, "Operator") +
      box(250, 70, 180, 56, "Topic config") + box(250, 168, 180, 40, "Journal") +
      box(540, 28, 160, 44, "Process 1") + box(540, 148, 160, 44, "Process 2") +
      arrow("config", "M160 110 H250", "PUBLISH", 205, 102) +
      arrow("config", "M340 126 V168", "append", 368, 150) +
      arrow("config", "M430 86 H500 V50 H540", "snapshot + live", 500, 42) +
      arrow("config", "M430 110 H500 V170 H540", "snapshot + live", 500, 186)),
    topics: `<p>Topic <code>config</code>. Key is the flag or service name. Document holds the current values.</p>`,
    config: "cargo run --locked -p volts-broker --bin volts-broker -- --data-dir ./volts-data --ws-bind 127.0.0.1:9000 --admin-bind 127.0.0.1:9100",
    client: { label: "TypeScript", code: `await session.subscribe("flags", "config");
await session.publish("config", "checkout", { enabled: true, ratio: "0.1" });` },
    recipe: {
      precondition: "Start a journaled loopback broker so the flag survives restart.",
      command: "cargo run --locked -p volts-broker --bin volts-broker -- --data-dir ./volts-data --ws-bind 127.0.0.1:9000 --admin-bind 127.0.0.1:9100",
      observe: "Publish a versioned flag, update it with <code>expectedVersion</code>, restart, and read the recovered document.",
      failure: "Race two operators from the same version. The stale edit must be rejected. Document the application's fallback when disconnected.",
      cleanup: "Stop the broker and delete <code>./volts-data</code>.",
      unqualified: "Volts stores the flag document. It does not evaluate targeting rules or percentage rollouts.",
    },
    guarantees: `<p>Latest document per key. Optional <code>expectedVersion</code> rejects a stale write. See <a href="#publishing">Publish a document</a>.</p>`,
    scaling: `<p>Journal the topic so flags survive restart. Replicate if a second host must serve the same flags.</p>`,
    limits: `<p>Volts does not evaluate flag rules, targeting cohorts, or percentage rollouts. Clients interpret the document.</p>`,
  },
  "use-replay": {
    title: "Event replay and audit",
    problem: "An auditor needs changes after a saved offset. If history expired, stop and reconcile the missing interval; a snapshot restores current state only.",
    examples: ["Compliance review that replays order-state changes after a saved journal offset", "Downstream ledger catching up on position updates it missed while offline", "Incident review of the configuration changes still retained in the journal"],
    diagram: topo("replay", "Publishers append to the journal. An auditor saves generation and offset, then subscribes after that offset. If history expired, the auditor records the missing interval and reconciles it independently.", "0 0 740 220",
      box(20, 40, 140, 44, "Publisher") +
      box(250, 40, 160, 44, "Broker") + box(250, 140, 160, 44, "Journal") +
      box(540, 88, 170, 56, "Auditor") +
      arrow("replay", "M160 62 H250", "PUBLISH", 205, 54) +
      arrow("replay", "M330 84 V140", "append", 358, 116) +
      arrow("replay", "M410 150 H540 V120", "replay after offset", 480, 168) +
      arrow("replay", "M410 62 H540 V100", "live after catch-up", 490, 54)),
    topics: `<p>Same topic and key as the live system. Save generation and offset with the local view.</p>`,
    config: "cargo run --locked -p volts-broker --bin volts-broker -- --data-dir ./volts-data --exact-history",
    client: { label: "Rust", code: `client.subscribe("audit", "sensors", None, Start::After(saved_offset)).await?;` },
    recipe: {
      precondition: "Start a journaled broker. Save the applied offset together with the view identity.",
      command: "./examples/run rust replay",
      observe: "The resumed reader recovers the missed change after the saved offset.",
      failure: "Expire or remove retained history in a disposable lab. Record the missing interval. A new snapshot restores current membership only; do not claim a complete audit until the gap is reconciled.",
      cleanup: "The launcher stops its temporary broker.",
      unqualified: "Replay is not an independent long-term archive. Volatile brokers lose history on restart.",
    },
    guarantees: `<p>Persist the applied offset with topic, partition, generation and subscription definition. <code>dseq</code> tracks continuity inside one subscription. A jump in topic offset can be normal under a filter. On <code>CURSOR_EXPIRED</code>, stop advancing, identify the missing interval and reconcile it against an independent source. A snapshot-only rebuild is current state with historical coverage lost. See <a href="#reconnect">Resume a subscription</a> and <a href="#architecture-detail/arch-journal">Journal and checkpoints</a>.</p>`,
    scaling: `<p>Checkpoint interval and retain counts are CLI flags. Compaction deletes sealed segments behind the retain floor.</p>`,
    limits: `<p>Volatile brokers lose history on restart. Exact commit-time history requires <code>--exact-history</code>. Replay is not an independent long-term archive.</p>`,
  },
  "use-collab": {
    title: "Collaborative app state",
    problem: "Several clients edit the same keyed documents and need the current value plus later changes.",
    examples: ["Shared incident board where several operators edit the status of the same incidents", "Multi-user runbook whose readers see the current steps and later edits", "Team planning board with one document per card and stale edits rejected by version"],
    diagram: topo("collab", "Each client publishes a document at a key and subscribes to the same topic. The broker keeps the latest document per key and fans changes to the other clients.", "0 0 720 220",
      box(24, 28, 140, 44, "Client A") + box(24, 148, 140, 44, "Client C") +
      box(270, 88, 180, 56, "Topic docs") +
      box(540, 28, 150, 44, "Client B") + box(540, 148, 150, 44, "Client D") +
      arrow("collab", "M164 50 H270 V100", "PUBLISH", 210, 42) +
      arrow("collab", "M450 104 H540 V50", "deltas", 500, 42) +
      arrow("collab", "M540 170 H450 V128", "PUBLISH", 500, 186) +
      arrow("collab", "M270 128 H164 V170", "deltas", 210, 186)),
    topics: `<p>Topic per document collection. Key is the document id. Use <code>expectedVersion</code> to reject stale writes.</p>`,
    config: "cargo run --locked -p volts-broker --bin volts-broker -- --ws-bind 127.0.0.1:9000 --admin-bind 127.0.0.1:9100",
    client: { label: "TypeScript", code: `await session.subscribe("room", "docs");
await session.send({ op: "PUBLISH", rid: "edit-1", topic: "docs", key: "note-1", expectedVersion: "1", data: { text: "hello" } });` },
    recipe: {
      precondition: "Start a disposable loopback broker. Two clients read the same base version.",
      command: "cargo run --locked -p volts-broker --bin volts-broker -- --ws-bind 127.0.0.1:9000 --admin-bind 127.0.0.1:9100",
      observe: "The first guarded write applies. The second write from the same version is rejected. Fetch the current version before merging.",
      failure: "A <code>versionHint</code> inside the document is ordinary data and cannot enforce concurrency. Use <code>expectedVersion</code> on the command.",
      cleanup: "Stop the broker.",
      unqualified: "Volts does not merge concurrent edits. Last accepted write wins unless the client sends a version guard.",
    },
    guarantees: `<p>Per-key last write, snapshot then deltas. See <a href="#guarantees">Guarantees and limits</a>.</p>`,
    scaling: `<p>Filter subscriptions per room. Persist with <code>--data-dir</code> if the room must survive restart.</p>`,
    limits: `<p>Volts does not merge concurrent edits. Last accepted write wins unless the client sends <code>expectedVersion</code> or uses a transaction.</p>`,
  },
};

const generated = JSON.parse(await read("website/data/generated-pages.json"));
const roadmapData = await loadRoadmap(root);
let index = await read("website/index.html");
index = index.replace(/<span class="brand-version">v0\.2\.0<\/span>/, '<span class="brand-version">v0.3.0</span>');
index = index.replace(/<span>Docs v0\.2\.0<\/span>/, "<span>Docs v0.3.0</span>");
index = index.replaceAll('href="https://volts.ethantaubman.com/llms.txt"', 'href="llms.txt"');
index = index.replaceAll('href="https://volts.ethantaubman.com/llms-full.txt"', 'href="llms-full.txt"');
index = index.replace(/\n?<meta name="robots" content="noindex"\/>/, "");
if (process.env.PREVIEW === "1") {
  index = index.replace("<head>", '<head>\n<meta name="robots" content="noindex"/>');
}

const pageStarts = [...index.matchAll(/<section class="(?:page|recovery) /g)].map((m) => m.index);
const footerAt = index.indexOf("<footer>");
const extracted = {};
for (let i = 0; i < pageStarts.length; i++) {
  const chunk = index.slice(pageStarts[i], i + 1 < pageStarts.length ? pageStarts[i + 1] : footerAt);
  const key = chunk.match(/data-key="([^"]+)"/)[1];
  extracted[key] = chunk.trim();
}

const proseFixes = [
  ["An reading book as of a cut", "A snapshot of current rows as of a cut"],
  ["FIFO reading per session", "FIFO order per session"],
  ["use single config for string literals", "use single quotes for string literals"],
  ["returns items in request reading", "returns items in request order"],
  ["The reply keeps request reading.", "The reply keeps request order."],
  ["The topic owner sensors writes to one topic.", "The topic owner serializes writes to one topic."],
  ["Deterministic sort-reading stability", "Deterministic sort-order stability"],
  ["An reading can survive", "A document can survive"],
  ["An reading reaches offset 50.", "A write reaches offset 50."],
  ["replace a online sensor", "replace an online sensor"],
  ["finish a online sensor", "finish an online sensor"],
  ["For an indicative reading,", "When the reader only needs the latest value,"],
  ["site.state", "desk.state"],
  ["then every later change in order.", "then later matching changes for that subscription. Filtering, conflation and a dropping consumer can omit frames."],
  ['<a href="#roadmap/roadmap-v020">Stretch goals</a>', '<a href="#performance/scorecard">WSL2 scorecard</a>'],
  ['Tagged releases are listed on the <a href="#roadmap">roadmap</a>.', 'Tagged releases are listed on the <a href="#changelog">changelog</a>.'],
];

function normalizeChunk(chunk, key) {
  if (key && key !== "home") chunk = chunk.replace(/<div class="eyebrow caps">[\s\S]*?<\/div>/, eyebrow(key));
  for (const [from, to] of proseFixes) chunk = chunk.replaceAll(from, to);
  return chunk;
}

function retitle(chunk, key, title) {
  chunk = chunk.replace(/<h1 tabindex="-1">[^<]*<\/h1>/, `<h1 tabindex="-1">${html(title)}</h1>`);
  if (leads[key]) chunk = chunk.replace(/<p class="lead">[\s\S]*?<\/p>/, `<p class="lead">${html(leads[key])}</p>`);
  if (starters[key]) {
    const starter = codebox(starters[key][0], starters[key][1]);
    const escaped = starter.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
    chunk = chunk.replace(new RegExp(`(?:${escaped}\\n?)+`, "g"), "");
    chunk = chunk.replace(/<h1 tabindex="-1">[^<]*<\/h1>/, (h) => `${h}\n${starter}`);
  }
  const prose = chunk.match(/<div class="prose">([\s\S]*?)<div class="pager">/);
  if (prose) {
    const toc = [...prose[1].matchAll(/<h2 id="([^"]+)">([^<]+)/g)]
      .map(([, id, text]) => `<a href="#${key}/${id}">${text.replace(/<a[\s\S]*$/, "")}</a>`).join("");
    if (toc) chunk = chunk.replace(/<aside class="toc">[\s\S]*?<\/aside>/, `<aside class="toc"><div class="caps">On this page</div>${toc}<hr/><a href="#architecture">System map →</a></aside>`);
  }
  return chunk;
}

extracted.api = extracted.api.replace(/<div class="prose">[\s\S]*?<div class="pager">/, `<div class="prose">${generated.api}</div><div class="pager">`);
extracted["architecture-detail"] = extracted["architecture-detail"].replace(/<div class="prose">[\s\S]*?<div class="pager">/, `<div class="prose">${generated.architecture}</div><div class="pager">`);
extracted.guides = extracted.guides.replace(/<div class="prose">[\s\S]*?<div class="pager">/, `<div class="prose">${generated.guides}</div><div class="pager">`);
extracted.changelog = extracted.changelog.replace(/<div class="prose">[\s\S]*?<div class="pager">/, `<div class="prose">${generated.changelog}</div><div class="pager">`);

const homeClient = `const ws = new WebSocket("ws://127.0.0.1:9000/v1/ws", "flux.json.v1");
const send = (frame) => ws.send(JSON.stringify(frame));
ws.addEventListener("open", () => send({ op: "HELLO", rid: "h1", versions: [1], client: "docs" }));
ws.addEventListener("message", ({ data }) => {
  const msg = JSON.parse(data);
  if (msg.op === "WELCOME") send({ op: "PUBLISH", rid: "p1", topic: "sensors", key: "S-1048", data: { status: "ONLINE", value: "0" } });
  if (msg.op === "ACK") { console.log(msg.level, msg.offset); ws.close(); }
});`;

const home = `<section class="page home" data-key="home" id="page-home">
<div class="docs-home">
  <h1>What is Volts?</h1>
  <section class="home-section" id="home-what" aria-labelledby="home-what-heading">
  <h2 id="home-what-heading">What it is</h2>
  <p class="lead">Volts is a Rust broker that stores the latest JSON document for each key and streams later changes to subscribers.</p>
  <p>A client publishes a keyed document. The broker keeps current state, and a journal when a data directory is set. A subscriber receives a snapshot of matching rows, then deltas.</p>
  <figure class="home-flow">
    <ol>
      <li><strong>Publishers</strong><span>PUBLISH a keyed document</span></li>
      <li class="home-flow-arrow" aria-hidden="true">→</li>
      <li><strong>Broker</strong><span>Keyed state and journal</span></li>
      <li class="home-flow-arrow" aria-hidden="true">→</li>
      <li><strong>Subscribers</strong><span>Snapshot, then deltas</span></li>
    </ol>
    <figcaption>Publishers write to the broker. Subscribers read current rows, then later changes on the same subscription.</figcaption>
  </figure>
  <ul class="home-props">
    <li>One topic holds the latest document for each key. See <a href="#concepts">Data model</a>.</li>
    <li>A snapshot subscription records a cut, then sends later <code>UPSERT</code> or <code>REMOVE</code> frames. See <a href="#read-path">Read and subscription path</a>.</li>
    <li>A <code>where</code> filter selects rows. A write that stops matching produces <code>REMOVE</code> with <code>FILTER_EXIT</code>. See <a href="#filters">Subscribe with a filter</a>.</li>
    <li>Without <code>--data-dir</code>, state lives in memory. With a data directory, the broker journals changes. See <a href="#durability">Persist state across restarts</a>.</li>
    <li>Live clients use JSON over WebSocket with subprotocol <code>flux.json.v1</code>. See <a href="#wire">WebSocket commands</a>.</li>
  </ul>
  </section>
  <section class="home-section" id="home-why" aria-labelledby="home-why-heading">
  <h2 id="home-why-heading">Why use it</h2>
  <ul>
    <li><strong>One system for current state and live changes.</strong> A snapshot plus later updates can replace a separate cache and pub/sub pair. See <a href="#use-cache">Shared-state cache</a> and <a href="#why-volts">When to use Volts</a>.</li>
    <li><strong>Snapshot-then-delta consistency.</strong> The reader stages the image until <code>SNAPSHOT_END</code>, then applies later frames from that cut. See <a href="#subscriptions">Subscribe with a snapshot</a>.</li>
    <li><strong>Filtered and query subscriptions.</strong> Each subscriber can receive matching rows, a viewport, or a negotiated query. See <a href="#filters">Subscribe with a filter</a> and <a href="#query">Query with the fluent builder</a>.</li>
    <li><strong>Journal with replay.</strong> A journaled topic can resume after a saved offset while that history remains. <code>CURSOR_EXPIRED</code> means the client must take a new snapshot. See <a href="#reconnect">Resume a subscription</a>.</li>
    <li><strong>Replication to a second host.</strong> A replica follows the primary admin listener and can be promoted after an operator fences the old writer. See <a href="#clustering">Replicate and fail over</a>.</li>
    <li><strong>Clients in this checkout.</strong> <code>examples/catalog.json</code> lists eight runnable languages: Rust, TypeScript, Python, C, C++, Java, C# and JavaScript. <code>clients/</code> also contains C, C++, C#, Go, Java, Python, TypeScript and React packages. The Rust client lives in <code>crates/volts-client</code>. See <a href="#sdks">Choose a client</a> and <a href="#examples">Run SDK examples</a>.</li>
  </ul>
  </section>
  <section class="home-section" id="home-when" aria-labelledby="home-when-heading">
  <h2 id="home-when-heading">When to use it</h2>
  <ul class="home-when">
    <li><a href="#use-live-grid">Live grid UI</a> — current rows, then later changes, including a slow tab.</li>
    <li><a href="#use-replication">Inter-host state sync</a> — the same keyed documents on a second host, with a rehearsed promotion path.</li>
    <li><a href="#use-cache">Shared-state cache</a> — the current document for a key and a stream of later changes.</li>
    <li><a href="#use-dashboards">Dashboards and metrics</a> — the latest reading per device and a live update stream.</li>
    <li><a href="#use-queues">Work queue and jobs</a> — one worker claims a job, finishes it, and acknowledges the lease.</li>
    <li><a href="#use-config">Config and feature flags</a> — the current flag document and a live update when it changes.</li>
    <li><a href="#use-replay">Event replay and audit</a> — changes after a saved offset, or a new snapshot if history expired.</li>
    <li><a href="#use-collab">Collaborative app state</a> — several clients editing the same keyed documents.</li>
  </ul>
  </section>
  <section class="home-section" id="home-when-not" aria-labelledby="home-when-not-heading">
  <h2 id="home-when-not-heading">When not to use it</h2>
  <ul>
    <li>Not a general-purpose SQL database. Admin SQL is a bounded read path. See <a href="#why-volts">When to use Volts</a> and <a href="#views">Views, joins and SQL Studio</a>.</li>
    <li>Not for documents larger than the negotiated payload limit of 262,144 bytes, or frames larger than 1,048,576 bytes. See <a href="#wire/wire-negotiated-limits">WebSocket limits</a>.</li>
    <li>Not multi-region consensus. The two-node replication path has no majority vote. Cluster crates in this checkout do not turn that example into a voting cluster. See <a href="#guarantees">Guarantees and limits</a> and <a href="#clustering">Replicate and fail over</a>.</li>
    <li>Asynchronous replica lag, with manual or guarded failover. An async replica can lag acknowledged writes. Promotion requires operator steps, including fencing the former writer. Automatic promotion is disabled by default. See <a href="#recovery">Storage and recovery</a> and <a href="#clustering">Replicate and fail over</a>.</li>
    <li>A default broker keeps state in memory and loses it on restart. <code>APPLIED</code> does not prove disk sync. See <a href="#durability">Persist state across restarts</a> and <a href="#guarantees">Guarantees and limits</a>.</li>
    <li>Cross-topic ordering is not implied. Ordering is per topic. See <a href="#guarantees">Guarantees and limits</a>.</li>
    <li>The 500-user site screen is not qualified. See <a href="#guarantees">Guarantees and limits</a>.</li>
  </ul>
  </section>
  <section class="home-section" id="home-get-started" aria-labelledby="home-get-started-heading">
  <h2 id="home-get-started-heading">Get started</h2>
  <h3 id="home-install">Install</h3>
  ${codebox("Shell", "git clone https://github.com/etaubman/volts.git\ncd volts")}
  <h3 id="home-broker">Start the broker</h3>
  ${codebox("Shell", "cargo run --locked -p volts-broker --bin volts-broker -- --ws-bind 127.0.0.1:9000 --admin-bind 127.0.0.1:9100")}
  <h3 id="home-pubsub">Publish one document</h3>
  <p>Save the following as <code>hello.mjs</code> and run <code>node hello.mjs</code> with Node.js 24 while the broker is up. Expect <code>APPLIED</code> and an offset.</p>
  ${codebox("JavaScript", homeClient)}
  <p id="home-reference">Full steps: <a href="#quickstart">Install and run</a>. Then <a href="#first-reading">Publish and subscribe</a>.</p>
  </section>
</div>
<div class="hub">${["Get started", "Use cases", "Guides", "API reference", "Architecture", "Operations", "Roadmap"].map((group) => `<section class="hub-group"><h3>${group}</h3>${chapters.filter((c) => c[1] === group && c[0] !== "home").map((c) => `<a href="#${c[0]}">${html(c[2])}<span>→</span></a>`).join("")}</section>`).join("")}</div>
<div class="paper-index"><h2>Contents</h2>${chapters.filter((c) => c[0] !== "home").map((c, i) => `<a href="#${c[0]}"><b>${String(i + 1).padStart(2, "0")}</b>${html(c[2])}</a>`).join("")}</div>
</section>`;

const newPages = {
  roadmap: renderRoadmapBody(roadmapData),
  "whats-new": `${codebox("Shell", "git log v0.2.0..v0.3.0 --oneline")}
<p class="lead">Changes in <a href="https://github.com/etaubman/volts/releases/tag/v0.3.0">v0.3.0</a> since tag v0.2.0. The <a href="#changelog">changelog</a> has the release notes.</p>
<h2 id="whats-new-shipped">Shipped capabilities<a class="anchor" href="#whats-new/whats-new-shipped">#</a></h2>
<p>v0.3.0 adds opt-in SBE and Protobuf broker codecs (#552), all off unless the broker is built with <code>native-codecs</code> and started with the codec flags. JSON remains the default wire protocol. The console gains subscription isolation, live filter preview, pin-and-compare, recipe checks, topic streaming to shell tools, starter exports, schema review, symbol lists, declared-schema inspection and qualification tests (#556–#567). Eight SDKs share a live JSON conformance suite and streaming session entry points (#583–#598). VOLTS Connect adds offline plan inspection (#565), authenticated operations with durable replay (#569) and runtime fencing fixes (#568). See <a href="#changelog">Changelog</a>.</p>
<p>v0.2.0 added five Desk Performance broker switches, all off by default, and VOLTS Connect F00–F06 in a separate <code>connect/</code> workspace.</p>
<h2 id="whats-new-docs">New documentation<a class="anchor" href="#whats-new/whats-new-docs">#</a></h2>
<p>This guide added query, use-case and architecture pages after the tag. Those pages describe the checkout, not a new product release.</p>
<h2 id="whats-new-gates">Remaining qualification<a class="anchor" href="#whats-new/whats-new-gates">#</a></h2>
<p>The paired performance gate, 500-user screen and 24-hour soak remain open. See <a href="#changelog">Changelog</a>.</p>
<h2 id="whats-new-query">Query builders<a class="anchor" href="#whats-new/whats-new-query">#</a></h2>
<p><a href="#query-builders">Query builders</a> · <a href="#query">Query with the fluent builder</a> · <a href="#examples/typescript-query">TypeScript query example</a></p>
<h2 id="whats-new-dx">Negotiated application APIs<a class="anchor" href="#whats-new/whats-new-dx">#</a></h2>
<p><a href="#views">Views, joins and SQL Studio</a> · <a href="#api">API reference</a> · <a href="#changelog">Changelog</a></p>
<h2 id="whats-new-use">Use cases<a class="anchor" href="#whats-new/whats-new-use">#</a></h2>
<p><a href="#use-cases">Use cases</a></p>`,
  query: `${codebox("TypeScript", `const page = await topic.query().where(eq("status", { type: "string", value: "ONLINE" }))
  .select("status", "value").orderBy("value", "desc").limit(20).get(20);`)}
<p class="lead">TypeScript <code>Topic.query()</code> returns a fluent <code>Query</code>. Other SDKs send a JSON plan.</p>
<h2 id="query-run">Run the example<a class="anchor" href="#query/query-run">#</a></h2>
${codebox("Shell", "./examples/run typescript query")}
<p>See <a href="#query-builders">Query builders</a> and <a href="#examples/python-query">Python</a> or <a href="#examples/rust-query">Rust</a>.</p>`,
  "query-builders": `${codebox("TypeScript", `topic.query().where(eq("status", { type: "string", value: "ONLINE" })).select("status").orderBy("value", "desc").limit(20)`)}
<p class="lead">Each builder method below exists on TypeScript <code>Query</code>. Plan-based clients send the same fields as JSON.</p>
<h2 id="qb-typescript">TypeScript Query<a class="anchor" href="#query-builders/qb-typescript">#</a></h2>
<div class="tablewrap"><table><thead><tr><th>Method</th><th>Plan field</th></tr></thead><tbody>
<tr><td><code>where(filter)</code></td><td><code>filter</code></td></tr>
<tr><td><code>select(...fields)</code></td><td><code>select</code></td></tr>
<tr><td><code>orderBy(field, dir)</code></td><td><code>sort</code></td></tr>
<tr><td><code>limit(n)</code></td><td><code>limit</code></td></tr>
<tr><td><code>bind(params)</code></td><td>named parameters</td></tr>
<tr><td><code>get / pages / asOf / asOfTime</code></td><td>paging and history</td></tr>
<tr><td><code>watch</code></td><td><code>SUBSCRIBE_QUERY</code></td></tr>
<tr><td><code>sql(topic, statement, fields)</code></td><td>local SELECT helper</td></tr>
</tbody></table></div>
<p>Runnable programs: <a href="#examples/typescript-query">TypeScript</a>, <a href="#examples/python-query">Python</a>, <a href="#examples/rust-query">Rust</a>.</p>
<h2 id="qb-joins">Joins, views and SQL Studio<a class="anchor" href="#query-builders/qb-joins">#</a></h2>
<p><code>Topic.join</code>, <code>Topic.aggregate</code>, <code>Topic.window</code> and admin <code>POST /admin/v1/sql</code> are documented on <a href="#views">Views, joins and SQL Studio</a>.</p>
<h2 id="qb-other">Other clients<a class="anchor" href="#query-builders/qb-other">#</a></h2>
<p>Python <code>Topic.pages</code>, Rust <code>Topic::query</code>, Go <code>Query.Pages</code>, Java <code>Topic.query</code> and C# <code>PagesAsync</code> take a plan object. They are not fluent builders.</p>`,
  sizing: `${codebox("Shell", `cargo build --release --locked -p volts-broker --bin volts-broker --bin volts_stress_bench
target/release/volts_stress_bench --quick`)}
<p class="lead">Size a host from measured RSS, then from the memory-profile bounds. The 512-byte constant is a retention estimate, not a resident document size.</p>
<h2 id="sizing-host">Recorded host<a class="anchor" href="#sizing/sizing-host">#</a></h2>
<div class="tablewrap"><table><thead><tr><th>Item</th><th>Recorded value</th><th>Source</th></tr></thead><tbody>
<tr><td>Host</td><td>Intel Core i9-13900KF, 32 GiB RAM, NVMe, WSL2</td><td><a href="https://github.com/etaubman/volts/blob/main/docs/operations/wsl2-performance.md">WSL2 results</a></td></tr>
<tr><td>Guest CPUs</td><td>28 logical CPUs in 14 pairs</td><td><a href="#configuration/hardware">Hardware tuning</a></td></tr>
<tr><td>Broker workers in the sustained run</td><td>5</td><td><a href="https://github.com/etaubman/volts/blob/main/docs/operations/subscriber-scaling.md">Scaling protocol</a></td></tr>
<tr><td>Memory profile in that run</td><td><code>desktop-8g</code></td><td><a href="https://github.com/etaubman/volts/blob/main/docs/operations/wsl2-performance.md">WSL2 results</a></td></tr>
</tbody></table></div>
<p>Published numbers come from WSL2 on that single desktop. On bare metal or a cloud instance, virtualized disk and fsync cost, NIC latency, CPU frequency and noisy neighbors can change the result. Those effects are not measured in this checkout.</p>
<h2 id="sizing-method">Method<a class="anchor" href="#sizing/sizing-method">#</a></h2>
<div class="tablewrap"><table><thead><tr><th>Quantity</th><th>Formula or recorded value</th><th>Kind</th></tr></thead><tbody>
<tr><td>Messages per second</td><td>Volatile 1 reader 1,004,045 writes/s; journaled 1 reader 541,729 writes/s; 10 readers at 200,000 writes/s scheduled</td><td>Measured. <a href="#performance/scorecard">WSL2 scorecard</a></td></tr>
<tr><td>Latency</td><td>Delivery p99 124 µs with 1 reader and 256 µs with 10 readers at 200,000 writes/s</td><td>Measured. <a href="#performance/scaling">Subscriber scaling</a></td></tr>
<tr><td>Bytes per key</td><td><code>BYTES_PER_RETENTION_ENTRY = 512</code> estimated bytes per retained oracle row. This constant sizes the retention budget. It does not measure resident document size.</td><td>Code constant. <a href="https://github.com/etaubman/volts/blob/main/crates/volts-model/src/memory_profile.rs#L5">Memory profile</a></td></tr>
<tr><td>RAM</td><td>Start from idle <code>gauges.processRssBytes</code>, then add measured deltas for keys, retained history, live queues, catch-up and WAL. See the worksheet below.</td><td>Measured on the target host. Profile limits are bounds, not RSS.</td></tr>
<tr><td>Journal growth</td><td>bytes/write = 8 + encoded record payload. Segment header is 48 bytes. Runtime rotation is 8 MiB unless <code>VOLTS_WAL_SEGMENT_BYTES</code> overrides it (minimum 4,096). Compaction deletes whole sealed segments. Keep <code>--checkpoint-retain</code> checkpoints until compaction.</td><td>Format from <a href="#architecture-detail/arch-journal">Journal, checkpoints, compaction</a>. Bytes per write for the published run are not recorded</td></tr>
<tr><td>Disk IOPS</td><td>No IOPS figure is recorded. The host disk was NVMe</td><td>Unmeasured. Run the journaled scorecard cases on the target disk</td></tr>
<tr><td>Network</td><td>Published runs used WSL2 loopback. No NIC bandwidth figure is recorded</td><td>Unmeasured. Run <code>volts_stress_bench</code> on the target network</td></tr>
<tr><td>File descriptors</td><td>No nofile or ulimit setting is documented in this checkout</td><td>Unmeasured</td></tr>
</tbody></table></div>
<p><code>ci_defaults()</code> budget is 512 MiB, 8,192 retained entries, 256 queue slots, 64 MiB snapshot catch-up, 8 MiB WAL segments. <code>desktop_8g()</code> budget is 8,192 MiB, 2,000,000 retained entries, 256 MiB replay bytes per topic, 65,536 queue slots, 512 MiB snapshot catch-up, 8 MiB WAL segments. Source: <a href="https://github.com/etaubman/volts/blob/main/docs/CONFIG_REFERENCE.md">Config reference</a> and <a href="https://github.com/etaubman/volts/blob/main/crates/volts-model/src/memory_profile.rs">memory_profile.rs</a>.</p>
<p><a href="https://github.com/etaubman/volts/blob/main/docs/REQUIREMENTS.md">Requirements</a> gives a requirements calculation, not a measurement: a 512-byte payload at 10,000/s is 442.368 GB of raw payload per 24 hours.</p>
<h2 id="sizing-worksheet">Sizing worksheet<a class="anchor" href="#sizing/sizing-worksheet">#</a></h2>
<p>Treat each row as reserved, bounded or estimated. None of the profile constants is a substitute for <code>gauges.processRssBytes</code>.</p>
<div class="tablewrap"><table><thead><tr><th>Component</th><th>What to record</th><th>Kind</th></tr></thead><tbody>
<tr><td>Idle RSS</td><td>Start the broker with the intended profile and no load. Read <code>gauges.processRssBytes</code> from <code>GET /metrics</code>.</td><td>Measured</td></tr>
<tr><td>Current state</td><td>Hold history fixed and add keys. Record the RSS delta. Do not multiply keys by 512 and call the product RSS.</td><td>Measured delta. 512 bytes is the retention-entry estimate.</td></tr>
<tr><td>Replay retention</td><td>Hold key count fixed and add retained changes up to <code>volatile_retention_entries</code> or <code>volatile_retention_bytes</code>.</td><td>Bounded by the profile. Measure the RSS delta.</td></tr>
<tr><td>Queued references and shared payloads</td><td><code>delivery_queue_capacity</code> is a slot bound: 256 on <code>ci_defaults</code>, 65,536 on <code>desktop-8g</code>. Live occupancy and sharing are not recorded here.</td><td>Bounded slots. Measure backlog separately.</td></tr>
<tr><td>Simultaneous catch-up</td><td><code>snapshot_catchup_bytes</code> is 64 MiB by default and 512 MiB on <code>desktop-8g</code>. Record peak RSS while several snapshots or bookmark replays run together.</td><td>Bounded hold. Peak RSS is measured.</td></tr>
<tr><td>WAL</td><td>Both named profiles rotate at 8 MiB. <code>VOLTS_WAL_SEGMENT_BYTES</code> can override that, with a 4,096-byte minimum. Disk growth is separate from RSS.</td><td>Rotation threshold. Disk bytes are measured on the target volume.</td></tr>
</tbody></table></div>
<p>Sensitivity sketch, labeled as hypothetical: 100 subscribers × 65,536 <code>desktop-8g</code> slots × a 512-byte retention-entry estimate equals 3,355,443,200 bytes (3.125 GiB) of unshared, fully occupied payloads. That product cannot predict RSS. Allocation, sharing and actual occupancy are unmeasured in this checkout.</p>
<p>Target-host procedure: vary key count with history fixed, then history with keys fixed. Record RSS deltas and peak recovery RSS. Validate one per-subscriber backlog at realistic occupancy before extrapolating. Repeat the journaled cases on the target disk.</p>
<h2 id="sizing-dev">Dev laptop<a class="anchor" href="#sizing/sizing-dev">#</a></h2>
<div class="tablewrap"><table><thead><tr><th>Item</th><th>Value</th></tr></thead><tbody>
<tr><td>CPU</td><td>Estimate. No laptop measurement is recorded. Start with the default worker count and run <code>volts_stress_bench --quick</code>.</td></tr>
<tr><td>RAM</td><td>Use <code>ci_defaults</code> 512 MiB logical budget. Confirm with <code>gauges.processRssBytes</code> and the worksheet above.</td></tr>
<tr><td>Disk</td><td>Volatile mode needs no journal disk. Journaled mode: no IOPS figure is recorded.</td></tr>
<tr><td>Network</td><td>Loopback is enough for a local broker. No bandwidth figure is recorded.</td></tr>
<tr><td>Memory profile</td><td>Default CLI profile, or <code>ci_defaults</code> limits when no <code>desktop-8g</code> preset is selected.</td></tr>
<tr><td>Flags</td><td><code>--ws-bind 127.0.0.1:9000 --admin-bind 127.0.0.1:9100</code></td></tr>
</tbody></table></div>
<h2 id="sizing-live-grid">Live grid UI<a class="anchor" href="#sizing/sizing-live-grid">#</a></h2>
<div class="tablewrap"><table><thead><tr><th>Item</th><th>Value</th></tr></thead><tbody>
<tr><td>CPU</td><td>Recorded run used 5 broker workers. Broker CPU was 370% at 1 subscriber and 436% at 10 subscribers. <a href="https://github.com/etaubman/volts/blob/main/docs/operations/subscriber-scaling.md">Scaling protocol</a>. <a href="https://github.com/etaubman/volts/blob/main/docs/operations/wsl2-performance.md">WSL2 results</a>. Estimate any other core count by repeating the scaling recipe.</td></tr>
<tr><td>RAM</td><td>Use the worksheet above. <code>desktop-8g</code> bounds each delivery queue at 65,536 slots. The 512-byte constant estimates a retention entry.</td></tr>
<tr><td>Disk</td><td>Volatile unless the grid must survive restart. No IOPS figure is recorded.</td></tr>
<tr><td>Network</td><td>Recorded path was loopback. Estimate egress ≈ writes/s × subscribers × frame bytes, then measure.</td></tr>
<tr><td>Memory profile</td><td><code>desktop-8g</code></td></tr>
<tr><td>Flags</td><td><code>--memory-profile desktop-8g</code>. Add <code>--data-dir</code> only for a durable grid.</td></tr>
</tbody></table></div>
<h2 id="sizing-replica">Inter-host sync with a replica<a class="anchor" href="#sizing/sizing-replica">#</a></h2>
<div class="tablewrap"><table><thead><tr><th>Item</th><th>Value</th></tr></thead><tbody>
<tr><td>CPU</td><td>Estimate. No two-host CPU measurement is recorded.</td></tr>
<tr><td>RAM</td><td>Measure each host with the worksheet above. Replica lag bytes are reported as <code>gauges.replicaLagBytes</code>.</td></tr>
<tr><td>Disk</td><td>Both hosts need <code>--data-dir</code>. No replica disk IOPS figure is recorded.</td></tr>
<tr><td>Network</td><td>No cross-host bandwidth or latency figure is recorded. Cross-host HA is not qualified in the v0.1.4 notes.</td></tr>
<tr><td>Memory profile</td><td><code>desktop-8g</code> on the recorded single-host runs. Replica runs should use the same profile until measured otherwise.</td></tr>
<tr><td>Flags</td><td>Primary: <code>--data-dir</code>. Replica: <code>--data-dir</code> and <code>--replicate-from</code>. Optional <code>--replication-sync-ack</code>.</td></tr>
</tbody></table></div>
<h2 id="sizing-cache">Shared-state cache<a class="anchor" href="#sizing/sizing-cache">#</a></h2>
<div class="tablewrap"><table><thead><tr><th>Item</th><th>Value</th></tr></thead><tbody>
<tr><td>CPU</td><td>Estimate from the volatile scorecard: 1,004,045 writes/s with one reader on the recorded host. <a href="#performance/scorecard">WSL2 scorecard</a>.</td></tr>
<tr><td>RAM</td><td>Use the worksheet above. Add journal disk only if <code>--data-dir</code> is set. The 512-byte constant estimates a retention entry.</td></tr>
<tr><td>Disk</td><td>None for a volatile cache. Durable cache: no IOPS figure is recorded.</td></tr>
<tr><td>Network</td><td>No service-to-service bandwidth figure is recorded.</td></tr>
<tr><td>Memory profile</td><td><code>desktop-8g</code> for the recorded desktop runs; default profile for a small cache.</td></tr>
<tr><td>Flags</td><td><code>--memory-profile desktop-8g</code>. Add <code>--data-dir</code> to persist.</td></tr>
</tbody></table></div>
<h2 id="sizing-dashboards">High-rate dashboards and metrics<a class="anchor" href="#sizing/sizing-dashboards">#</a></h2>
<div class="tablewrap"><table><thead><tr><th>Item</th><th>Value</th></tr></thead><tbody>
<tr><td>CPU</td><td>Recorded: 200,000 writes/s with 10 readers, broker CPU 436%. Five broker workers. <a href="#performance/scaling">Subscriber scaling</a>. <a href="https://github.com/etaubman/volts/blob/main/docs/operations/wsl2-performance.md">WSL2 results</a>.</td></tr>
<tr><td>RAM</td><td>Use the worksheet above. Ten readers were the largest published subscriber count. <a href="#performance/scaling">Subscriber scaling</a>.</td></tr>
<tr><td>Disk</td><td>Volatile in the latency run. Journaled 10-reader throughput was 409,338 writes/s. No IOPS figure is recorded. <a href="#performance/scorecard">WSL2 scorecard</a>.</td></tr>
<tr><td>Network</td><td>2,000,000 deliveries/s across ten readers on loopback. <a href="#why-volts">When to use Volts</a>. No NIC figure is recorded.</td></tr>
<tr><td>Memory profile</td><td><code>desktop-8g</code></td></tr>
<tr><td>Flags</td><td><code>--memory-profile desktop-8g</code>. Use <code>SUBSCRIBE.slowClient</code> for slow dashboards.</td></tr>
</tbody></table></div>
<h2 id="sizing-queue">Work queue<a class="anchor" href="#sizing/sizing-queue">#</a></h2>
<div class="tablewrap"><table><thead><tr><th>Item</th><th>Value</th></tr></thead><tbody>
<tr><td>CPU</td><td>Estimate. No named-queue throughput measurement is recorded.</td></tr>
<tr><td>RAM</td><td>Use the worksheet above. Named-queue occupancy is not recorded. Measure <code>gauges.processRssBytes</code>.</td></tr>
<tr><td>Disk</td><td>Named queues require <code>--data-dir</code>. No queue IOPS figure is recorded.</td></tr>
<tr><td>Network</td><td>No queue bandwidth figure is recorded.</td></tr>
<tr><td>Memory profile</td><td><code>desktop-8g</code> if the host matches the recorded desktop; otherwise measure.</td></tr>
<tr><td>Flags</td><td><code>--data-dir</code>, <code>--auth-file</code>, <code>--work-queues</code>.</td></tr>
</tbody></table></div>
<h2 id="sizing-replay">Event replay with a large journal<a class="anchor" href="#sizing/sizing-replay">#</a></h2>
<div class="tablewrap"><table><thead><tr><th>Item</th><th>Value</th></tr></thead><tbody>
<tr><td>CPU</td><td>Recorded memory replay 6,008,043 messages/s, or 1,609,616/s with client validation. <a href="https://github.com/etaubman/volts/blob/main/docs/operations/wsl2-performance.md">WSL2 results</a>.</td></tr>
<tr><td>RAM</td><td>Use the worksheet above. <code>desktop-8g</code> snapshot catch-up is bounded at 512 MiB. Record peak recovery RSS.</td></tr>
<tr><td>Disk</td><td>Journal bytes ≈ writes × (8 + payload) plus retained checkpoints. No IOPS figure is recorded. Defaults: <code>--checkpoint-interval-secs 30</code>, <code>--checkpoint-every-commits 5000</code>, <code>--checkpoint-retain 2</code>. <a href="https://github.com/etaubman/volts/blob/main/crates/volts-broker/src/main.rs#L43">Broker CLI</a>.</td></tr>
<tr><td>Network</td><td>Replay delivery rate above is loopback. No WAN figure is recorded.</td></tr>
<tr><td>Memory profile</td><td><code>desktop-8g</code></td></tr>
<tr><td>Flags</td><td><code>--data-dir</code>, <code>--exact-history</code>, checkpoint flags above.</td></tr>
</tbody></table></div>
<h2 id="sizing-measure">Measure your own workload<a class="anchor" href="#sizing/sizing-measure">#</a></h2>
<ol>
<li>Build the broker and stress client.</li>
<li>Run a quick smoke test, then the scenario that matches the profile.</li>
<li>Record host, memory profile, receipt level, payload size, subscriber count and <code>gauges.processRssBytes</code>.</li>
<li>Vary key count with history fixed, then history with keys fixed. Record RSS deltas and peak recovery RSS.</li>
<li>Measure one subscriber backlog at realistic occupancy before extrapolating queue cost.</li>
<li>Repeat the journaled cases on the target disk before choosing IOPS or capacity.</li>
</ol>
${codebox("Shell", `cargo build --release --locked -p volts-broker --bin volts-broker --bin volts_stress_bench
target/release/volts_stress_bench --quick
target/release/volts_stress_bench --scenarios 'ramp*' --memory-profile desktop-8g --json target/stress.json
target/release/volts_stress_bench --scenarios 'payload*' --json target/payload.json
target/release/volts_stress_bench --scenarios 'fanout*' --json target/fanout.json
python3 -B scripts/roadmap_bench.py --base "$BASELINE_BROKER" --candidate target/release/volts-broker --client target/release/volts_stress_bench --out sizing-run --seconds 30 --rounds 3 --cases v10 j10 p1 p10 replay`)}
<p>Commands come from <a href="https://github.com/etaubman/volts/blob/main/docs/PERFORMANCE_BENCHMARKS.md">Benchmark notes</a> and <a href="https://github.com/etaubman/volts/blob/main/docs/operations/subscriber-scaling.md">Scaling protocol</a>. <code>roadmap_bench.py</code> paired mode also expects <code>--base</code>.</p>`,
  latency: `${codebox("Shell", `cargo build --release --locked -p volts-broker --bin volts-broker --bin volts_stress_bench
target/release/volts_stress_bench --scenarios 'ramp.volatile.1sub' --subs 1 --modes volatile --steps 10000,200000 --step-secs 30`)}
<p class="lead">End-to-end delivery stages, recorded WSL2 percentiles, and what remains unmeasured.</p>
<h2 id="latency-host">Recorded method<a class="anchor" href="#latency/latency-host">#</a></h2>
<p>Latency starts at the scheduled send time and ends at subscriber receipt. The sustained scaling run used four publishers, a 16,384-request window per publisher, one volatile topic, WSL2 loopback and an i9-13900KF host. Eighteen trials covered subscriber counts 1, 2, 4, 5, 8 and 10 in three run orders. Those trials recorded 108 million acknowledged writes and 540 million deliveries. The three ten-reader trials contributed 180 million deliveries. Median p99 was 124 µs with one reader and 256 µs with ten. The later 30 Dec scorecard, the failed 31 Dec paired gate and the unqualified 500-user screen are separate workloads. See <a href="#performance/scaling">Subscriber scaling</a>.</p>
<div class="tablewrap"><table><thead><tr><th>Subscribers</th><th>Median p99</th><th>Median worst p99.9</th><th>Source</th></tr></thead><tbody>
<tr><td>1</td><td>124 µs</td><td>236 µs</td><td><a href="#performance/scaling">Subscriber scaling</a></td></tr>
<tr><td>10</td><td>256 µs</td><td>392 µs</td><td><a href="#performance/scaling">Subscriber scaling</a></td></tr>
</tbody></table></div>
<p>No desk-soak p50/p99 is recorded in this checkout. The 24-hour soak was not run. Console p50/p99 values are derived from mean queue delay and are not measured percentiles. See <a href="#monitoring">Health and metrics</a>.</p>
<h2 id="latency-stages">Path stages<a class="anchor" href="#latency/latency-stages">#</a></h2>
<div class="tablewrap"><table><thead><tr><th>Stage</th><th>What is recorded</th></tr></thead><tbody>
<tr><td>Client encode</td><td>Estimate. No encode-only percentile is published. Measure with <code>volts_stress_bench --scenarios 'payload*'</code>.</td></tr>
<tr><td>Network hop</td><td>Published runs used WSL2 loopback. WAN hop time is not recorded.</td></tr>
<tr><td>Session validation</td><td>Estimate. No isolated validation percentile is published.</td></tr>
<tr><td>Topic owner commit</td><td>Included in the end-to-end p99 above. Raw publish throughput was 1,019,361 writes/s with 0 readers. <a href="#performance/scorecard">WSL2 scorecard</a>.</td></tr>
<tr><td>Journal append and fsync</td><td>Journaled 1-reader throughput was 541,729 writes/s with WRITTEN receipts and background sync. Volatile 1-reader throughput was 1,004,045 writes/s. <a href="#performance/scorecard">WSL2 scorecard</a>. No fsync p99 is published. A strict DURABLE receipt requires a completed sync.</td></tr>
<tr><td>Replication ack</td><td>Async replication is the default. <code>--replication-sync-ack</code> waits up to <code>--replication-sync-timeout-ms</code> (default 1000) for one replica journal write. <a href="https://github.com/etaubman/volts/blob/main/crates/volts-broker/src/main.rs#L70">Broker CLI</a>. No sync-versus-async latency figure is published.</td></tr>
<tr><td>Fan-out</td><td>In the sustained scaling workload, ten readers at 200,000 writes/s delivered 2,000,000 updates/s. Median p99 rose from 124 µs to 256 µs. The three ten-reader trials delivered 180 million updates. <a href="#performance/scaling">Subscriber scaling</a>.</td></tr>
<tr><td>Conflation</td><td>A conflated subscriber can skip intermediate values. No conflation latency percentile is published.</td></tr>
<tr><td>Backpressure</td><td>First archived window sweep (<code>sweep=window</code>, <code>wait=timer</code>): median p99 93.478 ms at limit 2,048 and 7.556 ms at limit 128. A later wake-up sweep is a separate experiment; its 128-request timer baseline is 7.393 ms. See <a href="#performance/performance-window">Performance</a>.</td></tr>
<tr><td>Subscriber decode</td><td>Replay with client validation was 1,609,616 messages/s, versus 6,008,043/s through the end marker. <a href="https://github.com/etaubman/volts/blob/main/docs/operations/wsl2-performance.md">WSL2 results</a>. That is throughput, not a decode percentile.</td></tr>
</tbody></table></div>
<h2 id="latency-scale">Document size and subscriber count<a class="anchor" href="#latency/latency-scale">#</a></h2>
<div class="tablewrap"><table><thead><tr><th>Factor</th><th>Recorded result</th></tr></thead><tbody>
<tr><td>Subscriber count 1 to 10</td><td>Median p99 rose from 124 µs to 256 µs. <a href="#performance/scaling">Subscriber scaling</a>. Counts 3, 6, 7 and 9 were not measured. Do not infer beyond 10 from that budget.</td></tr>
<tr><td>Document size</td><td>The stress client has <code>payload.256b</code>, <code>payload.1kb</code>, <code>payload.4kb</code> and <code>payload.16kb</code>. No payload-size latency table is published in this checkout. Run <code>target/release/volts_stress_bench --scenarios 'payload*'</code>.</td></tr>
</tbody></table></div>
<p>Measure a new path with the command at the top of this page, then read worst-reader p99 from the JSON report.</p>`,
  "use-cases": `<p class="lead">Each page is a deployment pattern with real flags, client calls and limits.</p>
<h2 id="use-cases-index">Patterns<a class="anchor" href="#use-cases/use-cases-index">#</a></h2>
<div class="use-grid">${Object.entries(useCases).map(([id, item]) => `<a class="use-card" href="#${id}"><svg class="use-thumb-svg" role="img" aria-label="${html(item.title)} topology" viewBox="0 0 360 120" width="360" height="120">${thumbs[id]}</svg><strong>${html(item.title)}</strong><span>${html(item.problem)}</span><ul class="use-examples">${item.examples.map((example) => `<li>${html(example)}</li>`).join("")}</ul></a>`).join("")}</div>`,
  "why-volts": `<p class="lead">Use Volts when a client needs the current keyed document and later changes on one subscription.</p>
<h2 id="why-volts-select">Choose the primitive<a class="anchor" href="#why-volts/why-volts-select">#</a></h2>
<p>Start from the reader’s job. A keyed snapshot plus live updates is the default. Then ask which extra obligation the client has.</p>
<div class="tablewrap"><table class="gap-compare-table"><thead><tr><th>If the client needs</th><th>Use</th><th>Proof to collect</th></tr></thead><tbody>
<tr><td data-label="If the client needs">A live table of current rows</td><td data-label="Use"><a href="#use-live-grid">Live grid UI</a> with a filtered snapshot, then deltas</td><td data-label="Proof to collect">SNAPSHOT_END, then UPSERT or REMOVE FILTER_EXIT for the watched key</td></tr>
<tr><td data-label="If the client needs">Every change after a saved position</td><td data-label="Use"><a href="#use-replay">Event replay and audit</a> from generation and offset</td><td data-label="Proof to collect">The missed interval returns, or CURSOR_EXPIRED forces a recorded gap</td></tr>
<tr><td data-label="If the client needs">One worker to own a job</td><td data-label="Use"><a href="#use-queues">Work queue and jobs</a> with a lease</td><td data-label="Proof to collect">Empty claim, one lease, complete after the handler effect</td></tr>
<tr><td data-label="If the client needs">A current flag or document</td><td data-label="Use"><a href="#use-cache">Shared-state cache</a> or <a href="#use-config">Config and feature flags</a></td><td data-label="Proof to collect">Snapshot, live update, and expectedVersion rejection of a stale edit</td></tr>
</tbody></table></div>
<p>Compare required integration work, not a single-host delivery number. A queue, a cache and a SQL database can each solve one of those jobs. Combining a current filtered image with later changes on one subscription is the handover Volts records at the cut. See <a href="#read-path">Read and subscription path</a>.</p>
<h2 id="why-volts-delivers">What this broker provides<a class="anchor" href="#why-volts/why-volts-delivers">#</a></h2>
<ul>
<li><strong>Snapshot then live stream.</strong> One subscription emits <code>SNAPSHOT_BEGIN</code>, <code>ROWS</code>, <code>SNAPSHOT_END</code>, then later <code>UPSERT</code> or <code>REMOVE</code> frames.</li>
<li><strong>Filtered fan-out.</strong> Each subscriber receives rows that match its predicate. Admin SQL is a separate bounded read.</li>
<li><strong>Replay from a saved position.</strong> Journaled topics can resume after the last processed offset while history remains.</li>
</ul>
<p>Negotiated application commands are opt-in. Local acceptance evidence is incomplete. See <a href="#guarantees">Guarantees and limits</a>.</p>
<h2 id="why-volts-measured">Measured delivery on WSL2<a class="anchor" href="#why-volts/why-volts-measured">#</a></h2>
<p class="ack-boundary"><strong>APPLIED</strong> acknowledges application of the write. Disk sync may still be pending. The figures measure delivery to subscribers on one host. They exclude WAN transit and GUI rendering.</p>
<div class="scoreboard"><div><b>200,000</b><span>Scheduled writes/s</span></div><div><b>2,000,000</b><span>Deliveries/s across ten readers</span></div><div><b>256 µs</b><span>Median p99 delivery latency</span></div></div>
<p>Four publishers, a 16,384-request window per publisher, one volatile topic and ten matching subscribers on WSL2 loopback. Across 18 trials the run recorded 108 million acknowledged writes and 540 million deliveries. The three ten-reader trials contributed 180 million of those deliveries. See <a href="#performance">Performance</a>.</p>
<h2 id="why-volts-use-cases">Poor fit<a class="anchor" href="#why-volts/why-volts-use-cases">#</a></h2>
<p>Volts is a poor fit when you need a general SQL database, multi-site automatic failover without operator steps, or a qualified 500-user site workload. Those limits are listed on <a href="#guarantees">Guarantees and limits</a>.</p>
<h2 id="why-volts-next">Continue from here<a class="anchor" href="#why-volts/why-volts-next">#</a></h2>
<p><a href="#quickstart">Start a local broker</a> · <a href="#use-cases">Use cases</a> · <a href="#wire">WebSocket commands</a></p>`,
};

for (const [key, , title] of chapters) {
  if (extracted[key]) extracted[key] = normalizeChunk(retitle(extracted[key], key, title), key);
}

const groups = ["Get started", "Use cases", "Guides", "API reference", "Architecture", "Operations", "Roadmap"];
const sidebar = groups.map((group) => {
  const links = chapters.filter((c) => c[1] === group).map((c) => `<a data-nav="${c[0]}" href="#${c[0]}">${html(c[2])}</a>`).join("");
  const extra = group === "Guides" ? `<div class="nav-examples" aria-label="SDK example languages"><a href="#examples/rust-readings">Rust</a><a href="#examples/typescript-readings">TypeScript</a><a href="#examples/python-readings">Python</a><a href="#examples/c-readings">C</a><a href="#examples/cpp-readings">C++</a><a href="#examples/java-readings">Java</a><a href="#examples/csharp-readings">C#</a><a href="#examples/javascript-readings">JavaScript</a></div>` : "";
  return `<div class="menu-group"><button type="button" class="menu-toggle caps" data-nav-group="${group.toLowerCase().replaceAll(" ", "-")}" aria-expanded="true">${html(group)}</button><div class="menu-panel">${links}${extra}</div></div>`;
}).join("\n");

const pagesHtml = chapters.map((chapter, i) => {
  const prev = chapters[i - 1] ?? chapters[0];
  const next = chapters[i + 1] ?? chapters[0];
  if (chapter[0] === "home") return home;
  if (newPages[chapter[0]]) return pageShell(chapter[0], chapter[2], newPages[chapter[0]], prev, next);
  if (useCases[chapter[0]]) return pageShell(chapter[0], useCases[chapter[0]].title, useCase({ id: chapter[0], ...useCases[chapter[0]] }), prev, next);
  let chunk = extracted[chapter[0]];
  if (!chunk) throw new Error("Missing page " + chapter[0]);
  chunk = chunk.replace(/<div class="pager">[\s\S]*?<\/div>/, `<div class="pager"><a href="#${prev[0]}"><small>← Previous</small>${html(prev[2])}</a><a href="#${next[0]}"><small>Next →</small>${html(next[2])}</a></div>`);
  return normalizeChunk(chunk, chapter[0]);
}).join("\n") + `\n<section class="recovery articlepage" data-key="missing" hidden="" id="page-missing"><article>
${eyebrow("home")}
<h1 tabindex="-1">This guide address is not in the current chapter list</h1>
<div class="prose"><p>The hash does not match a chapter or recipe in this checkout. Older bookmarks such as <code>#first-order</code> and <code>#examples/python-orders</code> redirect to the current pages.</p>
<p><a href="#home">Install and run</a> · <a href="#examples">Run SDK examples</a> · <a href="#about">About this guide</a></p></div>
</article></section>`;

index = index.replace(/<nav class="globalnav"[\s\S]*?<\/nav>/, `<nav class="globalnav" aria-label="Primary"><a href="#home" data-global-nav="quickstart">Get started</a><a href="#guides" data-global-nav="guides">Guides</a><a href="#use-cases" data-global-nav="use-cases">Use cases</a><a href="#api" data-global-nav="api">API reference</a><a href="#architecture-detail" data-global-nav="architecture">Architecture</a><a href="#configuration" data-global-nav="operations">Operations</a><a href="#roadmap" data-global-nav="roadmap">Roadmap</a></nav>`);
index = index.replace(/<aside class="rail"><nav aria-label="Guide chapters">[\s\S]*?<\/nav>/, `<aside class="rail"><nav aria-label="Guide chapters">\n${sidebar}\n</nav>`);
const mainStart = index.indexOf('<main id="main"');
const mainEnd = index.indexOf("</main>");
if (mainStart < 0 || mainEnd < 0) throw new Error("main landmark missing");
const apiBody = generated.api;
await writeFile(new URL("website/api-body.html", root), apiBody + "\n");
const apiStubs = [...apiBody.matchAll(/<h2 id="(api-[^"]+)">([^<]+)/g)]
  .map(([, id, title]) => `<h2 id="${id}">${title}</h2>`)
  .join("");
if (!apiStubs.includes('id="api-surfaces"')) throw new Error("API section stubs missing api-surfaces");
const slimPages = pagesHtml.replace(
  /(<section class="page articlepage" data-key="api"[\s\S]*?<div class="prose">)[\s\S]*?(<div class="pager">)/,
  `$1<div id="api-mount"><p>Open this chapter to load the API reference. The full text is also in <a href="llms-full.txt">llms-full.txt</a>.</p>${apiStubs}</div>$2`,
);
index = `${index.slice(0, mainStart)}<main id="main" tabindex="-1">\n${slimPages}\n<footer>Volts · Developer guide <span>JSON v1 · Volts</span></footer></main>${index.slice(mainEnd + "</main>".length)}`;
index = index.replace(/Full guide · \d+ chapters/, `Full guide · ${chapters.length - 1} chapters`);
index = index.replaceAll("Follow one reading", "Publish and subscribe");
index = index.replaceAll("One reading, two readers", "Snapshot and two subscribers");
index = index.replaceAll("Sensor reading simulation", "Local frame stepper");
index = index.replaceAll("Follow a sensor reading", "Publish and subscribe");
index = index.replace(/\n?<script defer="" src="js\/home-demo.js"><\/script>/, "");
for (const [from, to] of proseFixes) index = index.replaceAll(from, to);

index = index.replace(/<table\b[\s\S]*?<\/table>/g, (table, offset) => {
  const before = index.slice(Math.max(0, offset - 80), offset);
  return before.includes("tablewrap") ? table : `<div class="tablewrap">${table}</div>`;
});
await writeFile(new URL("website/index.html", root), index);

const contentPages = Object.fromEntries(chapters.map(([key, group, title]) => [key, [group, "terminal", title]]));
const content = await read("website/js/content.js");
const fixture = content.slice(content.indexOf('"fixture"'));
await writeFile(new URL("website/js/content.js", root), `window.VOLTS_CONTENT = {\n  "pages": ${JSON.stringify(contentPages, null, 4).replaceAll("\n", "\n  ")},\n  "globalNav": ${JSON.stringify(globalNav, null, 4).replaceAll("\n", "\n  ")},\n  "aliases": ${JSON.stringify(aliases, null, 4).replaceAll("\n", "\n  ")},\n  ${fixture}`);

const llms = `# Volts · Developer guide

> Volts is a Rust broker for keyed documents, filtered snapshots and live change streams.

This is the developer guide for Volts on main, prepared as v0.3.0. The previous product tag is v0.2.0. Published at https://volts.ethantaubman.com/. The full guide text is at https://volts.ethantaubman.com/llms-full.txt.

## Full guide

- [Volts developer guide, full text (Markdown)](https://volts.ethantaubman.com/llms-full.txt): the complete guide in one plain-text file
- [WSL2 subscriber scaling (CSV)](https://volts.ethantaubman.com/data/sustained-scaling.csv) with all 18 measured trials
- [CPU placement checks (CSV)](https://volts.ethantaubman.com/data/placement-checks.csv) comparing unpinned, split and owner-pinned runs
- [Archived publisher window sweep (CSV)](https://volts.ethantaubman.com/data/sweep_steps.csv): the per-step results behind the Performance benchmarks chapter

## Chapters

${chapters.map(([key, , title]) => `- [${title}](https://volts.ethantaubman.com/#${key}): ${leads[key] ?? title}`).join("\n")}

Includes the [MIT License](https://volts.ethantaubman.com/LICENSE.txt) and font notices.
`;

await writeFile(new URL("website/llms.txt", root), llms);

function decode(text) {
  return text.replaceAll("&lt;", "<").replaceAll("&gt;", ">").replaceAll("&amp;", "&").replaceAll("&quot;", '"').replaceAll("&#39;", "'");
}

function absHref(href) {
  if (!href) return "";
  if (href.startsWith("http://") || href.startsWith("https://") || href.startsWith("mailto:")) return href;
  if (href.startsWith("#")) return "https://volts.ethantaubman.com/" + href;
  return "https://volts.ethantaubman.com/" + href.replace(/^\.\//, "");
}

function inlineMd(htmlChunk) {
  return decode(htmlChunk
    .replace(/<a\b[^>]*href="([^"]*)"[^>]*>([\s\S]*?)<\/a>/g, (_, href, label) => `[${inlineMd(label)}](${absHref(href)})`)
    .replace(/<code>([\s\S]*?)<\/code>/g, (_, code) => "`" + decode(code.replace(/<[^>]+>/g, "")) + "`")
    .replace(/<\/?(strong|b)>/g, "**")
    .replace(/<br\s*\/?>/g, "\n")
    .replace(/<[^>]+>/g, "")
    .replace(/\s+/g, " ")
    .trim());
}

function tableMd(tableHtml) {
  const rows = [...tableHtml.matchAll(/<tr\b[^>]*>([\s\S]*?)<\/tr>/g)].map((row) =>
    [...row[1].matchAll(/<t[hd]\b[^>]*>([\s\S]*?)<\/t[hd]>/g)].map((cell) => inlineMd(cell[1]).replaceAll("|", "\\|")));
  if (!rows.length) return "";
  const width = Math.max(...rows.map((row) => row.length));
  const pad = (row) => Array.from({ length: width }, (_, i) => row[i] ?? "");
  const head = pad(rows[0]);
  return ["| " + head.join(" | ") + " |", "| " + head.map(() => "---").join(" | ") + " |",
    ...rows.slice(1).map((row) => "| " + pad(row).join(" | ") + " |")].join("\n");
}

function textFrom(htmlChunk) {
  let html = htmlChunk
    .replace(/<script[\s\S]*?<\/script>/g, "")
    .replace(/<style[\s\S]*?<\/style>/g, "")
    .replace(/<svg[\s\S]*?<\/svg>/g, "")
    .replace(/<button\b[\s\S]*?<\/button>/g, "")
    .replace(/<aside class="toc">[\s\S]*?<\/aside>/g, "")
    .replace(/<div class="pager">[\s\S]*?<\/div>/g, "");
  const fences = [];
  html = html.replace(/<pre\b[^>]*>([\s\S]*?)<\/pre>/g, (_, body) => {
    const code = decode(body.replace(/<[^>]+>/g, "")).replace(/\n$/, "");
    fences.push("```\n" + code + "\n```");
    return `\n\n%%FENCE${fences.length - 1}%%\n\n`;
  });
  html = html.replace(/<a class="use-card" href="([^"]*)">([\s\S]*?)<\/a>/g, (_, href, body) => {
    const pick = (re) => { const m = body.match(re); return m ? inlineMd(m[1]) : ""; };
    const title = pick(/<strong>([\s\S]*?)<\/strong>/);
    const problem = pick(/<span>([\s\S]*?)<\/span>/);
    const list = body.match(/<ul class="use-examples">([\s\S]*?)<\/ul>/);
    const items = list ? [...list[1].matchAll(/<li>([\s\S]*?)<\/li>/g)].map((m) => `- ${inlineMd(m[1])}`) : [];
    return `\n\n[**${title}**](${absHref(href)})\n\n${problem}\n\n${items.join("\n")}\n\n`;
  });
  html = html.replace(/<table\b[\s\S]*?<\/table>/g, (table) => `\n\n${tableMd(table)}\n\n`);
  html = html
    .replace(/<h1\b[^>]*>([\s\S]*?)<\/h1>/g, (_, t) => `\n\n# ${inlineMd(t)}\n\n`)
    .replace(/<h2\b[^>]*>([\s\S]*?)<\/h2>/g, (_, t) => `\n\n## ${inlineMd(t).replace(/#$/, "")}\n\n`)
    .replace(/<h3\b[^>]*>([\s\S]*?)<\/h3>/g, (_, t) => `\n\n### ${inlineMd(t)}\n\n`)
    .replace(/<li\b[^>]*>([\s\S]*?)<\/li>/g, (_, t) => `\n- ${inlineMd(t)}`)
    .replace(/<\/(p|div|section|article|blockquote)>/g, "\n\n")
    .replace(/<br\s*\/?>/g, "\n");
  html = html.replace(/[ \t]+\n/g, "\n");
  const parts = html.split(/(%%FENCE\d+%%)/);
  html = parts.map((part) => {
    const fence = part.match(/^%%FENCE(\d+)%%$/);
    if (fence) return fences[Number(fence[1])];
    return part.split(/\n/).map((line) => inlineMd(line)).filter((line, i, all) => line || (i > 0 && all[i - 1])).join("\n");
  }).join("\n\n");
  return html.replace(/\n{3,}/g, "\n\n").trim();
}

const full = `# Volts · Developer guide

## Chapter index

${chapters.map(([key]) => `- [${key}](https://volts.ethantaubman.com/#${key})`).join("\n")}

> Volts is a Rust broker for keyed documents, filtered snapshots and live change streams.

The Volts source code is available under the [MIT License](https://volts.ethantaubman.com/LICENSE.txt).

${chapters.map(([key, , title]) => {
  if (key === "examples") {
    return `# ${title}\n\nThe 39 canonical SDK programs are listed once in the examples appendix below.\n\n[Open this chapter on the site](https://volts.ethantaubman.com/#examples)`;
  }
  const chunk = key === "home" ? home : (newPages[key] ? pageShell(key, title, newPages[key], chapters[0], chapters[0]) : useCases[key] ? pageShell(key, title, useCase({ id: key, ...useCases[key] }), chapters[0], chapters[0]) : normalizeChunk(extracted[key], key));
  return `# ${title}\n\n${textFrom(chunk)}\n\n[Open this chapter on the site](https://volts.ethantaubman.com/#${key})`;
}).join("\n\n")}
`;
const previousFull = await read("website/llms-full.txt");
const start = "<!-- BEGIN EXAMPLES (scripts/sync-examples.mjs) -->";
const end = "<!-- END EXAMPLES -->";
const from = previousFull.indexOf(start);
const to = previousFull.indexOf(end);
const preserved = from >= 0 && to > from ? previousFull.slice(from, to + end.length) : `${start}\n${end}`;
await writeFile(new URL("website/llms-full.txt", root), full + "\n\n" + preserved + "\n");
await writeFile(new URL("ROADMAP.md", root), renderRoadmapMarkdown(roadmapData));
console.log(`Rewrote ${chapters.length} chapters`);
