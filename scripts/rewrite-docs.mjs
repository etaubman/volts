// Rebuild navigation, home, generated chapters, use cases and llms exports.
import { readFile, writeFile } from "node:fs/promises";

const root = new URL("../", import.meta.url);
const read = (path) => readFile(new URL(path, root), "utf8");
const html = (s) => String(s).replaceAll("&", "&amp;").replaceAll("<", "&lt;")
  .replaceAll(">", "&gt;").replaceAll('"', "&quot;");

const chapters = [
  ["home", "Get started", "Install and run"],
  ["quickstart", "Get started", "Start a local broker"],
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
  ["guarantees", "Architecture", "Guarantees and limits"],
  ["recovery", "Architecture", "Storage and recovery"],
  ["configuration", "Operations", "Configure the broker"],
  ["monitoring", "Operations", "Health and metrics"],
  ["incidents", "Operations", "Troubleshoot"],
  ["console", "Operations", "Operations console"],
  ["screens", "Operations", "Console screenshots"],
  ["performance", "Operations", "Performance"],
  ["roadmap", "Operations", "Roadmap"],
  ["changelog", "Operations", "Changelog"],
  ["about", "Operations", "About this guide"],
];

const leads = {
  "why-volts": "Use Volts when a client needs the current keyed document and later changes on one subscription.",
  quickstart: "Clone the repository, start a loopback broker, and run one client.",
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
  roadmap: "Tagged releases through v0.1.4 and remaining qualification gates.",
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
};

const starters = {
  quickstart: ["Shell", "git clone https://github.com/etaubman/volts.git\ncd volts\ncargo run --locked -p volts-broker --bin volts-broker -- --ws-bind 127.0.0.1:9000 --admin-bind 127.0.0.1:9100"],
  "first-reading": ["Shell", "VOLTS_WS_URL=ws://127.0.0.1:9000/v1/ws ./examples/javascript/run.sh"],
  publishing: ["JSON", '{"op":"PUBLISH","rid":"p1","topic":"sensors","key":"S-1048","data":{"status":"ONLINE","value":"0"}}'],
  subscriptions: ["JSON", '{"op":"SUBSCRIBE","rid":"s1","sid":"online","topic":"sensors","mode":"snapshot_live"}'],
  filters: ["JSON", '{"op":"SUBSCRIBE","rid":"s1","sid":"online","topic":"sensors","mode":"snapshot_live","where":"/status = \'ONLINE\'"}'],
  durability: ["Shell", "cargo run --locked -p volts-broker --bin volts-broker -- --data-dir ./volts-data"],
  clustering: ["Shell", "cargo run --locked -p volts-broker --bin volts-broker -- --data-dir ./replica --replicate-from ws://127.0.0.1:9100"],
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

function svgBox(title, desc, boxes) {
  const width = 640;
  const height = 40 + boxes.length * 56;
  const rects = boxes.map((label, i) => {
    const y = 16 + i * 56;
    return `<rect x="40" y="${y}" width="560" height="40" rx="4" fill="none" stroke="currentColor"/><text x="320" y="${y + 25}" text-anchor="middle" fill="currentColor" font-size="13">${html(label)}</text>${i < boxes.length - 1 ? `<path d="M320 ${y + 40} V${y + 56}" fill="none" stroke="currentColor"/>` : ""}`;
  }).join("");
  return `<figure class="arch-diagram"><svg role="img" aria-labelledby="${title}-t ${title}-d" viewBox="0 0 ${width} ${height}" width="${width}" height="${height}"><title id="${title}-t">${html(title)}</title><desc id="${title}-d">${html(desc)}</desc>${rects}</svg><figcaption>${html(desc)}</figcaption></figure>`;
}

function pageShell(key, title, body, prev, next) {
  const toc = [...body.matchAll(/<h2 id="([^"]+)">([^<]+)/g)]
    .map(([, id, text]) => `<a href="#${key}/${id}">${text}</a>`).join("");
  return `<section class="page articlepage" data-key="${key}" hidden="" id="page-${key}"><article>
<div class="eyebrow caps"><a href="#home">Guide</a> <span>/</span> ${html(chapters.find((c) => c[0] === key)?.[1] ?? "Guide")}</div>
<h1 tabindex="-1">${html(title)}</h1>
<div class="prose">${body}</div>
<div class="pager"><a href="#${prev[0]}"><small>← Previous</small>${html(prev[2])}</a><a href="#${next[0]}"><small>Next →</small>${html(next[2])}</a></div></article>
<aside class="toc"><div class="caps">On this page</div>${toc || `<a href="#${key}">${html(title)}</a>`}</aside></section>`;
}

function useCase({ id, title, problem, diagram, topics, config, client, guarantees, scaling, limits }) {
  return `${codebox(client.label, client.code)}
<p class="lead">${html(problem)}</p>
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
${limits}`;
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
    diagram: svgBox("live-grid", "Browsers subscribe with a filter. The broker sends a snapshot, then deltas. Slow tabs can conflate by key.", ["Browser grid", "JSON WebSocket /v1/ws", "Topic owner + snapshot cut", "Optional replica"]),
    topics: `<div class="tablewrap"><table><thead><tr><th>Topic</th><th>Key</th><th>Document</th></tr></thead><tbody><tr><td><code>grid</code></td><td>Stable row id</td><td>Current row fields used by the UI</td></tr></tbody></table></div><p>One filtered subscription per user or desk. A trading blotter is one grid; the same pattern applies to any live table.</p>`,
    config: "cargo run --locked -p volts-broker --bin volts-broker -- --ws-bind 127.0.0.1:9000 --admin-bind 127.0.0.1:9100",
    client: { label: "TypeScript", code: `const session = new VoltsSession({ url: "ws://127.0.0.1:9000/v1/ws", hello: { rid: "hello", client: "grid" } });
await session.open();
await session.subscribe("desk", "grid", "/status = 'ONLINE'");` },
    guarantees: `<p>Snapshot-then-delta consistency is described on <a href="#read-path">Read and subscription path</a> and <a href="#architecture-detail/arch-read">Architecture deep dive</a>. Filter exit is <code>REMOVE</code> with <code>FILTER_EXIT</code>. See <a href="#guarantees">Guarantees and limits</a>.</p>`,
    scaling: `<p>Set <code>SUBSCRIBE.slowClient</code> to <code>conflate</code> when the UI only needs the latest document per key. Check <code>dseq</code> for gaps. A replica can serve reads after promotion; see <a href="#clustering">Replicate and fail over</a>.</p>`,
    limits: `<p>Conflation and <code>drop_newest</code> can skip intermediate values. Volts does not provide a CRDT or operational transform. Timed conflation uses <code>mode:"conflated"</code> or <code>conflationScope:"replaceable_state"</code> as documented in <code>docs/protocol.md</code>.</p>`,
  },
  "use-replication": {
    title: "Inter-host state sync",
    problem: "A second host needs the same keyed documents and a rehearsed promotion path.",
    diagram: svgBox("replication", "Primary journal ships to a replica. Promotion requires fencing the former writer.", ["Primary --data-dir", "Replica --replicate-from", "Admin promote / fence"]),
    topics: `<p>Replicate the same topic names and keys. Save generation and offset on each reader.</p>`,
    config: "cargo run --locked -p volts-broker --bin volts-broker -- --data-dir ./primary --ws-bind 127.0.0.1:9000 --admin-bind 127.0.0.1:9100\ncargo run --locked -p volts-broker --bin volts-broker -- --data-dir ./replica --ws-bind 127.0.0.1:9001 --admin-bind 127.0.0.1:9101 --replicate-from ws://127.0.0.1:9100",
    client: { label: "Shell", code: "curl -fsS http://127.0.0.1:9100/admin/v1/replication\ncurl -fsS -X POST http://127.0.0.1:9101/admin/v1/replication/fence\ncurl -fsS -X POST http://127.0.0.1:9101/admin/v1/replication/promote" },
    guarantees: `<p>Asynchronous replication can lag acknowledged writes. A local sync receipt does not prove the replica has the commit. See <a href="#architecture-detail/arch-replication">Architecture deep dive</a> and <a href="#guarantees">Guarantees and limits</a>.</p>`,
    scaling: `<p>Inspect replica offsets before promotion. Fence the former writer. <code>--replication-sync-ack</code> waits for one replica journal write.</p>`,
    limits: `<p><code>--transactions</code> and <code>--work-queues</code> cannot combine with <code>--cluster-dir</code>. Cross-host production HA is not qualified in the v0.1.4 notes.</p>`,
  },
  "use-cache": {
    title: "Shared-state cache",
    problem: "Services need the current document for a key and a stream of later changes, without a separate cache plus pub/sub pair.",
    diagram: svgBox("cache", "Services publish and subscribe on one broker. Latest document per key is the cache.", ["Service A publish", "Volts topic", "Service B snapshot + live"]),
    topics: `<p>One topic per entity type. Key is the entity id. Document is the current state.</p>`,
    config: "cargo run --locked -p volts-broker --bin volts-broker -- --ws-bind 127.0.0.1:9000 --admin-bind 127.0.0.1:9100",
    client: { label: "TypeScript", code: tsPubSub },
    guarantees: `<p>Latest document per key, snapshot cut, then live UPSERT/REMOVE. See <a href="#concepts">Data model</a> and <a href="#guarantees">Guarantees and limits</a>.</p>`,
    scaling: `<p>Add subscribers on the same topic. Use <code>--data-dir</code> if the cache must survive restart. Use a replica for a second host.</p>`,
    limits: `<p>Volts is not a Redis protocol server. There is no Redis command set, TTL primitive, or Redis cluster mode. Default storage is volatile.</p>`,
  },
  "use-dashboards": {
    title: "Dashboards and metrics",
    problem: "A dashboard needs the latest reading per device and a live update stream.",
    diagram: svgBox("dashboards", "Devices or collectors publish keyed readings. Dashboards subscribe with filters.", ["Collector publish", "Topic metrics", "Dashboard snapshot + live", "Admin /metrics"]),
    topics: `<p>Topic <code>metrics</code> or <code>sensors</code>. Key is device id. Fields are the latest sample.</p>`,
    config: "cargo run --locked -p volts-broker --bin volts-broker -- --ws-bind 127.0.0.1:9000 --admin-bind 127.0.0.1:9100",
    client: { label: "TypeScript", code: `await session.subscribe("dash", "sensors", "/site = 'hall-a'");
await session.publish("sensors", "S-1048", { site: "hall-a", value: "21.5" });` },
    guarantees: `<p>Filtered snapshot then live changes. See <a href="#filters">Subscribe with a filter</a> and <a href="#read-path">Read and subscription path</a>.</p>`,
    scaling: `<p>Use conflation for slow dashboards. Broker process counters are on <code>GET /metrics</code>.</p>`,
    limits: `<p>Volts is not a time-series database. History is the retained journal or volatile window, not arbitrary long-range downsampling.</p>`,
  },
  "use-queues": {
    title: "Work queue and jobs",
    problem: "One worker should claim a job, finish it, and acknowledge the lease.",
    diagram: svgBox("queues", "Named queues use ENQUEUE, CLAIM, COMPLETE. In-process WorkQueue is a separate library.", ["Producer ENQUEUE", "Named queue --work-queues", "Worker CLAIM / COMPLETE"]),
    topics: `<p>Queue name is declared in the <code>--work-queues</code> file. Job id is unique. Payload is a JSON object.</p>`,
    config: "cargo run --locked -p volts-broker --bin volts-broker -- --data-dir ./volts-data --auth-file ./auth.json --work-queues ./queues.json",
    client: { label: "Python", code: `async with VoltsSession(url, dx=True, token=token) as session:
    queue = session.queue("jobs")
    await queue.enqueue("job-1", {"task": "resize"}, producer_id="p1", producer_seq=1)
    jobs = await queue.claim()
    await jobs[0].complete()` },
    guarantees: `<p>Named queue delivery is at least once. Complete after the handler's own idempotent effects. See <a href="#queues">Claim work from a queue</a>.</p>`,
    scaling: `<p>Several workers can CLAIM. A restart invalidates prior leases. Inspect <code>GET /admin/v1/queues</code>.</p>`,
    limits: `<p>Named queues need authentication and <code>--data-dir</code>. They cannot combine with <code>--cluster-dir</code>. Replicated handoff is not qualified. In-process <code>WorkQueue</code> is a library API, not a network protocol by itself.</p>`,
  },
  "use-config": {
    title: "Config and feature flags",
    problem: "Processes need the current flag document and a live update when it changes.",
    diagram: svgBox("config", "Operators publish flag documents. Processes subscribe to the config topic.", ["Operator publish", "Topic config", "Process snapshot + live"]),
    topics: `<p>Topic <code>config</code>. Key is the flag or service name. Document holds the current values.</p>`,
    config: "cargo run --locked -p volts-broker --bin volts-broker -- --data-dir ./volts-data --ws-bind 127.0.0.1:9000 --admin-bind 127.0.0.1:9100",
    client: { label: "TypeScript", code: `await session.subscribe("flags", "config");
await session.publish("config", "checkout", { enabled: true, ratio: "0.1" });` },
    guarantees: `<p>Latest document per key. Optional <code>expectedVersion</code> rejects a stale write. See <a href="#publishing">Publish a document</a>.</p>`,
    scaling: `<p>Journal the topic so flags survive restart. Replicate if a second host must serve the same flags.</p>`,
    limits: `<p>Volts does not evaluate flag rules, targeting cohorts, or percentage rollouts. Clients interpret the document.</p>`,
  },
  "use-replay": {
    title: "Event replay and audit",
    problem: "An auditor needs changes after a saved offset, or a new snapshot if history expired.",
    diagram: svgBox("replay", "Journal retains committed entries. A subscriber resumes after a saved offset while history remains.", ["Publisher", "Journal --data-dir", "Replay SUBSCRIBE after offset"]),
    topics: `<p>Same topic and key as the live system. Save generation and offset with the local view.</p>`,
    config: "cargo run --locked -p volts-broker --bin volts-broker -- --data-dir ./volts-data --exact-history",
    client: { label: "Rust", code: `client.subscribe("audit", "sensors", None, Start::After(saved_offset)).await?;` },
    guarantees: `<p>Replay while retained history remains. <code>CURSOR_EXPIRED</code> requires a new snapshot. See <a href="#reconnect">Resume a subscription</a> and <a href="#architecture-detail/arch-journal">Journal and checkpoints</a>.</p>`,
    scaling: `<p>Checkpoint interval and retain counts are CLI flags. Compaction deletes sealed segments behind the retain floor.</p>`,
    limits: `<p>Volatile brokers lose history on restart. Exact commit-time history requires <code>--exact-history</code>. Replay is not an independent long-term archive.</p>`,
  },
  "use-collab": {
    title: "Collaborative app state",
    problem: "Several clients edit the same keyed documents and need the current value plus later changes.",
    diagram: svgBox("collab", "Each client publishes a document at a key and subscribes to the topic.", ["Client A publish", "Topic docs", "Client B snapshot + live"]),
    topics: `<p>Topic per document collection. Key is the document id. Use <code>expectedVersion</code> to reject stale writes.</p>`,
    config: "cargo run --locked -p volts-broker --bin volts-broker -- --ws-bind 127.0.0.1:9000 --admin-bind 127.0.0.1:9100",
    client: { label: "TypeScript", code: `await session.subscribe("room", "docs");
await session.publish("docs", "note-1", { text: "hello", versionHint: "1" });` },
    guarantees: `<p>Per-key last write, snapshot then deltas. See <a href="#guarantees">Guarantees and limits</a>.</p>`,
    scaling: `<p>Filter subscriptions per room. Persist with <code>--data-dir</code> if the room must survive restart.</p>`,
    limits: `<p>Volts does not merge concurrent edits. Last accepted write wins unless the client sends <code>expectedVersion</code> or uses a transaction.</p>`,
  },
};

const generated = JSON.parse(await read("website/data/generated-pages.json"));
let index = await read("website/index.html");

const pageStarts = [...index.matchAll(/<section class="page /g)].map((m) => m.index);
const footerAt = index.indexOf("<footer>");
const extracted = {};
for (let i = 0; i < pageStarts.length; i++) {
  const chunk = index.slice(pageStarts[i], i + 1 < pageStarts.length ? pageStarts[i + 1] : footerAt);
  const key = chunk.match(/data-key="([^"]+)"/)[1];
  extracted[key] = chunk;
}

function retitle(chunk, key, title) {
  chunk = chunk.replace(/<h1 tabindex="-1">[^<]*<\/h1>/, `<h1 tabindex="-1">${html(title)}</h1>`);
  if (leads[key]) chunk = chunk.replace(/<p class="lead">[\s\S]*?<\/p>/, `<p class="lead">${html(leads[key])}</p>`);
  if (starters[key] && !chunk.includes('class="codebox"')) {
    chunk = chunk.replace(/<h1 tabindex="-1">[^<]*<\/h1>/, (h) => `${h}\n${codebox(starters[key][0], starters[key][1])}`);
  } else if (starters[key]) {
    chunk = chunk.replace(/<h1 tabindex="-1">[^<]*<\/h1>/, (h) => `${h}\n${codebox(starters[key][0], starters[key][1])}`);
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
extracted.changelog = extracted.changelog
  .replaceAll("../adr/0006-transaction-journal.md", "https://github.com/etaubman/volts/blob/main/docs/adr/0006-transaction-journal.md")
  .replaceAll("../dx-local-screen.md", "https://github.com/etaubman/volts/blob/main/docs/dx-local-screen.md")
  .replaceAll("../dx-progress.md", "https://github.com/etaubman/volts/blob/main/docs/dx-progress.md")
  .replaceAll("../runbooks/upgrade-rollback.md", "https://github.com/etaubman/volts/blob/main/docs/runbooks/upgrade-rollback.md");

const home = `<section class="page home" data-key="home" id="page-home">
<div class="docs-home">
  <h1>Install and run</h1>
  <p class="lead">Clone the repository, start a loopback broker, then publish and subscribe.</p>
  <h2 id="home-install">Install</h2>
  ${codebox("Shell", "git clone https://github.com/etaubman/volts.git\ncd volts")}
  <h2 id="home-broker">Start the broker</h2>
  ${codebox("Shell", "cargo run --locked -p volts-broker --bin volts-broker -- --ws-bind 127.0.0.1:9000 --admin-bind 127.0.0.1:9100")}
  <h2 id="home-pubsub">Publish and subscribe</h2>
  <div class="sdk-tabs" role="tablist" aria-label="SDK examples">
    <button type="button" role="tab" aria-selected="true" data-sdk-tab="typescript">TypeScript</button>
    <button type="button" role="tab" aria-selected="false" data-sdk-tab="python">Python</button>
    <button type="button" role="tab" aria-selected="false" data-sdk-tab="rust">Rust</button>
    <button type="button" role="tab" aria-selected="false" data-sdk-tab="javascript">JavaScript</button>
    <button type="button" role="tab" aria-selected="false" data-sdk-tab="go">Go</button>
  </div>
  <div class="sdk-panel" data-sdk-panel="typescript">${codebox("TypeScript", tsPubSub)}</div>
  <div class="sdk-panel" data-sdk-panel="python" hidden>${codebox("Python", `import asyncio
from volts_client import VoltsSession
async def main():
    async with VoltsSession("ws://127.0.0.1:9000/v1/ws") as session:
        await session.publish("S-1048", {"status": "ONLINE", "value": "0"}, topic="sensors")
        rows = await session.subscribe_sow("live", "sensors")
        print(len(rows))
asyncio.run(main())`)}</div>
  <div class="sdk-panel" data-sdk-panel="rust" hidden>${codebox("Rust", `let mut client = FailoverClient::connect(FailoverConfig::new(["ws://127.0.0.1:9000/v1/ws"])).await?;
client.subscribe("live", "sensors", None, Start::Now).await?;
client.publish("sensors", "S-1048", json!({"status":"ONLINE","value":"0"})).await?;`)}</div>
  <div class="sdk-panel" data-sdk-panel="javascript" hidden>${codebox("JavaScript", `const ws = new WebSocket("ws://127.0.0.1:9000/v1/ws", "flux.json.v1");
ws.addEventListener("open", () => ws.send(JSON.stringify({ op: "HELLO", rid: "h1", versions: [1], client: "docs" })));`)}</div>
  <div class="sdk-panel" data-sdk-panel="go" hidden>${codebox("Go", `client, err := volts.Connect(ctx, "ws://127.0.0.1:9000/v1/ws", "")
topic := volts.OpenTopic[map[string]any](client, "sensors")
row, err := topic.Get(ctx, "S-1048")`)}<p>The Go client in this checkout implements negotiated reads and queries. It has no publish or subscribe helper.</p></div>
  <h2 id="home-reference">Reference</h2>
  <p><a href="#api">API reference</a> · <a href="#query-builders">Query builders</a> · <a href="#wire">WebSocket commands</a> · <a href="#http">HTTP endpoints</a> · <a href="#architecture-detail">Architecture</a> · <a href="#use-cases">Use cases</a> · <a href="#whats-new">What's new</a></p>
</div>
<div class="hub">${["Get started", "Use cases", "Guides", "API reference", "Architecture", "Operations"].map((group) => `<section class="hub-group"><h3>${group}</h3>${chapters.filter((c) => c[1] === group && c[0] !== "home").map((c) => `<a href="#${c[0]}">${html(c[2])}<span>→</span></a>`).join("")}</section>`).join("")}</div>
<div class="paper-index"><h2>Contents</h2>${chapters.filter((c) => c[0] !== "home").map((c, i) => `<a href="#${c[0]}"><b>${String(i + 1).padStart(2, "0")}</b>${html(c[2])}</a>`).join("")}</div>
</section>`;

const newPages = {
  "whats-new": `${codebox("Shell", "git log v0.1.4..main --oneline")}
<p class="lead">Product commits after tag v0.1.4 are documentation-only in this checkout. The pages below cover APIs that shipped in v0.1.4 and were incomplete on the previous guide.</p>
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
  "use-cases": `${codebox("Shell", "cargo run --locked -p volts-broker --bin volts-broker -- --ws-bind 127.0.0.1:9000 --admin-bind 127.0.0.1:9100")}
<p class="lead">Each page is a deployment pattern with real flags, client calls and limits.</p>
<h2 id="use-cases-index">Patterns<a class="anchor" href="#use-cases/use-cases-index">#</a></h2>
<ul>${Object.entries(useCases).map(([id, item]) => `<li><a href="#${id}">${html(item.title)}</a> — ${html(item.problem)}</li>`).join("")}</ul>`,
};

for (const [key, , title] of chapters) {
  if (extracted[key]) extracted[key] = retitle(extracted[key], key, title);
}

const groups = ["Get started", "Use cases", "Guides", "API reference", "Architecture", "Operations"];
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
  return chunk;
}).join("\n");

index = index.replace(/<nav class="globalnav"[\s\S]*?<\/nav>/, `<nav class="globalnav" aria-label="Primary"><a href="#quickstart" data-global-nav="quickstart">Quickstart</a><a href="#guides" data-global-nav="guides">Guides</a><a href="#use-cases" data-global-nav="use-cases">Use cases</a><a href="#api" data-global-nav="api">API reference</a><a href="#architecture-detail" data-global-nav="architecture">Architecture</a><a href="#configuration" data-global-nav="operations">Operations</a></nav>`);
index = index.replace(/<aside class="rail"><nav aria-label="Guide chapters">[\s\S]*?<\/nav>/, `<aside class="rail"><nav aria-label="Guide chapters">\n${sidebar}\n</nav>`);
const mainStart = index.indexOf('<main id="main"');
const mainEnd = index.indexOf("</main>");
if (mainStart < 0 || mainEnd < 0) throw new Error("main landmark missing");
index = `${index.slice(0, mainStart)}<main id="main" tabindex="-1">\n${pagesHtml}\n<footer>Volts · Developer guide <span>JSON v1 · Volts</span></footer></main>${index.slice(mainEnd + "</main>".length)}`;
index = index.replace(/Full guide · \d+ chapters/, `Full guide · ${chapters.length - 1} chapters`);
index = index.replaceAll("Follow one reading", "Publish and subscribe");
index = index.replaceAll("One reading, two readers", "Snapshot and two subscribers");
index = index.replaceAll("Sensor reading simulation", "Local frame stepper");
index = index.replaceAll("Follow a sensor reading", "Publish and subscribe");

await writeFile(new URL("website/index.html", root), index);

const contentPages = Object.fromEntries(chapters.map(([key, group, title]) => [key, [group, "terminal", title]]));
const content = await read("website/js/content.js");
const fixture = content.slice(content.indexOf('"fixture"'));
await writeFile(new URL("website/js/content.js", root), `window.VOLTS_CONTENT = {\n  "pages": ${JSON.stringify(contentPages, null, 4).replaceAll("\n", "\n  ")},\n  ${fixture}`);

const llms = `# Volts · Developer guide

> Volts is a Rust broker for keyed documents, filtered snapshots and live change streams.

This is the developer guide for Volts v0.1.4, published at https://volts.ethantaubman.com/. The full guide text is at https://volts.ethantaubman.com/llms-full.txt.

## Full guide

- [Volts developer guide, full text (Markdown)](https://volts.ethantaubman.com/llms-full.txt): the complete guide in one plain-text file
- [WSL2 subscriber scaling (CSV)](https://volts.ethantaubman.com/data/sustained-scaling.csv) with all 18 measured trials
- [CPU placement checks (CSV)](https://volts.ethantaubman.com/data/placement-checks.csv) comparing unpinned, split and owner-pinned runs
- [Archived publisher window sweep (CSV)](https://volts.ethantaubman.com/data/sweep_steps.csv): the per-step results behind the Performance benchmarks chapter

## Chapters

${chapters.map(([key, , title]) => `- [${title}](https://volts.ethantaubman.com/#${key}): ${key === "home" ? "Clone the repository, start a loopback broker, then publish and subscribe." : (leads[key] ?? title)}`).join("\n")}

Includes the [MIT License](https://volts.ethantaubman.com/LICENSE.txt) and font notices.
`;

await writeFile(new URL("website/llms.txt", root), llms);

function textFrom(htmlChunk) {
  return htmlChunk
    .replace(/<script[\s\S]*?<\/script>/g, "")
    .replace(/<style[\s\S]*?<\/style>/g, "")
    .replace(/<br\s*\/?>/g, "\n")
    .replace(/<\/(p|h1|h2|h3|li|tr|div|section)>/g, "\n")
    .replace(/<[^>]+>/g, "")
    .replaceAll("&lt;", "<").replaceAll("&gt;", ">").replaceAll("&amp;", "&").replaceAll("&quot;", '"')
    .replace(/\n{3,}/g, "\n\n")
    .trim();
}

const full = `# Volts · Developer guide

## Chapter index

${chapters.map(([key]) => `- [${key}](https://volts.ethantaubman.com/#${key})`).join("\n")}

> Volts is a Rust broker for keyed documents, filtered snapshots and live change streams.

${chapters.map(([key, , title]) => {
  const chunk = key === "home" ? home : (newPages[key] ? pageShell(key, title, newPages[key], chapters[0], chapters[0]) : useCases[key] ? pageShell(key, title, useCase({ id: key, ...useCases[key] }), chapters[0], chapters[0]) : extracted[key]);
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
console.log(`Rewrote ${chapters.length} chapters`);
