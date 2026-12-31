// Render generated documentation pages from source inventory and release notes.
import { readFile, writeFile } from "node:fs/promises";

const root = new URL("../", import.meta.url);
const read = (path) => readFile(new URL(path, root), "utf8");
const html = (s) => String(s).replaceAll("&", "&amp;").replaceAll("<", "&lt;")
  .replaceAll(">", "&gt;").replaceAll('"', "&quot;");

const inventory = JSON.parse(await read("website/data/api-inventory.json"));
const verified = JSON.parse(await read("website/data/api-examples.json"));
const release = await read("docs/releases/v0.1.4.md");

const examples = {
  "--ws-bind": "cargo run --locked -p volts-broker --bin volts-broker -- --ws-bind 127.0.0.1:9000 --admin-bind 127.0.0.1:9100",
  "--data-dir": "cargo run --locked -p volts-broker --bin volts-broker -- --data-dir ./volts-data",
  "--transactions": "cargo run --locked -p volts-broker --bin volts-broker -- --data-dir ./volts-data --transactions",
  "PUBLISH": '{"op":"PUBLISH","rid":"p1","topic":"sensors","key":"S-1048","data":{"status":"ONLINE","value":"0"}}',
  "SUBSCRIBE": '{"op":"SUBSCRIBE","rid":"s1","sid":"online","topic":"sensors","mode":"snapshot_live","where":"/status = \'ONLINE\'"}',
  "HELLO": '{"op":"HELLO","rid":"h1","versions":[1],"client":"docs","capabilities":["snapshot","progress"]}',
  "GET": '{"op":"GET","rid":"g1","topic":"sensors","key":"S-1048"}',
  "dx_extensions_v1": '{"op":"HELLO","rid":"h1","versions":[1],"client":"docs","capabilities":["dx_extensions_v1","dx_read_v1"]}',
  "FailoverClient::publish": "let ack = client.publish(\"sensors\", \"S-1048\", json!({\"status\":\"ONLINE\"})).await?;",
  "VoltsSession.publish": "await session.publish(\"sensors\", \"S-1048\", { status: \"ONLINE\", value: \"0\" });",
};

function exampleFor(item) {
  const entry = verified.examples[item.id];
  if (!entry) throw new Error(`Missing verified example for ${item.id}`);
  return entry;
}

function signature(item) {
  if (item.kind === "cli-flag") return `${item.name}${item.default ? `  default ${item.default}` : ""}`;
  if (item.kind === "wire-op") return `op: "${item.name}"`;
  if (item.kind === "error-code") return `code: "${item.name}"`;
  if (item.kind === "capability") return item.name;
  return `${item.language ?? "api"} ${item.name}`;
}

function returns(item) {
  if (item.kind === "cli-flag") return "Process starts with this setting, or exits if validation fails.";
  if (item.kind === "wire-op") return "A matching reply frame, delivery frames, or ERROR.";
  if (item.kind === "error-code") return "ERROR frame. Check retryable before repeating a write.";
  if (item.kind === "capability") return "WELCOME.extensions entry when the broker accepts the offer.";
  return "See the language client. Failures surface as that client's error type.";
}

function errors(item) {
  if (item.kind === "error-code") return item.name;
  if (item.kind === "cli-flag") return "Invalid values fail startup.";
  return "BAD_SCHEMA, UNSUPPORTED, UNSUPPORTED_CAPABILITY, or a transport error, depending on the call.";
}

const groups = [
  ["cli-flag", "Broker CLI flags"],
  ["wire-op", "Wire operations"],
  ["capability", "Negotiated capabilities"],
  ["error-code", "Error codes"],
  ["sdk-export", "TypeScript exports"],
  ["sdk-type", "SDK types"],
  ["sdk-method", "SDK methods"],
];

const surfaces = [
  ["Rust SDK", "#examples/rust-readings", (item) => item.language === "rust"],
  ["TypeScript SDK", "#typescript", (item) => item.language === "typescript"],
  ["Python SDK", "#examples/python-readings", (item) => item.language === "python"],
  ["C SDK", "#examples/c-readings", (item) => item.language === "c"],
  ["C++ SDK", "#examples/cpp-readings", () => false],
  ["Java SDK", "#examples/java-readings", (item) => item.language === "java"],
  ["C# SDK", "#examples/csharp-readings", (item) => item.language === "csharp"],
  ["Go SDK", "#sdks", (item) => item.language === "go"],
  ["WebSocket commands", "#wire", (item) => item.kind === "wire-op" || item.kind === "capability"],
  ["HTTP endpoints", "#http", () => false],
  ["Binary frames", "#binary", () => false],
  ["CLI and configuration", "#configuration", (item) => item.kind === "cli-flag"],
  ["Error codes", "#errors", (item) => item.kind === "error-code"],
];

function surfaceCounts(match) {
  const rows = inventory.items.filter(match);
  let checked = 0;
  let linked = 0;
  for (const item of rows) {
    const example = verified.examples[item.id];
    if (example?.verified === "linked-example") linked += 1;
    else if (example?.verified) checked += 1;
  }
  return { documented: rows.length, checked, linked };
}

const surfaceRows = surfaces.map(([name, href, match]) => ({ name, href, ...surfaceCounts(match) }));
const surfaceTotals = surfaceRows.reduce((acc, row) => ({
  documented: acc.documented + row.documented,
  checked: acc.checked + row.checked,
  linked: acc.linked + row.linked,
}), { documented: 0, checked: 0, linked: 0 });
if (surfaceTotals.documented !== inventory.items.length
  || surfaceTotals.checked !== verified.compiledOrChecked
  || surfaceTotals.linked !== verified.linkedToRunnableProgram) {
  throw new Error(`Surface totals drifted: ${JSON.stringify(surfaceTotals)}`);
}

let api = `<p class="lead">This reference lists public v0.1.4 items extracted from source. Each entry has a signature, parameters or defaults, return value, errors and an example. Snippets are compiled or source-checked by <code>scripts/verify-api-examples.mjs</code>. Where a call needs a live session, the entry links to a runnable program under <code>examples/</code>.</p>
<p id="api-coverage"><strong>${inventory.items.length}</strong> public items documented. <strong>${verified.compiledOrChecked}</strong> examples compiled or source-checked. <strong>${verified.linkedToRunnableProgram}</strong> entries link to a runnable program.</p>
<h2 id="api-surfaces">Surfaces<a class="anchor" href="#api/api-surfaces">#</a></h2>
<p>Counts come from <code>website/data/api-inventory.json</code> and <code>website/data/api-examples.json</code>. C++, HTTP and binary-frame chapters are listed even when the extracted inventory has no separate items for them.</p>
<div class="tablewrap"><table id="api-surface-table"><thead><tr><th>Surface</th><th>Items documented</th><th>Snippets checked</th><th>Linked to a runnable program</th></tr></thead><tbody>
${surfaceRows.map((row) => `<tr><td><a href="${row.href}">${html(row.name)}</a></td><td>${row.documented}</td><td>${row.checked}</td><td>${row.linked}</td></tr>`).join("\n")}
<tr><th>Total</th><th>${surfaceTotals.documented}</th><th>${surfaceTotals.checked}</th><th>${surfaceTotals.linked}</th></tr>
</tbody></table></div>`;

for (const [kind, title] of groups) {
  const rows = inventory.items.filter((item) => item.kind === kind);
  api += `<h2 id="api-${kind}">${title}<a aria-label="Link to ${title}" class="anchor" href="#api/api-${kind}">#</a></h2>`;
  for (const item of rows) {
    const example = exampleFor(item);
    const exampleHtml = example.href
      ? `<p><a href="${html(example.href)}">${html(example.snippet)}</a></p>`
      : `<div class="codebox"><div><span>Example</span><button class="copy">Copy</button></div><pre tabindex="0"><code>${html(example.snippet)}</code></pre></div>`;
    api += `<article class="api-item" id="api-${html(item.id).replaceAll(".", "-")}" data-api-id="${html(item.id)}">
<h3><code>${html(item.name)}</code></h3>
<p><strong>Signature.</strong> <code>${html(signature(item))}</code></p>
<p><strong>Parameters.</strong> ${html(item.docs || (item.default ? `Default ${item.default}.` : "See the signature and the surrounding protocol notes."))}</p>
<p><strong>Returns.</strong> ${html(returns(item))}</p>
<p><strong>Errors.</strong> ${html(errors(item))}</p>
${exampleHtml}
</article>`;
  }
}

const changelog = `<p class="lead">Release notes for Volts, starting with v0.1.4. Later versions will add files under <code>docs/releases/</code>.</p>
<pre class="license">${html(release)}</pre>`;

const architecture = `<p class="lead">This chapter records the v0.1.4 data model, journal, replication, threading, backpressure, recovery and published limits. Claims below point at code, ADRs or release notes.</p>
<h2 id="arch-system">System diagram<a class="anchor" href="#architecture-detail/arch-system">#</a></h2>
<p>Applications use the client WebSocket. The console also uses the admin HTTP listener. See <a href="#architecture">How Volts works</a>.</p>
<figure class="arch-diagram">
<svg role="img" aria-labelledby="arch-system-title arch-system-desc" viewBox="0 0 640 220" width="640" height="220">
<title id="arch-system-title">Volts system</title>
<desc id="arch-system-desc">Clients and the console reach one broker process. Optional journal and replica sit beside that process.</desc>
<rect x="16" y="20" width="140" height="44" rx="4" fill="none" stroke="currentColor"/>
<text x="86" y="47" text-anchor="middle" fill="currentColor" font-size="12">Applications</text>
<rect x="176" y="20" width="140" height="44" rx="4" fill="none" stroke="currentColor"/>
<text x="246" y="47" text-anchor="middle" fill="currentColor" font-size="12">Console</text>
<rect x="16" y="96" width="300" height="44" rx="4" fill="none" stroke="currentColor"/>
<text x="166" y="123" text-anchor="middle" fill="currentColor" font-size="12">Broker process</text>
<rect x="360" y="96" width="120" height="44" rx="4" fill="none" stroke="currentColor"/>
<text x="420" y="123" text-anchor="middle" fill="currentColor" font-size="12">Journal</text>
<rect x="500" y="96" width="120" height="44" rx="4" fill="none" stroke="currentColor"/>
<text x="560" y="123" text-anchor="middle" fill="currentColor" font-size="12">Replica</text>
<path d="M86 64V96M246 64V96M316 118H360M480 118H500" fill="none" stroke="currentColor"/>
</svg>
<figcaption>One broker process owns topics. The journal and replica are optional.</figcaption>
</figure>
<h2 id="arch-data-model">Data model<a class="anchor" href="#architecture-detail/arch-data-model">#</a></h2>
<p>A topic stores the latest JSON document for each key. Publish to an explicit topic such as <code>sensors</code> or <code>config</code>. The configuration chapter notes the historical default topic name and demo row fields. Guarantees are on <a href="#guarantees">Guarantees and limitations</a>.</p>
<h2 id="arch-write">Write path<a class="anchor" href="#architecture-detail/arch-write">#</a></h2>
<p>A publish is checked on the session, ordered by the topic owner, and acknowledged with a receipt. Detail: <a href="#write-path">Inside a publish</a>.</p>
<figure class="arch-diagram">
<svg role="img" aria-labelledby="arch-write-title arch-write-desc" viewBox="0 0 640 120" width="640" height="120">
<title id="arch-write-title">Write path</title>
<desc id="arch-write-desc">A client publish moves from the session to the topic owner, then to the receipt and subscribers.</desc>
<rect x="12" y="36" width="120" height="44" rx="4" fill="none" stroke="currentColor"/>
<text x="72" y="63" text-anchor="middle" fill="currentColor" font-size="12">Session</text>
<rect x="180" y="36" width="140" height="44" rx="4" fill="none" stroke="currentColor"/>
<text x="250" y="63" text-anchor="middle" fill="currentColor" font-size="12">Topic owner</text>
<rect x="368" y="36" width="120" height="44" rx="4" fill="none" stroke="currentColor"/>
<text x="428" y="63" text-anchor="middle" fill="currentColor" font-size="12">Receipt</text>
<rect x="508" y="36" width="120" height="44" rx="4" fill="none" stroke="currentColor"/>
<text x="568" y="63" text-anchor="middle" fill="currentColor" font-size="12">Subscribers</text>
<path d="M132 58H180M320 58H368M488 58H508" fill="none" stroke="currentColor"/>
</svg>
<figcaption>The publisher receipt and the subscriber event are separate observations of the same commit.</figcaption>
</figure>
<h2 id="arch-read">Read path<a class="anchor" href="#architecture-detail/arch-read">#</a></h2>
<p>A snapshot records a cut, then later changes follow on the same subscription. Detail: <a href="#read-path">Snapshots and fan-out</a>.</p>
<figure class="arch-diagram">
<svg role="img" aria-labelledby="arch-read-title arch-read-desc" viewBox="0 0 640 120" width="640" height="120">
<title id="arch-read-title">Read path</title>
<desc id="arch-read-desc">A subscription takes a snapshot at a cut, then receives later UPSERT or REMOVE frames.</desc>
<rect x="12" y="36" width="140" height="44" rx="4" fill="none" stroke="currentColor"/>
<text x="82" y="63" text-anchor="middle" fill="currentColor" font-size="12">SUBSCRIBE</text>
<rect x="180" y="36" width="140" height="44" rx="4" fill="none" stroke="currentColor"/>
<text x="250" y="63" text-anchor="middle" fill="currentColor" font-size="12">Snapshot cut</text>
<rect x="348" y="36" width="140" height="44" rx="4" fill="none" stroke="currentColor"/>
<text x="418" y="63" text-anchor="middle" fill="currentColor" font-size="12">SNAPSHOT_END</text>
<rect x="516" y="36" width="112" height="44" rx="4" fill="none" stroke="currentColor"/>
<text x="572" y="63" text-anchor="middle" fill="currentColor" font-size="12">Live frames</text>
<path d="M152 58H180M320 58H348M488 58H516" fill="none" stroke="currentColor"/>
</svg>
<figcaption>The reader stages snapshot rows until the end marker, then applies later changes.</figcaption>
</figure>
<h2 id="arch-journal">Journal and checkpoints<a class="anchor" href="#architecture-detail/arch-journal">#</a></h2>
<p>With <code>--data-dir</code>, each durable topic writes a segmented journal. Segment magic is <code>VLOG</code>. Ordinary publishes keep format version 1. See <a href="https://github.com/etaubman/volts/blob/main/docs/decisions/0004-r2-storage-format.md">ADR 0004</a> and <code>crates/volts-storage/src/format.rs</code>. Restart steps are on <a href="#durability">Keep state across restarts</a>.</p>
<p>The first transaction rotates the journal to version <code>65537</code> (<code>TRANSACTION_VERSION = 0x0001_0001</code>). A v0.1.3 reader rejects that header. Read <a href="https://github.com/etaubman/volts/blob/main/docs/adr/0006-transaction-journal.md">ADR 0006</a> before enabling <code>--transactions</code> on an existing directory. Downgrade requires export and restore into a fresh generation.</p>
<p>Checkpoints run on the configured interval and commit count. Recovery loads a checkpoint and replays the contiguous committed prefix.</p>
<h2 id="arch-replication">Replication and cluster<a class="anchor" href="#architecture-detail/arch-replication">#</a></h2>
<p>A replica started with <code>--replicate-from</code> ships the primary log. Asynchronous replication can lag acknowledged writes. A local sync receipt does not prove that an asynchronous replica has the commit. Inspect replica offsets before promotion. <code>--transactions</code> and <code>--work-queues</code> cannot combine with <code>--cluster-dir</code>. See <a href="#clustering">Replication and failover</a> and <a href="https://github.com/etaubman/volts/blob/main/docs/releases/v0.1.4.md">v0.1.4 release notes</a>.</p>
<h2 id="arch-threading">Threading and I/O<a class="anchor" href="#architecture-detail/arch-threading">#</a></h2>
<p>The broker process uses a Tokio runtime. Session tasks read WebSocket frames and hand writes to the topic owner. Fan-out allocates a frame on a publishing worker and can release it on a subscriber worker. The broker binary uses mimalloc for that cross-thread free pattern. See <code>crates/volts-broker/src/main.rs</code>.</p>
<h2 id="arch-backpressure">Backpressure and slow consumers<a class="anchor" href="#architecture-detail/arch-backpressure">#</a></h2>
<p>Each session has a delivery queue. The default slow-client policy is <code>drop_newest</code>. A subscriber that falls behind can be disconnected with <code>SLOW_CLIENT</code> or can miss conflated updates, depending on policy. Check <code>dseq</code> for gaps. See <code>docs/protocol.md</code> and <code>docs/LIMITATIONS.md</code>.</p>
<h2 id="arch-recovery">Recovery and restart<a class="anchor" href="#architecture-detail/arch-recovery">#</a></h2>
<p>A volatile broker loses state on restart. A journaled broker recovers from checkpoint plus journal. A subscriber resumes from a saved generation and offset while history remains. <code>CURSOR_EXPIRED</code> means the client must take a new snapshot. See <a href="#recovery">Storage and failover</a> and <a href="#durability">Keep state across restarts</a>.</p>
<h2 id="arch-performance">Performance methodology and limits<a class="anchor" href="#architecture-detail/arch-performance">#</a></h2>
<p>Published WSL2 figures on the Performance page come from <code>docs/operations/wsl2-performance.md</code> and the v0.1.4 notes. Receipts in those runs were <code>APPLIED</code> unless stated otherwise.</p>
<ul>
<li>The formal paired performance gate did not pass. On the final candidate the pooled one-reader p99 median ratio was 1.064, with base median 170 µs and candidate median 173 µs.</li>
<li>The 500-user screen is not qualified.</li>
<li>No 24-hour soak was run.</li>
<li><code>--transactions</code> and <code>--work-queues</code> cannot combine with <code>--cluster-dir</code>.</li>
</ul>`;

const guides = `<p class="lead">Task guides for v0.1.4. Each guide uses the runnable examples or the commands already checked in this repository.</p>
<h2 id="guides-pubsub">Publish and subscribe<a class="anchor" href="#guides/guides-pubsub">#</a></h2>
<p>Run <code>./examples/run rust readings</code>. That program publishes to topic <code>sensors</code>. The publisher ACK and the subscriber UPSERT share a key and offset. See <a href="#examples/rust-readings">the Rust example</a>.</p>
<h2 id="guides-queries">Live queries<a class="anchor" href="#guides/guides-queries">#</a></h2>
<p>Offer <code>dx_extensions_v1</code> and <code>dx_query_v1</code> and query topic <code>sensors</code> or <code>config</code>. Query indexes stay off until <code>--query-indexes</code> points at an operator file. See <a href="#views">Views, joins and SQL</a>.</p>
<h2 id="guides-history">History and replay<a class="anchor" href="#guides/guides-history">#</a></h2>
<p>Save generation and offset. Replay while history remains. After <code>CURSOR_EXPIRED</code>, take a new snapshot. Run <code>./examples/run rust replay</code>.</p>
<h2 id="guides-txn">Transactions<a class="anchor" href="#guides/guides-txn">#</a></h2>
<p>Start the broker with <code>--data-dir</code> and <code>--transactions</code>. Clients must negotiate <code>dx_txn_v1</code>. The first transaction upgrades the journal to segment version 65537. Do not combine this flag with <code>--cluster-dir</code>.</p>
<h2 id="guides-queues">Work queues<a class="anchor" href="#guides/guides-queues">#</a></h2>
<p>Named queues need <code>--work-queues</code>, application authentication and a data directory. They cannot combine with <code>--cluster-dir</code>. See <a href="#queues">Work queues</a>.</p>
<h2 id="guides-cluster">Running a cluster<a class="anchor" href="#guides/guides-cluster">#</a></h2>
<p>Use <code>--replicate-from</code> for a replica, or <code>--cluster-dir</code> for the local leadership harness. Fence the former writer before promotion. See <a href="#clustering">Replication and failover</a>.</p>
<h2 id="guides-operate">Operating and monitoring<a class="anchor" href="#guides/guides-operate">#</a></h2>
<p>Check <code>/healthz</code>, <code>/readyz</code> and <code>/metrics</code> on the admin listener. See <a href="#monitoring">Health and metrics</a>.</p>
<h2 id="guides-upgrade">Upgrading<a class="anchor" href="#guides/guides-upgrade">#</a></h2>
<p>Follow <code>docs/runbooks/upgrade-rollback.md</code>. After the first transaction, keep a v0.1.4 or later reader with that directory. A local sync receipt does not prove an asynchronous replica has the commit.</p>`;

await writeFile(new URL("website/data/generated-pages.json", root), JSON.stringify({
  api, changelog, architecture, guides,
  coverage: { documented: inventory.items.length, total: inventory.items.length, missing: [] },
}, null, 2) + "\n");
console.log("Rendered generated page bodies");
