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

let api = `<p class="lead">This reference lists public v0.1.4 items extracted from source. Each entry has a signature, parameters or defaults, return value, errors and an example. Snippets are compiled or source-checked by <code>scripts/verify-api-examples.mjs</code>. Where a call needs a live session, the entry links to a runnable program under <code>examples/</code>.</p>
<p id="api-coverage"><strong>${inventory.items.length}</strong> public items documented. <strong>${verified.compiledOrChecked}</strong> examples compiled or source-checked. <strong>${verified.linkedToRunnableProgram}</strong> entries link to a runnable program.</p>
<h2 id="api-surfaces">Surfaces<a class="anchor" href="#api/api-surfaces">#</a></h2>
<p>Coverage is ${inventory.items.length}/${inventory.items.length} extracted public items. Use the chapter links for the longer protocol and SDK notes.</p>
<ul>
<li><a href="#examples/rust-readings">Rust SDK</a></li>
<li><a href="#typescript">TypeScript and JavaScript</a></li>
<li><a href="#examples/python-readings">Python SDK</a></li>
<li><a href="#examples/c-readings">C SDK</a></li>
<li><a href="#examples/cpp-readings">C++ SDK</a></li>
<li><a href="#examples/java-readings">Java SDK</a></li>
<li><a href="#examples/csharp-readings">C# SDK</a></li>
<li><a href="#sdks">Go client</a></li>
<li><a href="#wire">WebSocket commands</a></li>
<li><a href="#http">HTTP endpoints</a></li>
<li><a href="#binary">Binary frames</a></li>
<li><a href="#configuration">CLI and configuration</a></li>
<li><a href="#errors">Error codes</a></li>
</ul>`;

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
<h2 id="arch-data-model">Data model<a class="anchor" href="#architecture-detail/arch-data-model">#</a></h2>
<p>A topic stores the latest JSON document for each key. Publish to an explicit topic such as <code>sensors</code> or <code>config</code>. The configuration chapter notes the historical default topic name and demo row fields.</p>
<h2 id="arch-journal">Journal and checkpoints<a class="anchor" href="#architecture-detail/arch-journal">#</a></h2>
<p>With <code>--data-dir</code>, each durable topic writes a segmented journal. Segment magic is <code>VLOG</code>. Ordinary publishes keep format version 1. See <a href="https://github.com/etaubman/volts/blob/main/docs/decisions/0004-r2-storage-format.md">ADR 0004</a> and <code>crates/volts-storage/src/format.rs</code>.</p>
<p>The first transaction rotates the journal to version <code>65537</code> (<code>TRANSACTION_VERSION = 0x0001_0001</code>). A v0.1.3 reader rejects that header. Read <a href="https://github.com/etaubman/volts/blob/main/docs/adr/0006-transaction-journal.md">ADR 0006</a> before enabling <code>--transactions</code> on an existing directory. Downgrade requires export and restore into a fresh generation.</p>
<p>Checkpoints run on the configured interval and commit count. Recovery loads a checkpoint and replays the contiguous committed prefix.</p>
<h2 id="arch-replication">Replication and cluster<a class="anchor" href="#architecture-detail/arch-replication">#</a></h2>
<p>A replica started with <code>--replicate-from</code> ships the primary log. Asynchronous replication can lag acknowledged writes. A local sync receipt does not prove that an asynchronous replica has the commit. Inspect replica offsets before promotion. <code>--transactions</code> and <code>--work-queues</code> cannot combine with <code>--cluster-dir</code>. See <a href="https://github.com/etaubman/volts/blob/main/docs/releases/v0.1.4.md">v0.1.4 release notes</a>.</p>
<h2 id="arch-threading">Threading and I/O<a class="anchor" href="#architecture-detail/arch-threading">#</a></h2>
<p>The broker process uses a Tokio runtime. Session tasks read WebSocket frames and hand writes to the topic owner. Fan-out allocates a frame on a publishing worker and can release it on a subscriber worker. The broker binary uses mimalloc for that cross-thread free pattern. See <code>crates/volts-broker/src/main.rs</code>.</p>
<h2 id="arch-backpressure">Backpressure and slow consumers<a class="anchor" href="#architecture-detail/arch-backpressure">#</a></h2>
<p>Each session has a delivery queue. The default slow-client policy is <code>drop_newest</code>. A subscriber that falls behind can be disconnected with <code>SLOW_CLIENT</code> or can miss conflated updates, depending on policy. Check <code>dseq</code> for gaps. See <code>docs/protocol.md</code> and <code>docs/LIMITATIONS.md</code>.</p>
<h2 id="arch-recovery">Recovery and restart<a class="anchor" href="#architecture-detail/arch-recovery">#</a></h2>
<p>A volatile broker loses state on restart. A journaled broker recovers from checkpoint plus journal. A subscriber resumes from a saved generation and offset while history remains. <code>CURSOR_EXPIRED</code> means the client must take a new snapshot.</p>
<h2 id="arch-performance">Performance methodology and limits<a class="anchor" href="#architecture-detail/arch-performance">#</a></h2>
<p>Published WSL2 figures on the Performance page come from <code>docs/operations/wsl2-performance.md</code> and the v0.1.4 notes. Receipts in those runs were <code>APPLIED</code> unless stated otherwise.</p>
<ul>
<li>The formal paired performance gate did not pass. On the final candidate the pooled one-reader p99 median ratio was 1.064, with base median 170 µs and candidate median 173 µs.</li>
<li>The 500-user screen is not qualified.</li>
<li>No 24-hour soak was run.</li>
<li><code>--transactions</code> and <code>--work-queues</code> cannot combine with <code>--cluster-dir</code>.</li>
</ul>
<figure class="arch-diagram">
<svg role="img" aria-labelledby="arch-svg-title arch-svg-desc" viewBox="0 0 640 180" width="640" height="180">
<title id="arch-svg-title">Publish path</title>
<desc id="arch-svg-desc">A client publish reaches the session, the topic owner, the journal when configured, and subscriber queues.</desc>
<rect x="8" y="60" width="120" height="48" rx="4" fill="none" stroke="currentColor"/>
<text x="68" y="88" text-anchor="middle" fill="currentColor" font-size="12">Client</text>
<rect x="168" y="60" width="120" height="48" rx="4" fill="none" stroke="currentColor"/>
<text x="228" y="88" text-anchor="middle" fill="currentColor" font-size="12">Session</text>
<rect x="328" y="60" width="120" height="48" rx="4" fill="none" stroke="currentColor"/>
<text x="388" y="88" text-anchor="middle" fill="currentColor" font-size="12">Topic owner</text>
<rect x="488" y="20" width="140" height="48" rx="4" fill="none" stroke="currentColor"/>
<text x="558" y="48" text-anchor="middle" fill="currentColor" font-size="12">Journal</text>
<rect x="488" y="108" width="140" height="48" rx="4" fill="none" stroke="currentColor"/>
<text x="558" y="136" text-anchor="middle" fill="currentColor" font-size="12">Subscribers</text>
<path d="M128 84H168M288 84H328M448 84H488M448 84V44H488M448 84V132H488" fill="none" stroke="currentColor"/>
</svg>
<figcaption>Publish path used by the v0.1.4 broker. The journal box applies only with <code>--data-dir</code>.</figcaption>
</figure>`;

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
