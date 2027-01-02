// Render generated documentation pages from source inventory and release notes.
import { readFile, writeFile } from "node:fs/promises";

const root = new URL("../", import.meta.url);
const read = (path) => readFile(new URL(path, root), "utf8");
const html = (s) => String(s).replaceAll("&", "&amp;").replaceAll("<", "&lt;")
  .replaceAll(">", "&gt;").replaceAll('"', "&quot;");

const inventory = JSON.parse(await read("website/data/api-inventory.json"));
const verified = JSON.parse(await read("website/data/api-examples.json"));
const release = await read("docs/releases/v0.3.0.md");
const previousRelease = await read("docs/releases/v0.2.0.md");

const examples = {
  "--ws-bind": "cargo run --locked -p volts-broker --bin volts-broker -- --ws-bind 127.0.0.1:9000 --admin-bind 127.0.0.1:9100",
  "--data-dir": "cargo run --locked -p volts-broker --bin volts-broker -- --data-dir ./volts-data",
  "--transactions": "cargo run --locked -p volts-broker --bin volts-broker -- --data-dir ./volts-data --transactions",
  "PUBLISH": '{"op":"PUBLISH","rid":"p1","topic":"sensors","key":"S-1048","data":{"status":"ONLINE","value":"0"}}',
  "SUBSCRIBE": '{"op":"SUBSCRIBE","rid":"s1","sid":"online","topic":"sensors","mode":"snapshot_live","where":"/status = \'ONLINE\'"}',
  "HELLO": '{"op":"HELLO","rid":"h1","versions":[1],"client":"docs","capabilities":["snapshot","progress"]}',
  "SUBSCRIBE_VIEWPORT": '{"op":"SUBSCRIBE_VIEWPORT","rid":"vp-1","subId":"fixed","topic":"sensors","orderBy":{"field":"/sensor","direction":"asc"},"offset":0,"limit":50}',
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

function cliCommand(name) {
  return name.replace(/[A-Z]/g, (ch, i) => (i ? "-" : "") + ch.toLowerCase());
}

function signature(item) {
  if (item.signature) return item.signature;
  if (item.kind === "cli-flag") return `${item.name}${item.takesValue === false ? "" : " <value>"}${item.default ? `  default ${item.default}` : ""}`;
  if (item.kind === "cli-command") return `volts-cli ${cliCommand(item.name)}`;
  if (item.kind === "wire-op") return `op: "${item.name}"`;
  if (item.kind === "error-code") return `code: "${item.name}"`;
  if (item.kind === "capability") return item.name;
  if (item.kind === "http-route") return item.name;
  if (item.kind === "query-method") return item.owner ? `Query.${item.name}` : item.name;
  return `${item.owner ? item.owner + "." : ""}${item.name}`;
}

function returns(item) {
  if (item.kind === "cli-flag") return "Process starts with this setting, or exits if validation fails.";
  if (item.kind === "cli-command") return "Command output on stdout, or a nonzero exit. This card uses volts-cli, not the volts application binary.";
  if (item.kind === "wire-op") return item.reply || (item.direction === "receive" ? "Broker-emitted frame. Do not send it." : "A matching reply frame, delivery frames, or ERROR.");
  if (item.kind === "error-code") return "ERROR frame. Check retryable before repeating a write.";
  if (item.kind === "capability") return "WELCOME.extensions entry when the broker accepts the offer.";
  if (item.kind === "http-route") return item.websocket ? "WebSocket upgrade on the admin listener." : "HTTP response from the admin listener.";
  if (item.kind === "binary-codec") return "Decoded payload or a codec error. This is not a live binary socket.";
  return "See the language client. Failures surface as that client's error type.";
}

function errors(item) {
  if (item.kind === "error-code") return item.name;
  if (item.kind === "cli-flag" || item.kind === "cli-command") return "Invalid values fail startup or the command.";
  if (item.kind === "http-route") return "HTTP 401 when an admin token is required and missing. HTTP 405 if the method is wrong.";
  return "BAD_SCHEMA, UNSUPPORTED, UNSUPPORTED_CAPABILITY, or a transport error, depending on the call.";
}

function paramsTable(item) {
  const rows = [];
  if (item.kind === "cli-flag") {
    rows.push(["flag", item.name, item.takesValue === false ? "Boolean switch; do not append a value" : (item.default ? `Default ${item.default}` : "Requires a value")]);
    if (item.docs) rows.push(["docs", "—", item.docs]);
  } else if (item.kind === "http-route") {
    rows.push(["method", item.method, "HTTP method"]);
    rows.push(["path", item.path, "Admin listener path"]);
    rows.push(["effect", item.effect ?? "see HTTP chapter", item.demo ? "Present only with --demo" : "Listener effect"]);
    rows.push(["auth", item.auth ? "Bearer token when configured" : "Open on the local listener", "Admin authentication"]);
  } else if (item.kind === "wire-op") {
    rows.push(["op", item.name, `${item.direction ?? "send"} on ${item.listener ?? "json"}`]);
    for (const field of item.required ?? []) rows.push(["required", field, "Required field"]);
    if (item.capability) rows.push(["capability", item.capability, "Negotiate before sending"]);
  } else {
    rows.push(["name", item.owner ? `${item.owner}.${item.name}` : item.name, item.docs || item.signature || "See the signature"]);
  }
  return `<div class="tablewrap"><table><thead><tr><th>Parameter</th><th>Name</th><th>Notes</th></tr></thead><tbody>${
    rows.map(([a, b, c]) => `<tr><td>${html(a)}</td><td><code>${html(b)}</code></td><td>${html(c)}</td></tr>`).join("")
  }</tbody></table></div>`;
}

const groups = [
  ["cli-flag", "Broker CLI flags"],
  ["cli-command", "CLI commands"],
  ["wire-op", "Wire operations"],
  ["capability", "Negotiated capabilities"],
  ["http-route", "HTTP routes"],
  ["error-code", "Error codes"],
  ["query-method", "Query builder methods"],
  ["sdk-export", "TypeScript exports"],
  ["sdk-type", "SDK types"],
  ["sdk-method", "SDK methods"],
  ["binary-codec", "Binary codecs"],
];

const surfaces = [
  ["Rust SDK", "#examples/rust-readings", (item) => item.language === "rust"],
  ["TypeScript SDK", "#typescript", (item) => item.language === "typescript" && item.kind !== "query-method"],
  ["Python SDK", "#examples/python-readings", (item) => item.language === "python"],
  ["C SDK", "#examples/c-readings", (item) => item.language === "c"],
  ["C++ SDK", "#examples/cpp-readings", (item) => item.language === "cpp"],
  ["Java SDK", "#examples/java-readings", (item) => item.language === "java"],
  ["C# SDK", "#examples/csharp-readings", (item) => item.language === "csharp"],
  ["Go SDK", "#sdks/sdks-negotiated-clients", (item) => item.language === "go"],
  ["Embed API", "#api/api-sdk-method", (item) => item.language === "embed"],
  ["Query builders", "#query-builders", (item) => item.kind === "query-method"],
  ["WebSocket commands", "#wire", (item) => item.kind === "wire-op"],
  ["Negotiated capabilities", "#wire", (item) => item.kind === "capability"],
  ["HTTP endpoints", "#http", (item) => item.kind === "http-route"],
  ["Binary frames", "#binary", (item) => item.kind === "binary-codec" || item.language === "binary"],
  ["CLI and configuration", "#configuration", (item) => item.kind === "cli-flag" || item.kind === "cli-command"],
  ["Error codes", "#errors", (item) => item.kind === "error-code"],
];

function evidenceOf(item) {
  return verified.examples[item.id]?.evidence ?? verified.examples[item.id]?.verified ?? "untested";
}

function surfaceCounts(match) {
  const rows = inventory.items.filter(match);
  const counts = { documented: rows.length, compiled: 0, parsed: 0, linked: 0, other: 0 };
  for (const item of rows) {
    const evidence = evidenceOf(item);
    if (evidence === "compiled" || evidence === "live") counts.compiled += 1;
    else if (evidence === "parsed") counts.parsed += 1;
    else if (evidence === "linked") counts.linked += 1;
    else counts.other += 1;
  }
  return counts;
}

const surfaceRows = surfaces.map(([name, href, match]) => ({ name, href, ...surfaceCounts(match) }));
const surfaceTotals = surfaceRows.reduce((acc, row) => ({
  documented: acc.documented + row.documented,
  compiled: acc.compiled + row.compiled,
  parsed: acc.parsed + row.parsed,
  linked: acc.linked + row.linked,
  other: acc.other + row.other,
}), { documented: 0, compiled: 0, parsed: 0, linked: 0, other: 0 });
if (surfaceTotals.documented !== inventory.items.length) {
  throw new Error(`Surface totals drifted: ${JSON.stringify(surfaceTotals)} inventory ${inventory.items.length}`);
}

const evidence = verified.evidence ?? {};
let api = `<p class="lead">Public items extracted from source. Each entry lists owner, signature, parameters, returns, errors, evidence level and one example.</p>
<p>Maintainer generation commands are in <a href="#about">About this guide</a> and <code>docs/website.md</code>.</p>
<p id="api-coverage"><strong>${inventory.items.length}</strong> public items documented. Evidence: <strong>${evidence.live ?? 0}</strong> live, <strong>${evidence.compiled ?? 0}</strong> compiled, <strong>${evidence.parsed ?? 0}</strong> parsed, <strong>${evidence["symbol-only"] ?? 0}</strong> symbol-only, <strong>${evidence.linked ?? 0}</strong> linked, <strong>${evidence.untested ?? 0}</strong> untested. Parsing JSON or matching a source file is not a behavior check.</p>
<p>The wire inventory lists accepted commands, emitted events and replication frames separately. Planned spec names are not sendable. See <code>website/data/wire-registry.json</code>.</p>
<h2 id="api-surfaces">Surfaces<a class="anchor" href="#api/api-surfaces">#</a></h2>
<p>Counts come from <code>website/data/api-inventory.json</code> and <code>website/data/api-examples.json</code>.</p>
<div class="tablewrap"><table id="api-surface-table"><thead><tr><th>Surface</th><th>Items documented</th><th>Compiled or live</th><th>Parsed</th><th>Linked usage</th><th>Other evidence</th></tr></thead><tbody>
${surfaceRows.map((row) => `<tr><td><a href="${row.href}">${html(row.name)}</a></td><td>${row.documented}</td><td>${row.compiled}</td><td>${row.parsed}</td><td>${row.linked}</td><td>${row.other}</td></tr>`).join("\n")}
<tr><th>Total</th><th>${surfaceTotals.documented}</th><th>${surfaceTotals.compiled}</th><th>${surfaceTotals.parsed}</th><th>${surfaceTotals.linked}</th><th>${surfaceTotals.other}</th></tr>
</tbody></table></div>`;

for (const [kind, title] of groups) {
  const rows = inventory.items.filter((item) => item.kind === kind);
  api += `<h2 id="api-${kind}">${title}<a aria-label="Link to ${title}" class="anchor" href="#api/api-${kind}">#</a></h2>`;
  for (const item of rows) {
    const example = exampleFor(item);
    const evidenceLabel = example.evidence ?? example.verified ?? "untested";
    const exampleHtml = example.href
      ? `<p><a href="${html(example.href)}">${html(example.snippet)}</a></p>`
      : example.copy === false
        ? `<p>Received or internal frame. Do not copy this as a client request.</p><div class="codebox"><div><span>Received frame</span></div><pre tabindex="0"><code>${html(example.snippet)}</code></pre></div>`
        : `<div class="codebox"><div><span>Example</span><button class="copy">Copy</button></div><pre tabindex="0"><code>${html(example.snippet)}</code></pre></div>`;
    api += `<article class="api-item" id="api-${html(item.id).replaceAll(".", "-")}" data-api-id="${html(item.id)}">
<p class="api-name"><code>${html(item.owner ? item.owner + "." + item.name : item.name)}</code></p>
<p><strong>Signature.</strong> <code>${html(signature(item))}</code></p>
<p><strong>Parameters.</strong></p>
${paramsTable(item)}
<p><strong>Returns.</strong> ${html(returns(item))}</p>
<p><strong>Errors.</strong> ${html(errors(item))}</p>
<p><strong>Evidence.</strong> ${html(evidenceLabel)}</p>
${exampleHtml}
</article>`;
  }
}

function slug(text) {
  return text.toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-|-$/g, "");
}

function inlineMd(text) {
  return html(text)
    .replace(/\[([^\]]+)\]\(([^)]+)\)/g, (_, label, href) => {
      const mapped = href
        .replace(/^\.\.\/adr\//, "https://github.com/etaubman/volts/blob/main/docs/adr/")
        .replace(/^\.\.\/runbooks\//, "https://github.com/etaubman/volts/blob/main/docs/runbooks/")
        .replace(/^\.\.\//, "https://github.com/etaubman/volts/blob/main/docs/");
      return `<a href="${mapped}">${label}</a>`;
    })
    .replace(/`([^`]+)`/g, "<code>$1</code>")
    .replace(/\*\*([^*]+)\*\*/g, "<strong>$1</strong>");
}

function renderRelease(md, prefix = "changelog-", primaryRelease = false) {
  const lines = md.replaceAll("\r\n", "\n").split("\n");
  const out = [];
  let list = null;
  let table = null;
  const closeList = () => { if (list) { out.push(`</${list}>`); list = null; } };
  const closeTable = () => {
    if (!table) return;
    out.push("<div class=\"tablewrap\"><table><thead><tr>" + table[0].map((c) => `<th>${inlineMd(c)}</th>`).join("") + "</tr></thead><tbody>");
    for (const row of table.slice(1)) out.push("<tr>" + row.map((c) => `<td>${inlineMd(c)}</td>`).join("") + "</tr>");
    out.push("</tbody></table></div>");
    table = null;
  };
  for (const line of lines) {
    if (/^\|/.test(line)) {
      closeList();
      const cells = line.split("|").slice(1, -1).map((c) => c.trim());
      if (cells.every((c) => /^:?-+:?$/.test(c))) continue;
      table = table ?? [];
      table.push(cells);
      continue;
    }
    closeTable();
    const heading = line.match(/^(#{1,3})\s+(.*)$/);
    if (heading) {
      closeList();
      const level = heading[1].length + 1;
      const slugged = slug(heading[2]);
      const id = primaryRelease && slugged === "highlights" ? "changelog-highlights" : prefix + slugged;
      out.push(`<h${level} id="${id}">${inlineMd(heading[2])}<a class="anchor" href="#changelog/${id}">#</a></h${level}>`);
      continue;
    }
    const item = line.match(/^[-*]\s+(.*)$/);
    if (item) {
      if (list !== "ul") { closeList(); out.push("<ul>"); list = "ul"; }
      out.push(`<li>${inlineMd(item[1])}</li>`);
      continue;
    }
    const numbered = line.match(/^\d+\.\s+(.*)$/);
    if (numbered) {
      if (list !== "ol") { closeList(); out.push("<ol>"); list = "ol"; }
      out.push(`<li>${inlineMd(numbered[1])}</li>`);
      continue;
    }
    closeList();
    if (!line.trim()) continue;
    out.push(`<p>${inlineMd(line)}</p>`);
  }
  closeList();
  closeTable();
  return out.join("\n");
}

const changelog = `<p class="lead">Release notes for Volts, starting with v0.1.4. Later versions will add files under <code>docs/releases/</code>.</p>
${renderRelease(release, "changelog-v0-3-0-", true)}
${renderRelease(previousRelease, "changelog-v0-2-0-")}
<p>Upgrade and rollback: <a href="https://github.com/etaubman/volts/blob/main/docs/runbooks/upgrade-rollback.md">upgrade-rollback.md</a>.</p>`;

const architecture = `<div class="codebox"><div><span>Shell</span><button class="copy">Copy</button></div><pre tabindex="0"><code>cargo run --locked -p volts-broker --bin volts-broker -- --data-dir ./volts-data --ws-bind 127.0.0.1:9000 --admin-bind 127.0.0.1:9100</code></pre></div>
<p class="lead">Implementation facts from this checkout. Numbers cite source constants or recorded tests.</p>
<h2 id="arch-system">System diagram<a class="anchor" href="#architecture-detail/arch-system">#</a></h2>
<figure class="arch-diagram">
<svg role="img" aria-labelledby="arch-system-title arch-system-desc" viewBox="0 0 640 160" width="640" height="160">
<title id="arch-system-title">Volts system</title>
<desc id="arch-system-desc">Clients and the console reach one broker process. Optional journal and replica sit beside that process.</desc>
<rect x="16" y="20" width="140" height="44" rx="4" fill="none" stroke="currentColor"/>
<text x="86" y="47" text-anchor="middle" fill="currentColor" font-size="12">JSON clients</text>
<rect x="176" y="20" width="140" height="44" rx="4" fill="none" stroke="currentColor"/>
<text x="246" y="47" text-anchor="middle" fill="currentColor" font-size="12">Admin HTTP</text>
<rect x="16" y="96" width="300" height="44" rx="4" fill="none" stroke="currentColor"/>
<text x="166" y="123" text-anchor="middle" fill="currentColor" font-size="12">Broker process</text>
<rect x="360" y="96" width="120" height="44" rx="4" fill="none" stroke="currentColor"/>
<text x="420" y="123" text-anchor="middle" fill="currentColor" font-size="12">Journal</text>
<rect x="500" y="96" width="120" height="44" rx="4" fill="none" stroke="currentColor"/>
<text x="560" y="123" text-anchor="middle" fill="currentColor" font-size="12">Replica</text>
<path d="M86 64V96M246 64V96M316 118H360M480 118H500" fill="none" stroke="currentColor"/>
</svg>
<figcaption>Sources: <code>crates/volts-broker/src/main.rs</code>, <code>crates/volts-broker/src/server.rs</code>.</figcaption>
</figure>
<h2 id="arch-threading">Threading and runtime<a class="anchor" href="#architecture-detail/arch-threading">#</a></h2>
<div class="tablewrap"><table><thead><tr><th>Component</th><th>Runtime</th><th>Source</th></tr></thead><tbody>
<tr><td>Broker binary</td><td><code>#[tokio::main]</code> multi-thread default</td><td><code>crates/volts-broker/src/main.rs</code></td></tr>
<tr><td>Allocator</td><td>mimalloc global allocator</td><td><code>crates/volts-broker/src/main.rs</code></td></tr>
<tr><td>Topic mutation</td><td>Single topic owner applies commits</td><td><code>crates/volts-broker/src/topic_owner.rs</code></td></tr>
<tr><td>Sessions</td><td>WebSocket tasks read frames and enqueue delivery</td><td><code>crates/volts-broker/src/server.rs</code></td></tr>
</tbody></table></div>
<h2 id="arch-write">Write path<a class="anchor" href="#architecture-detail/arch-write">#</a></h2>
<figure class="arch-diagram">
<svg role="img" aria-labelledby="arch-write-title arch-write-desc" viewBox="0 0 720 280" width="720" height="280">
<title id="arch-write-title">Write path sequence</title>
<desc id="arch-write-desc">Client publish, session check, topic owner commit, optional journal, ACK, subscriber fan-out.</desc>
<text x="40" y="24" fill="currentColor" font-size="12">Client</text>
<text x="180" y="24" fill="currentColor" font-size="12">Session</text>
<text x="330" y="24" fill="currentColor" font-size="12">Topic owner</text>
<text x="500" y="24" fill="currentColor" font-size="12">Journal</text>
<text x="620" y="24" fill="currentColor" font-size="12">Subscriber</text>
<path d="M50 36 V260 M190 36 V260 M350 36 V260 M520 36 V260 M640 36 V260" stroke="currentColor" fill="none"/>
<path d="M50 60 H190" stroke="currentColor"/><text x="70" y="54" fill="currentColor" font-size="11">PUBLISH</text>
<path d="M190 90 H350" stroke="currentColor"/><text x="210" y="84" fill="currentColor" font-size="11">validate + route</text>
<path d="M350 120 H520" stroke="currentColor"/><text x="370" y="114" fill="currentColor" font-size="11">append if durable</text>
<path d="M350 150 H190" stroke="currentColor"/><text x="210" y="144" fill="currentColor" font-size="11">receipt</text>
<path d="M190 180 H50" stroke="currentColor"/><text x="70" y="174" fill="currentColor" font-size="11">ACK</text>
<path d="M350 210 H640" stroke="currentColor"/><text x="370" y="204" fill="currentColor" font-size="11">UPSERT / REMOVE</text>
</svg>
<figcaption>The ACK and the subscriber frame are separate observations of the same commit. See <a href="#write-path">Write path</a>.</figcaption>
</figure>
<h2 id="arch-read">Read and subscription path<a class="anchor" href="#architecture-detail/arch-read">#</a></h2>
<p><code>Engine::subscribe_begin</code> records <code>cut = committed_offset()</code>, registers the subscription, and emits <code>SNAPSHOT_BEGIN</code>. Live changes after the cut are held until <code>SNAPSHOT_END</code>. A change to a key the scan has not reached saves the preimage at the cut. Source: <code>crates/volts-broker/src/engine.rs</code>.</p>
<figure class="arch-diagram">
<svg role="img" aria-labelledby="arch-read-title arch-read-desc" viewBox="0 0 740 340" width="740" height="340">
<title id="arch-read-title">Read path sequence</title>
<desc id="arch-read-desc">Client SUBSCRIBE, session routes to the topic owner, owner records the cut, scans the store, sends SNAPSHOT_BEGIN, ROWS and SNAPSHOT_END, then releases held deltas.</desc>
<text x="36" y="22" fill="currentColor" font-size="12">Client</text>
<text x="190" y="22" fill="currentColor" font-size="12">Session</text>
<text x="360" y="22" fill="currentColor" font-size="12">Topic owner</text>
<text x="560" y="22" fill="currentColor" font-size="12">Store</text>
<path d="M50 32 V328 M210 32 V328 M390 32 V328 M580 32 V328" stroke="currentColor" fill="none"/>
<path d="M50 56 H210" stroke="currentColor"/><text x="78" y="50" fill="currentColor" font-size="11">SUBSCRIBE</text>
<path d="M210 84 H390" stroke="currentColor"/><text x="230" y="78" fill="currentColor" font-size="11">subscribe_begin</text>
<path d="M390 112 H580" stroke="currentColor"/><text x="410" y="106" fill="currentColor" font-size="11">cut = committed_offset</text>
<path d="M390 140 H210" stroke="currentColor"/><text x="230" y="134" fill="currentColor" font-size="11">SNAPSHOT_BEGIN</text>
<path d="M210 168 H50" stroke="currentColor"/><text x="78" y="162" fill="currentColor" font-size="11">SNAPSHOT_BEGIN</text>
<path d="M390 196 H580" stroke="currentColor"/><text x="410" y="190" fill="currentColor" font-size="11">scan keys / preimages</text>
<path d="M390 224 H50" stroke="currentColor"/><text x="78" y="218" fill="currentColor" font-size="11">ROWS</text>
<path d="M390 252 H50" stroke="currentColor"/><text x="78" y="246" fill="currentColor" font-size="11">SNAPSHOT_END</text>
<path d="M580 280 H390" stroke="currentColor"/><text x="410" y="274" fill="currentColor" font-size="11">later write held</text>
<path d="M390 308 H50" stroke="currentColor"/><text x="78" y="302" fill="currentColor" font-size="11">UPSERT / REMOVE</text>
</svg>
<figcaption>Snapshot-then-delta for one full-image subscription: the image is the store at the cut, then later matching changes for that subscription. A filter, conflation or a dropping consumer can omit frames. Source: <code>crates/volts-broker/src/engine.rs</code>.</figcaption>
</figure>
<h2 id="arch-journal">Journal, checkpoints, compaction<a class="anchor" href="#architecture-detail/arch-journal">#</a></h2>
<div class="tablewrap"><table><thead><tr><th>Field</th><th>Bytes</th><th>Source</th></tr></thead><tbody>
<tr><td>Segment magic <code>VLOG</code></td><td>4</td><td><code>format.rs MAGIC_SEGMENT</code></td></tr>
<tr><td>format_version</td><td>4</td><td>1 or <code>0x0001_0001</code></td></tr>
<tr><td>generation</td><td>16</td><td>SegmentHeader</td></tr>
<tr><td>partition</td><td>4</td><td>SegmentHeader</td></tr>
<tr><td>first_offset</td><td>8</td><td>SegmentHeader</td></tr>
<tr><td>created_ns</td><td>8</td><td>SegmentHeader</td></tr>
<tr><td>header_crc</td><td>4</td><td>CRC32C of header with CRC bytes zeroed</td></tr>
<tr><td>Record</td><td>4 + payload + 4</td><td><code>wrap_record</code>: LE length, payload, CRC32C</td></tr>
</tbody></table></div>
<p>Broker journal segments roll at 8 MiB on both <code>ci_defaults</code> and <code>desktop-8g</code>. Source: <code>wal_segment_bytes</code> in <code>crates/volts-model/src/memory_profile.rs</code>, passed through <code>crates/volts-broker/src/server.rs</code> and <code>durable_lane.rs</code>. The journal also initializes at 8 MiB in <code>crates/volts-storage/src/journal.rs</code>. <code>VOLTS_WAL_SEGMENT_BYTES</code> overrides the threshold and is raised to a 4,096-byte minimum. Compaction deletes whole sealed segments. The format module still defines <code>DEFAULT_SEGMENT_BYTES = 256 MiB</code>; that constant is not the broker rotation threshold. Each segment starts with a 48-byte header. A record is a 4-byte little-endian length, the payload and a CRC32C checksum. Checkpoint writes the store at the committed offset and prunes older cuts (<code>DurablePartition::checkpoint</code>). Compaction deletes sealed segments behind the retain floor (<code>compact_sealed_segments</code>). Defaults: <code>--checkpoint-interval-secs 30</code>, <code>--checkpoint-every-commits 5000</code>, <code>--checkpoint-retain 2</code>.</p>
<h2 id="arch-wire">Wire framing<a class="anchor" href="#architecture-detail/arch-wire">#</a></h2>
<p>Live clients use one JSON object per WebSocket text frame, subprotocol <code>flux.json.v1</code>. Limits from <code>Limits::default_r1()</code>: max frame 1,048,576 bytes, payload 262,144, batch 256, nesting 32, subscriptions 128.</p>
<div class="tablewrap"><table><thead><tr><th>Offset</th><th>Size</th><th>Field</th></tr></thead><tbody>
<tr><td>0</td><td>4</td><td>total_len BE</td></tr>
<tr><td>4</td><td>1</td><td>major = 1</td></tr>
<tr><td>5</td><td>1</td><td>command</td></tr>
<tr><td>6</td><td>2</td><td>flags BE</td></tr>
<tr><td>8</td><td>4</td><td>topic_handle BE</td></tr>
<tr><td>12</td><td>4</td><td>sub_handle BE</td></tr>
<tr><td>16</td><td>8</td><td>source_offset BE</td></tr>
<tr><td>24</td><td>8</td><td>ingest_ns BE</td></tr>
<tr><td>32</td><td>8</td><td>correlation BE</td></tr>
<tr><td>40</td><td>4</td><td>extension length BE</td></tr>
</tbody></table></div>
<p>Source: <code>crates/volts-protocol/src/binary.rs</code>. Payload starts at byte 44 when the extension length is zero. The live examples use JSON.</p>
<h2 id="arch-replication">Replication and failover<a class="anchor" href="#architecture-detail/arch-replication">#</a></h2>
<figure class="arch-diagram">
<svg role="img" aria-labelledby="arch-repl-title arch-repl-desc" viewBox="0 0 980 680" width="980" height="680">
<title id="arch-repl-title">Replication failover sequence</title>
<desc id="arch-repl-desc">Replica receives REPL_ENTRIES, primary fails, operator promotes the replica, replica persists a new epoch and sends REPL_FENCE, clients reconnect.</desc>
<text x="80" y="24" text-anchor="middle" fill="currentColor" font-size="12">Primary</text>
<text x="300" y="24" text-anchor="middle" fill="currentColor" font-size="12">Replica(s)</text>
<text x="560" y="24" text-anchor="middle" fill="currentColor" font-size="12">Fence/lease authority</text>
<text x="840" y="24" text-anchor="middle" fill="currentColor" font-size="12">Client</text>
<path d="M80 36 V660 M300 36 V660 M560 36 V660 M840 36 V660" stroke="currentColor" fill="none"/>
<text x="190" y="62" text-anchor="middle" fill="currentColor" font-size="11">REPL_FROM</text>
<path d="M300 74 H80" stroke="currentColor"/>
<text x="190" y="112" text-anchor="middle" fill="currentColor" font-size="11">REPL_ENTRIES</text>
<path d="M80 124 H300" stroke="currentColor"/>
<path d="M300 156 H336 V172 H300" stroke="currentColor"/>
<text x="348" y="168" fill="currentColor" font-size="11">append replica WAL</text>
<text x="100" y="210" fill="currentColor" font-size="11">primary unreachable</text>
<path d="M80 222 H112" stroke="currentColor"/>
<path d="M300 254 H336 V270 H300" stroke="currentColor"/>
<text x="348" y="266" fill="currentColor" font-size="11">POST promote</text>
<text x="430" y="308" text-anchor="middle" fill="currentColor" font-size="11">persist epoch + 1</text>
<path d="M300 322 H560" stroke="currentColor"/>
<text x="190" y="360" text-anchor="middle" fill="currentColor" font-size="11">REPL_FENCE</text>
<path d="M300 372 H80" stroke="currentColor"/>
<path d="M80 404 H112" stroke="currentColor"/>
<text x="124" y="412" fill="currentColor" font-size="11">persist fence</text>
<text x="100" y="452" fill="currentColor" font-size="11">writes return NOT_LEADER</text>
<text x="570" y="500" text-anchor="middle" fill="currentColor" font-size="11">HELLO with highest epoch</text>
<path d="M840 514 H300" stroke="currentColor"/>
<text x="570" y="552" text-anchor="middle" fill="currentColor" font-size="11">WELCOME from new leader</text>
<path d="M300 566 H840" stroke="currentColor"/>
</svg>
<figcaption>Live replica failover uses <code>crates/volts-broker/src/replication.rs</code>. The fence/lease authority lane is the persisted <code>replication_epoch.json</code> record, not a separate process. Frames and routes: <code>REPL_FROM</code>, <code>REPL_ENTRIES</code>, <code>POST /admin/v1/replication/promote</code>, <code>REPL_FENCE</code>. <code>crates/volts-raft</code> is the separate <code>--cluster-dir</code> simulation, not this shipping path.</figcaption>
</figure>
<ol>
<li>Start the primary with <code>--data-dir</code>.</li>
<li>Start the replica with <code>--replicate-from</code> pointing at the primary admin endpoint. The replica opens the admin WebSocket and sends <code>REPL_FROM</code>.</li>
<li>The primary streams <code>REPL_ENTRIES</code>. Read <code>GET /admin/v1/replication</code> and compare offsets.</li>
<li>Quiesce writes, record source offsets and epoch, verify target catch-up on every topic, ownership and reseed status, then independently isolate the former writer. Stop if any check cannot be proven.</li>
<li>Promote the replica with <code>POST /admin/v1/replication/promote</code> only after that isolation. Promotion persists <code>epoch + 1</code> in <code>replication_epoch.json</code> before the replica accepts writes.</li>
<li>The promoted replica attempts <code>REPL_FENCE</code> toward the former primary. <code>POST /admin/v1/replication/fence</code> acts on the broker that receives it. A partition can prevent that message and leave two writers. Follow the <a href="#clustering/clustering-rehearse-a-planned-promotion">guarded planned promotion</a>.</li>
</ol>
<div class="tablewrap"><table><thead><tr><th>Failure</th><th>Result</th></tr></thead><tbody>
<tr><td>Async replica lag</td><td>Acknowledged writes may be missing after promotion</td></tr>
<tr><td>Promote without fence</td><td>Split brain risk if the old primary still accepts writes</td></tr>
<tr><td><code>--promote-after-ms</code></td><td>Off by default; automatic promotion can split-brain on a partition</td></tr>
<tr><td>Sync-ack timeout</td><td><code>REPLICATION_TIMEOUT</code>; default wait 1000 ms</td></tr>
</tbody></table></div>
<h2 id="arch-backpressure">Backpressure<a class="anchor" href="#architecture-detail/arch-backpressure">#</a></h2>
<div class="tablewrap"><table><thead><tr><th>Policy</th><th>When the backlog is full</th></tr></thead><tbody>
<tr><td><code>drop_newest</code> (default)</td><td>Discard the incoming message; subscriber sees a <code>dseq</code> gap</td></tr>
<tr><td><code>drop_oldest</code></td><td>Discard the oldest backlogged message</td></tr>
<tr><td><code>disconnect</code></td><td><code>SLOW_CLIENT</code> and close</td></tr>
<tr><td><code>conflate</code></td><td>Keep the latest change per key</td></tr>
</tbody></table></div>
<p>Source: <code>crates/volts-broker/src/subscriber_delivery.rs</code> and <code>docs/protocol.md</code>. Test: <code>crates/volts-broker/tests/ws_slow_client.rs</code>.</p>
<h2 id="arch-memory">Memory profiles<a class="anchor" href="#architecture-detail/arch-memory">#</a></h2>
<div class="tablewrap"><table><thead><tr><th>Profile</th><th>delivery_queue_capacity</th><th>Source</th></tr></thead><tbody>
<tr><td><code>ci_defaults</code> (512 MB budget)</td><td>256</td><td><code>crates/volts-model/src/memory_profile.rs</code></td></tr>
<tr><td><code>desktop-8g</code></td><td>65,536</td><td>same file; CLI <code>--memory-profile desktop-8g</code></td></tr>
</tbody></table></div>
<p>Snapshot catch-up hold defaults to <code>DEFAULT_SNAPSHOT_CATCHUP_BYTES = 64 MiB</code>.</p>
<h2 id="arch-guarantees">Guarantees and limits<a class="anchor" href="#architecture-detail/arch-guarantees">#</a></h2>
<div class="tablewrap"><table><thead><tr><th>Guarantee</th><th>Why it holds</th></tr></thead><tbody>
<tr><td>Per-topic commit order</td><td>One topic owner assigns offsets</td></tr>
<tr><td>Snapshot then deltas</td><td>Cut recorded at subscribe; later writes held until SNAPSHOT_END</td></tr>
<tr><td>Durable recovery</td><td>Checkpoint plus contiguous journal prefix</td></tr>
<tr><td>Filter exit</td><td>Owner emits REMOVE FILTER_EXIT when a row stops matching</td></tr>
</tbody></table></div>
<p>WSL2 recorded figures, including 124 µs p99 with one reader at 200,000 writes/s, are on <a href="#performance">Performance</a> and in <a href="https://github.com/etaubman/volts/blob/main/docs/operations/wsl2-performance.md">docs/operations/wsl2-performance.md</a>.</p>
<h2 id="arch-recovery">Recovery<a class="anchor" href="#architecture-detail/arch-recovery">#</a></h2>
<p>Volatile state is lost on restart. Journaled recovery loads a checkpoint and replays the contiguous committed prefix. A subscriber resumes from generation and offset while history remains.</p>`;

const guides = `<div class="codebox"><div><span>Shell</span><button class="copy">Copy</button></div><pre tabindex="0"><code>./examples/run rust readings</code></pre></div>
<p class="lead">Numbered recipes that use programs and flags in this checkout.</p>
<h2 id="guides-pubsub">Publish and subscribe<a class="anchor" href="#guides/guides-pubsub">#</a></h2>
<ol><li>Start a broker.</li><li>Run <code>./examples/run rust readings</code>.</li><li>Match the ACK key and offset to the UPSERT.</li></ol>
<h2 id="guides-queries">Query with the fluent builder<a class="anchor" href="#guides/guides-queries">#</a></h2>
<ol><li>Offer <code>dx_extensions_v1</code> and <code>dx_query_v1</code>.</li><li>Run <code>./examples/run typescript query</code>.</li><li>See <a href="#query-builders">Query builders</a>.</li></ol>
<h2 id="guides-history">Replay from a saved offset<a class="anchor" href="#guides/guides-history">#</a></h2>
<ol><li>Save generation and offset.</li><li>Run <code>./examples/run rust replay</code>.</li><li>After <code>CURSOR_EXPIRED</code>, take a new snapshot.</li></ol>
<h2 id="guides-txn">Enable transactions<a class="anchor" href="#guides/guides-txn">#</a></h2>
<ol><li>Start with <code>--data-dir</code> and <code>--transactions</code>.</li><li>Negotiate <code>dx_txn_v1</code>.</li><li>Do not combine with <code>--cluster-dir</code>.</li></ol>
<h2 id="guides-queues">Claim a job<a class="anchor" href="#guides/guides-queues">#</a></h2>
<ol><li>Start with <code>--work-queues</code>, auth and a data directory.</li><li>See <a href="#queues">Claim work from a queue</a>.</li></ol>
<h2 id="guides-cluster">Replicate and fail over<a class="anchor" href="#guides/guides-cluster">#</a></h2>
<ol><li>Start a replica with <code>--replicate-from</code>.</li><li>Fence, then promote.</li><li>See <a href="#clustering">Replicate and fail over</a>.</li></ol>
<h2 id="guides-operate">Check health<a class="anchor" href="#guides/guides-operate">#</a></h2>
<ol><li><code>curl -fsS http://127.0.0.1:9100/healthz</code></li><li><code>curl -fsS http://127.0.0.1:9100/readyz</code></li><li><code>curl -fsS http://127.0.0.1:9100/metrics</code></li></ol>
<h2 id="guides-upgrade">Upgrade<a class="anchor" href="#guides/guides-upgrade">#</a></h2>
<ol><li>Read <a href="https://github.com/etaubman/volts/blob/main/docs/runbooks/upgrade-rollback.md">upgrade-rollback.md</a>.</li><li>After the first transaction, keep a v0.1.4 or later reader.</li></ol>`;

await writeFile(new URL("website/data/generated-pages.json", root), JSON.stringify({
  api, changelog, architecture, guides,
  coverage: { documented: inventory.items.length, total: inventory.items.length, missing: [] },
}, null, 2) + "\n");
console.log("Rendered generated page bodies");
