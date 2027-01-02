// v0.3.0 public guide sections (imported by rewrite-docs.mjs).
export const extraChapters = [
  ["python", "Guides", "Python client"],
  ["java", "Guides", "Java client"],
  ["csharp", "Guides", ".NET client"],
  ["go", "Guides", "Go client"],
  ["c", "Guides", "C client"],
  ["cpp", "Guides", "C++ client"],
  ["react", "Guides", "React client"],
  ["connect", "Operations", "VOLTS Connect (preview)"],
  ["native-codecs", "Operations", "Native codecs (opt-in)"],
  ["qualification", "Operations", "Test campaign"],
];

export const extraLeads = {
  python: "Open VoltsSession, subscribe to snapshot plus live rows, and match receipts to UPSERT frames.",
  java: "Connect with VoltsSession or VoltsPipelinedSession for async delivery streams.",
  csharp: "Use VoltsSession.ConnectAsync, ConnectDxAsync, or ConnectStreamsAsync for changefeed traffic.",
  go: "Use volts.Connect for reads with a background reader, or ConnectStream for manual SUBSCRIBE frames.",
  c: "Open a session with volts_session_open, volts_session_open_dx, or volts_session_open_streams.",
  cpp: "The C++17 Session wrapper owns frames; open_streams enables changefeed HELLO negotiation.",
  react: "React hooks wrap @volts/client; the package does not open sockets on its own.",
  connect: "Preview integration workspace: bridge verification, columnar transfers, and gRPC workers. Not started by the broker.",
  "native-codecs": "Experimental SBE and Protobuf WebSocket profiles. Off by default; requires native-codecs build and codec flags.",
  qualification: "What scheduled CI and local gates check. This is evidence inventory, not a product guarantee.",
};

const conf = (id, title, body) =>
  `<h2 id="${id}">${title}<a class="anchor" href="#configuration/${id}">#</a></h2>\n${body}`;

export const extraPages = {
  python: `<p class="lead">${extraLeads.python}</p>
<h2 id="python-connect">Connect<a class="anchor" href="#python/python-connect">#</a></h2>
<p><code>VoltsSession.open(url, token=…)</code> or <code>async with VoltsSession(…)</code> sends HELLO and validates WELCOME. Pass <code>changefeed=True</code> when you will send <code>SUBSCRIBE_CHANGES</code> yourself.</p>
<h2 id="python-streaming">Snapshot and live stream<a class="anchor" href="#python/python-streaming">#</a></h2>
<p><code>subscribe_sow(sid, topic, where=…)</code> registers a snapshot-live subscription. Drain with <code>receive()</code> or attach <code>on_data(handler)</code>. <code>subscribe_sow_sink</code> collects rows until <code>SNAPSHOT_END</code>. There is no high-level <code>Topic.changes()</code>; send wire frames when you need a changefeed.</p>
<h2 id="python-conformance">Conformance<a class="anchor" href="#python/python-conformance">#</a></h2>
<p>From the repository root: <code>bash clients/conformance/run.sh python</code>. The shared suite covers auth, publish receipts, snapshot, orderBy, changefeed with commit-wake, bookmark reconnect, patch semantics, and slow-consumer refusal. See <a href="#sdks/sdks-live-conformance">Live JSON conformance</a>.</p>
<p>Examples: <a href="#examples/python-readings">readings</a>, <a href="#examples/python-snapshot">snapshot</a>.</p>`,
  java: `<p class="lead">${extraLeads.java}</p>
<h2 id="java-connect">Connect<a class="anchor" href="#java/java-connect">#</a></h2>
<p><code>VoltsSession.connect(url, token)</code> for request/response style. <code>connectDx()</code> negotiates application extensions. <code>connectStreams()</code> requires <code>dx_changefeed_v1</code> in WELCOME.</p>
<h2 id="java-streaming">Streaming<a class="anchor" href="#java/java-streaming">#</a></h2>
<p><code>subscribe</code> / <code>unsubscribe</code> plus <code>receive()</code> on a blocking session. On <code>VoltsPipelinedSession</code>, use <code>subscribeAsync</code>, <code>unsubscribeAsync</code>, and <code>deliveries(sid, wait)</code> for fan-out. <code>NativeSession.subscriber()</code> serves SBE/Protobuf profiles when enabled on the broker.</p>
<h2 id="java-conformance">Conformance<a class="anchor" href="#java/java-conformance">#</a></h2>
<p><code>bash clients/conformance/run.sh java</code>. Examples: <a href="#examples/java-readings">readings</a>, <a href="#examples/java-filter-exit">filter exit</a>.</p>`,
  csharp: `<p class="lead">${extraLeads.csharp}</p>
<h2 id="csharp-connect">Connect<a class="anchor" href="#csharp/csharp-connect">#</a></h2>
<p><code>VoltsSession.ConnectAsync</code>, <code>ConnectDxAsync</code>, and <code>ConnectStreamsAsync</code> open the WebSocket and complete HELLO.</p>
<h2 id="csharp-streaming">Streaming<a class="anchor" href="#csharp/csharp-streaming">#</a></h2>
<p><code>SubscribeAsync</code> / <code>UnsubscribeAsync</code> with <code>ReceiveAsync</code> for queued events. For viewport or changefeed wire ops, use <code>SendFrameAsync</code> and <code>ReceiveFrameAsync</code> after <code>ConnectStreamsAsync</code>.</p>
<h2 id="csharp-conformance">Conformance<a class="anchor" href="#csharp/csharp-conformance">#</a></h2>
<p><code>bash clients/conformance/run.sh csharp</code>. Examples: <a href="#examples/csharp-readings">readings</a>, <a href="#examples/csharp-unsubscribe">unsubscribe</a>.</p>`,
  go: `<p class="lead">${extraLeads.go}</p>
<h2 id="go-connect">Connect<a class="anchor" href="#go/go-connect">#</a></h2>
<p><code>volts.Connect(ctx, url, token)</code> starts a background reader. <code>volts.ConnectStream(ctx, url, token)</code> negotiates changefeed and leaves reads to <code>Stream.Send</code> / <code>Stream.Receive</code> (no background reader).</p>
<h2 id="go-reads">Reads and plans<a class="anchor" href="#go/go-reads">#</a></h2>
<p><code>volts.OpenTopic</code> with your row type, then <code>Get</code>, <code>Query.Pages</code>, and related DX helpers on the opened topic. There are no typed publish helpers in this module yet.</p>
<h2 id="go-conformance">Conformance<a class="anchor" href="#go/go-conformance">#</a></h2>
<p><code>bash clients/conformance/run.sh go</code>.</p>`,
  c: `<p class="lead">${extraLeads.c}</p>
<h2 id="c-connect">Connect<a class="anchor" href="#c/c-connect">#</a></h2>
<p><code>volts_session_open</code>, <code>volts_session_open_dx</code>, and <code>volts_session_open_streams</code> complete HELLO/WELCOME.</p>
<h2 id="c-streaming">Streaming<a class="anchor" href="#c/c-streaming">#</a></h2>
<p><code>volts_session_subscribe</code> then drain with <code>volts_session_next</code>. DX reads use <code>volts_session_read</code>. Copy borrowed fields before the next frame.</p>
<h2 id="c-conformance">Conformance<a class="anchor" href="#c/c-conformance">#</a></h2>
<p><code>bash clients/conformance/run.sh c</code>. Example: <a href="#examples/c-readings">readings</a>.</p>`,
  cpp: `<p class="lead">${extraLeads.cpp}</p>
<h2 id="cpp-connect">Connect<a class="anchor" href="#cpp/cpp-connect">#</a></h2>
<p><code>volts::Session(url)</code>, <code>Session(Application{}, …)</code> for DX, and <code>Session::open_streams()</code> for changefeed.</p>
<h2 id="cpp-streaming">Streaming<a class="anchor" href="#cpp/cpp-streaming">#</a></h2>
<p><code>subscribe</code> plus <code>next()</code> or <code>visit()</code>. Example: <a href="#examples/cpp-replay">replay</a>.</p>
<h2 id="cpp-conformance">Conformance<a class="anchor" href="#cpp/cpp-conformance">#</a></h2>
<p><code>bash clients/conformance/run.sh cpp</code>.</p>`,
  react: `<p class="lead">${extraLeads.react}</p>
<h2 id="react-provider">Provider and hooks<a class="anchor" href="#react/react-provider">#</a></h2>
<p>Render <code>&lt;VoltsProvider client={client}&gt;</code> after <code>Client.connect()</code>. <code>useVoltsQuery</code> drives <code>Query.watch()</code>. <code>useVoltsViewport</code> and <code>useVoltsAggregate</code> request ranked windows. <code>useVoltsRecord</code> and <code>useVoltsReplay</code> follow <code>Topic.changes()</code>. <code>useVoltsFrames</code> attaches to <code>VoltsSession.onData()</code>.</p>
<h2 id="react-ui">UI expectations<a class="anchor" href="#react/react-ui">#</a></h2>
<p>Key table rows by <code>row.key</code>. Hide stale rows until <code>status === "live"</code> after reconnect. The package does not negotiate tokens or endpoints by itself.</p>
<h2 id="react-conformance">Conformance<a class="anchor" href="#react/react-conformance">#</a></h2>
<p><code>bash clients/conformance/run.sh react</code> exercises hooks against the shared fixtures.</p>`,
  connect: `<p class="lead">${extraLeads.connect}</p>
<h2 id="connect-f07">F07 — Control plane (preview)<a class="anchor" href="#connect/connect-f07">#</a></h2>
<p>Admin service <code>connect-admin</code> on loopback: bounded bodies, role separation (viewer / operator / recovery-admin), pause/resume, secret rotation, TLS reload, SQLite audit. See <a href="https://github.com/etaubman/volts/blob/main/docs/connect/control.md">connect/control.md</a>.</p>
<h2 id="connect-f08">F08 — Reference bridge (preview)<a class="anchor" href="#connect/connect-f08">#</a></h2>
<p><code>connect-testkit</code> smoke (128 effects, three restarts) and soak (four effects/s for one hour with broker kills) run in local Docker. <code>check-reference</code> and <code>regression screen</code> verify logical ledgers. <strong>F08 platform soak acceptance (issue #441) remains open</strong>: the documented hour-long campaign with 100 seeded restarts and the disabled-core regression screen is not yet qualified for production claims. See <a href="https://github.com/etaubman/volts/blob/main/docs/connect/reference.md">connect/reference.md</a>.</p>
<h2 id="connect-f09">F09 — Columnar transfer (preview)<a class="anchor" href="#connect/connect-f09">#</a></h2>
<p>Arrow IPC and Parquet segments with hash-checked publish and cursor resume. No throughput tier is claimed. See <a href="https://github.com/etaubman/volts/blob/main/docs/connect/columnar.md">connect/columnar.md</a>.</p>
<h2 id="connect-f10">F10 — gRPC workers (preview)<a class="anchor" href="#connect/connect-f10">#</a></h2>
<p>Bidirectional gRPC over a Unix socket with dedicated UID, SQLite task queue, epoch fencing, and credit-based delivery. Uncertain outcomes block automatic retry. See <a href="https://github.com/etaubman/volts/blob/main/docs/connect/workers.md">connect/workers.md</a>.</p>
<h2 id="connect-console">Console offline inspection<a class="anchor" href="#connect/connect-console">#</a></h2>
<p><code>volts-connect inspect route.json other.json</code> emits a static plan report. Open the console with <code>?connections=offline</code> to read it—no live Connect traffic. See <a href="#console/console-connections-offline">Operations console</a>.</p>`,
  "native-codecs": `<p class="lead">${extraLeads["native-codecs"]}</p>
<h2 id="native-codecs-enable">Enable on a broker<a class="anchor" href="#native-codecs/native-codecs-enable">#</a></h2>
<div class="codebox"><div><span>Shell</span><button class="copy">Copy</button></div><pre tabindex="0"><code>cargo build --locked -p volts-broker --features native-codecs --bin volts-broker
target/debug/volts-broker --codec-registry --topic-manifest spec/sbe/v1/quote.yaml \\
  --codec-layout spec/sbe/v1/quote.layout.json</code></pre></div>
<p>Optional flags: <code>--enable-protobuf</code>, <code>--native-mixed</code> (JSON business access on mapped topics), <code>--native-data-dir</code> (separate journal root; conflicts with <code>--data-dir</code>), <code>--create-native-root</code> (first start only), <code>--native-read-only</code>, <code>--native-no-bind</code>. See <a href="#configuration">Configure the broker</a> and <a href="https://github.com/etaubman/volts/blob/main/docs/native-codecs.md">native-codecs.md</a>.</p>
<h2 id="native-codecs-qual">Qualification status<a class="anchor" href="#native-codecs/native-codecs-qual">#</a></h2>
<p>CI builds and tests handshake refusals, storage vectors, and fault matrices. No production throughput or availability claim is made. See <a href="https://github.com/etaubman/volts/blob/main/docs/native-qualification.md">native-qualification.md</a>.</p>`,
  qualification: `<p class="lead">${extraLeads.qualification}</p>
<h2 id="qualification-sdk">SDK and packages<a class="anchor" href="#qualification/qualification-sdk">#</a></h2>
<p><code>clients/conformance/run.sh</code> runs the shared live JSON suite per language. <code>python3 clients/conformance/quickstarts.py</code> exercises quickstarts on disposable brokers. Package layout checks live under <code>clients/conformance/packages.py</code>. See <a href="#sdks/sdks-live-conformance">Live JSON conformance</a>.</p>
<h2 id="qualification-wal">WAL, crash, and recovery<a class="anchor" href="#qualification/qualification-wal">#</a></h2>
<p>Strict-crash and strict-sync workflows run Q02 matrices (process boundaries, WAL fault injection, sync modes). Desk-recovery runs scroll/filter/reconnect cases. <code>qualify_durability.py</code> tiers PR, nightly, and native replication JSON scenarios. Offline partition restore drills match <code>docs/recovery-drill.md</code>. Windows native torn-tail repair is covered in native storage tests—only incomplete unsynced active tails are eligible for truncation.</p>
<h2 id="qualification-desk">Desk Q03 and Q22<a class="anchor" href="#qualification/qualification-desk">#</a></h2>
<p>Q03 cost/release/browser gates measure scheduled load and UI cadence; browser ten-window qualification may be blocked on the host. Q22 release pairing compares control and candidate builds with audit JSON gates. See <a href="https://github.com/etaubman/volts/blob/main/docs/desk-performance/q03-release.md">q03-release.md</a> and <a href="https://github.com/etaubman/volts/blob/main/docs/q22-release.md">q22-release.md</a>.</p>
<h2 id="qualification-console">Console and Connect<a class="anchor" href="#qualification/qualification-console">#</a></h2>
<p>Console <code>qualification.mjs</code> checks hidden reconnect, negative LIVE badge control, and long soak tolerances. Connect Q04 runs twelve functional Docker cases. Connect F08 soak acceptance remains open (<a href="#connect/connect-f08">F08 bridge</a>).</p>
<h2 id="qualification-flakes">Flake and cache fixes<a class="anchor" href="#qualification/qualification-flakes">#</a></h2>
<p>Recent CI work pins toolchain caches, stabilizes bookmark and SDK workflows, and separates strict-sync timing from desk fan-out tests. Failures still require log inspection—green only means the checked assertion passed in CI.</p>`,
};

export function recoveryAugment(archHtml) {
  const insert = `<h2 id="arch-recovery-drill">Offline restore drill<a class="anchor" href="#architecture-detail/arch-recovery-drill">#</a></h2>
<p><code>recovery_drill</code> clones a data directory at a verified cut, rotates WAL segments, and excludes a bad interior record. Compare digests only on scratch copies; opening storage can mutate files during recovery. See <a href="https://github.com/etaubman/volts/blob/main/docs/recovery-drill.md">recovery-drill.md</a> and <a href="#recovery/recovery-torn-tail">torn tail handling</a>.</p>
<p>Native roots use <code>scripts/native_recovery.py</code> separately from R2 JSON journals.</p>`;
  return archHtml.replace(
    "<h2 id=\"arch-guarantees\">Guarantees and limits",
    insert + "\n<h2 id=\"arch-guarantees\">Guarantees and limits",
  );
}

export function recoveryPageExtra() {
  return `<h2 id="recovery-torn-tail">Torn tail and sealed segments<a class="anchor" href="#recovery/recovery-torn-tail">#</a></h2>
<p>On restart, an incomplete final record at the end of the active segment may be truncated when it lies beyond the synced offset. Interior checksum errors, gaps, or torn sealed segments stop recovery and require restore from backup. A read-only restart leaves an eligible incomplete tail untouched; a writer may repair the tail in controlled drills. This behavior does not guarantee that every acknowledged write survives arbitrary failure—compare <code>achieved</code> on receipts with the recovered offset and row samples. See <a href="https://github.com/etaubman/volts/blob/main/docs/runbooks/recovery.md">recovery runbook</a> and <a href="https://github.com/etaubman/volts/blob/main/docs/native-storage.md">native-storage.md</a> for the separate native journal.</p>
<h2 id="recovery-drill">Recovery drill<a class="anchor" href="#recovery/recovery-drill">#</a></h2>
<p>Work from a stopped copy of the entire data directory. Verify offsets against client receipts before resuming traffic. Gates <code>V17</code>–<code>V19</code> and <code>P05</code> exercise crash and corruption classes in CI. <code>volts-durable-cli backup-meta</code> reads <code>manifest.json</code>; digest opens storage and may recover—digest alone cannot prove all acknowledged writes are in a backup.</p>`;
}

export function sdksConformanceSection() {
  return `<h2 id="sdks-live-conformance">Live JSON conformance<a class="anchor" href="#sdks/sdks-live-conformance">#</a></h2>
<p>Install <code>clients/conformance/requirements.txt</code>, then <code>bash clients/conformance/run.sh typescript</code> (or <code>python</code>, <code>java</code>, <code>c</code>, <code>cpp</code>, <code>csharp</code>, <code>go</code>, <code>react</code>). Each target runs ordered fixtures on disposable brokers: auth, publish/batch receipts, snapshot, orderBy, changefeed with optional commit-wake, bookmark reconnect, patch semantics, and slow-consumer refusal. Matrix: <a href="https://github.com/etaubman/volts/blob/main/docs/SDK_CONFORMANCE.md">SDK_CONFORMANCE.md</a>. This does not qualify binary codecs or replicated failover.</p>
<p>Per-language entry points: <a href="#typescript">TypeScript</a>, <a href="#python">Python</a>, <a href="#java">Java</a>, <a href="#csharp">.NET</a>, <a href="#go">Go</a>, <a href="#c">C</a>, <a href="#cpp">C++</a>, <a href="#react">React</a>.</p>`;
}

export function consoleV030Sections() {
  return `<h2 id="console-subscription-isolation">Subscription isolation<a class="anchor" href="#console/console-subscription-isolation">#</a></h2>
<p>SOW filter <strong>Preview</strong> opens a separate subscription id so the working grid keeps updating while the candidate completes. Counts and sample keys can differ from the accepted filter because the two observations have independent cuts. <strong>Apply</strong> retires the previous subscription. Preview expires after 30 seconds or 8 MiB of re-encoded UTF-8 input.</p>
<h2 id="console-pin-compare">Pin and compare<a class="anchor" href="#console/console-pin-compare">#</a></h2>
<p><strong>Pin order</strong> keeps a selected image after tape eviction. <strong>Compare with latest</strong> reads the same key from the accepted view even when the display is paused. The comparison does not reconstruct intervening history. <strong>Follow again</strong> releases the pair.</p>
<h2 id="console-watch-cli">Copy <code>volts watch --stream</code><a class="anchor" href="#console/console-watch-cli">#</a></h2>
<p>In <strong>Live Stream &amp; SOW</strong>, pick snapshot mode and <strong>Copy command</strong>. The generated command uses <code>volts --endpoint … --format jsonl watch events --stream</code> with optional <code>--follow</code>, <code>--resume processed.json</code>, <code>--changes N</code>, <code>--max-pages</code> (default 4096), and <code>--max-bytes</code> (default 16 MiB). Exit codes 3/6/7/9/10 mark auth, connection, stale history, output, and budget failures. Build <code>volts-cli</code> from this checkout.</p>
<h2 id="console-recipe-starter">Recipe checks and starters<a class="anchor" href="#console/console-recipe-starter">#</a></h2>
<p><strong>Demo &amp; Load</strong>: <strong>Copy check</strong> runs <code>./examples/run --check --json &lt;lang&gt; &lt;recipe&gt;</code> locally; paste JSON into the report box for timings. <strong>Create starter</strong> downloads a Python or TypeScript tar with pinned SDK hashes and a test broker script.</p>
<h2 id="console-schemas-symbols">Schemas, symbols, active topic<a class="anchor" href="#console/console-schemas-symbols">#</a></h2>
<p><strong>Schemas</strong>: paste manifests for strict review and codegen. <strong>Symbols</strong> adds <code>/symbol IN (…)</code> to the draft filter (up to 256 symbols). <strong>Inspect active topic</strong> uses <code>DESCRIBE_TOPIC</code> via negotiated dx_read when available to show generation, offset, key field, and schema fingerprint—no compatibility verdict when undeclared.</p>
<h2 id="console-tape-truncation">Tape truncation warning<a class="anchor" href="#console/console-tape-truncation">#</a></h2>
<p>When pause tape overflows the 400-entry buffer, resume shows how many incoming frames fell outside the retained window (before display filtering). This counts tape churn, not broker loss.</p>
<h2 id="console-connections-offline">Connections offline<a class="anchor" href="#console/console-connections-offline">#</a></h2>
<p>Open with <code>?connections=offline</code> and load an inspection report (≤500 routes, 512 KiB). See <a href="#connect">VOLTS Connect (preview)</a>.</p>
<h2 id="console-qualification">Dashboard qualification<a class="anchor" href="#console/console-qualification">#</a></h2>
<p><code>apps/console/qualification.mjs</code> drives isolated Chromium profiles against the built console. Negative control must fail a false LIVE badge; hidden-tab and long-soak profiles check reconnect and memory regressions. See <a href="#qualification">Test campaign</a>.</p>`;
}

export function configurationNativeFlags() {
  return conf(
    "configuration-native-codecs",
    "Native codec flags (opt-in)",
    `<p>Require <code>cargo build --features native-codecs</code>. All default to off/disabled unless noted.</p>
<div class="tablewrap"><table><thead><tr><th>Flag</th><th>Default</th><th>Notes</th></tr></thead><tbody>
<tr><td><code>--codec-registry</code></td><td>off</td><td>Requires matching <code>--codec-layout</code> per <code>--topic-manifest</code></td></tr>
<tr><td><code>--codec-layout</code></td><td>none</td><td>Repeat per manifest; layout sidecar JSON</td></tr>
<tr><td><code>--enable-protobuf</code></td><td>off</td><td>Experimental Protobuf profile where declared</td></tr>
<tr><td><code>--native-data-dir</code></td><td>none</td><td>Conflicts with <code>--data-dir</code></td></tr>
<tr><td><code>--create-native-root</code></td><td>off</td><td>First start on an empty native root only</td></tr>
<tr><td><code>--native-mixed</code></td><td>off</td><td>Authorized JSON reads on mapped native topics</td></tr>
<tr><td><code>--native-read-only</code></td><td>off</td><td>Recover native state; refuse native writes</td></tr>
<tr><td><code>--native-no-bind</code></td><td>off</td><td>Recovery reader: suppress native WS negotiation</td></tr>
</tbody></table></div>`,
  ) + conf(
    "configuration-volts-cli-watch",
    "<code>volts watch</code> streaming (application CLI)",
    `<p>Built from <code>volts-cli</code>. Requires <code>--endpoint</code> and <code>--format jsonl</code> when using <code>--stream</code>.</p>
<div class="tablewrap"><table><thead><tr><th>Flag</th><th>Default</th><th>Notes</th></tr></thead><tbody>
<tr><td><code>--stream</code></td><td>off</td><td>Topic subscription JSONL; conflicts with non-stream <code>--limit</code></td></tr>
<tr><td><code>--follow</code></td><td>off</td><td>Requires <code>--stream</code>; continues after init</td></tr>
<tr><td><code>--resume PATH</code></td><td>none</td><td>Bookmark JSON; requires <code>--follow</code></td></tr>
<tr><td><code>--changes N</code></td><td>none</td><td>Stop after N live changes; requires <code>--follow</code></td></tr>
<tr><td><code>--max-pages</code></td><td>4096</td><td>Init row/replay frames; requires <code>--stream</code></td></tr>
<tr><td><code>--max-bytes</code></td><td>16777216</td><td>Init budget and max live frame size</td></tr>
<tr><td><code>--deadline-ms</code></td><td>10000 (global)</td><td>Bounds the whole operation; max 300000</td></tr>
</tbody></table></div>`,
  );
}

export function whatsNewV030() {
  return `${/* template */ ""}
<p class="lead">Changes in <a href="https://github.com/etaubman/volts/releases/tag/v0.3.0">v0.3.0</a> since tag v0.2.0. The <a href="#changelog">changelog</a> has the release notes.</p>
<h2 id="whats-new-console">Operations console<a class="anchor" href="#whats-new/whats-new-console">#</a></h2>
<p>Isolated preview subscriptions, live filter preview, pin/compare on orders, SDK recipe checks, <code>volts watch --stream</code> command export, Python/TypeScript starters, schema review, symbol lists, <code>DESCRIBE_TOPIC</code> inspect, tape truncation notice, offline Connect inspection, and dashboard qualification harness. See <a href="#console">Operations console</a>.</p>
<h2 id="whats-new-sdks">SDK streaming and conformance<a class="anchor" href="#whats-new/whats-new-sdks">#</a></h2>
<p>Shared <code>clients/conformance</code> suite for TypeScript, Python, Java, C#, Go, C, C++, and React; package verification and queue-timing tests. Entry points on each <a href="#sdks">client page</a>.</p>
<h2 id="whats-new-recovery">Data safety<a class="anchor" href="#whats-new/whats-new-recovery">#</a></h2>
<p>WAL instrumentation, compaction, directory checks, producer ledger, broker sync isolation, Windows native torn-tail repair, offline restore drills. See <a href="#recovery">Storage and recovery</a>—recovery restores contiguous prefixes; compare receipts to recovered offsets.</p>
<h2 id="whats-new-native">Native codecs (opt-in)<a class="anchor" href="#whats-new/whats-new-native">#</a></h2>
<p>Experimental SBE/Protobuf profiles via <code>native-codecs</code> build and codec flags. See <a href="#native-codecs">Native codecs</a>.</p>
<h2 id="whats-new-connect">VOLTS Connect preview<a class="anchor" href="#whats-new/whats-new-connect">#</a></h2>
<p>F07–F10: control plane, reference bridge, Arrow/Parquet columnar, gRPC workers. F08 hour-long platform soak (#441) still outstanding. See <a href="#connect">Connect</a>.</p>
<h2 id="whats-new-ci">Test campaign<a class="anchor" href="#whats-new/whats-new-ci">#</a></h2>
<p>Q02/Q03/Q11/Q22 workflows, SDK and native CI, flake fixes. See <a href="#qualification">Test campaign</a>.</p>`;
}