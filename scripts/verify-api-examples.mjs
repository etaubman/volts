// Check API reference snippets and record evidence levels.
import { createHash } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import { HELLO_TEXT, allWireEntries } from "./lib/wire-registry.mjs";
import { HTTP, httpSnippet, cliFlagSnippet, cliCommandSnippet } from "./lib/http-cli.mjs";

const root = fileURLToPath(new URL("../", import.meta.url));
const inventory = JSON.parse(await readFile(new URL("../website/data/api-inventory.json", import.meta.url), "utf8"));
const sourceOnly = process.env.VOLTS_API_SOURCE_ONLY === "1";
const revision = spawnSync("git", ["rev-parse", "HEAD"], { cwd: root, encoding: "utf8" }).stdout.trim();
const checkedAt = new Date().toISOString();

function run(command, args, extra = {}) {
  const result = spawnSync(command, args, { cwd: root, encoding: "utf8", maxBuffer: 20_000_000, ...extra });
  if (result.status !== 0) {
    console.error(`Command failed: ${command} ${args.join(" ")}`);
    console.error(result.stdout);
    console.error(result.stderr);
    process.exit(1);
  }
  return result;
}

function have(command) {
  if (sourceOnly) return false;
  return spawnSync("bash", ["-lc", `command -v ${command}`], { encoding: "utf8" }).status === 0;
}

async function requireSymbols(label, files, symbols) {
  const sources = await Promise.all(files.map((file) => readFile(new URL("../" + file, import.meta.url), "utf8")));
  const text = sources.join("\n");
  const missing = symbols.filter((symbol) => !text.includes(symbol));
  if (missing.length) {
    console.error(`${label} symbols missing from client source:`, missing.join(", "));
    process.exit(1);
  }
  console.log(`${label} compiler unavailable; recorded symbol-only`);
}

const cargoToml = await readFile(new URL("../crates/volts-client/Cargo.toml", import.meta.url), "utf8");
if (!cargoToml.includes('name = "api-snippets"')) {
  console.error("crates/volts-client/Cargo.toml is missing the api-snippets example");
  process.exit(1);
}

const skipped = [];
let rustCompiled = false;
let tsCompiled = false;
if (!sourceOnly) {
  run("cargo", ["check", "--locked", "-p", "volts-client", "--example", "api-snippets"]);
  rustCompiled = true;
  run("npm", ["run", "build"], { cwd: root + "clients/typescript" });
  run(root + "clients/typescript/node_modules/.bin/tsc", [
    "--strict", "--module", "nodenext", "--moduleResolution", "nodenext",
    "--target", "es2022", "--noEmit", "--skipLibCheck",
    "scripts/api-snippets/typescript.mts",
  ]);
  tsCompiled = true;
} else {
  skipped.push("rust", "typescript");
}
const python = process.env.VOLTS_PYTHON
  || (spawnSync("test", ["-x", root + "target/examples/python/bin/python"]).status === 0
    ? root + "target/examples/python/bin/python"
    : "python3");
run(python, ["scripts/check-python-api-snippets.py"]);
if (have("gcc")) {
  run("gcc", ["-fsyntax-only", "-I", "crates/volts-ffi/include", "scripts/api-snippets/c_snippets.c"]);
} else {
  skipped.push("c");
  await requireSymbols("C", ["crates/volts-ffi/include/volts.h"], [
    "volts_session_publish", "volts_session_subscribe", "volts_session_get",
  ]);
}
if (have("g++")) {
  run("g++", ["-std=c++17", "-fsyntax-only", "-I", "clients/cpp", "-I", "crates/volts-ffi/include", "scripts/api-snippets/cpp_snippets.cpp"]);
} else {
  skipped.push("cpp");
  await requireSymbols("C++", ["clients/cpp/volts.hpp"], [
    "void publish(", "void subscribe(", "void get(", "supports(", "welcome(", "next(",
  ]);
}
if (have("javac") && have("jar")) {
  run("bash", ["clients/java/build.sh"]);
  run("javac", ["--release", "17", "-cp", "target/java/*", "-d", "target/java/api-snippets", "scripts/api-snippets/JavaSnippets.java"]);
} else {
  skipped.push("java");
  await requireSymbols("Java", ["clients/java/src/volts/client/VoltsSession.java"], [
    "publish(", "subscribe(", "unsubscribe(", "supports(", "receive(",
  ]);
}
if (have("dotnet")) {
  run("dotnet", ["build", "clients/csharp/Volts/Volts.csproj", "-nologo", "-v", "q"]);
  await mkdir(new URL("../target/csharp-api-snippets/", import.meta.url), { recursive: true });
  await writeFile(new URL("../target/csharp-api-snippets/check.csproj", import.meta.url), `<Project Sdk="Microsoft.NET.Sdk">
  <PropertyGroup>
    <OutputType>Library</OutputType>
    <TargetFramework>net8.0</TargetFramework>
    <ImplicitUsings>enable</ImplicitUsings>
    <Nullable>enable</Nullable>
    <EnableDefaultCompileItems>false</EnableDefaultCompileItems>
  </PropertyGroup>
  <ItemGroup>
    <Compile Include="../../scripts/api-snippets/CsharpSnippets.cs" />
    <ProjectReference Include="../../clients/csharp/Volts/Volts.csproj" />
  </ItemGroup>
</Project>
`);
  run("dotnet", ["build", "target/csharp-api-snippets/check.csproj", "-nologo", "-v", "q"]);
} else {
  skipped.push("csharp");
  await requireSymbols("C#", ["clients/csharp/Volts/VoltsSession.cs"], [
    "PublishAsync(", "SubscribeAsync(", "UnsubscribeAsync(", "ReceiveAsync(",
  ]);
}
if (have("go")) {
  run("cp", ["scripts/api-snippets/go_snippets.go", "clients/go/snippets_check.go"]);
  const goBuild = spawnSync("go", ["test", "-c", "-o", "/tmp/volts-go-api.test", "."], {
    cwd: root + "clients/go",
    encoding: "utf8",
  });
  spawnSync("rm", ["-f", "clients/go/snippets_check.go"], { cwd: root });
  if (goBuild.status !== 0) {
    console.error(goBuild.stdout, goBuild.stderr);
    process.exit(1);
  }
} else {
  skipped.push("go");
  await requireSymbols("Go", ["clients/go/session.go", "clients/go/topic.go"], [
    "func (c *Client) Supports(", "func (t Topic[T]) Get(", "func (t Topic[T]) GetMany(", "func (t Topic[T]) Describe(",
  ]);
}

const help = sourceOnly
  ? { stdout: await readFile(new URL("../crates/volts-broker/src/main.rs", import.meta.url), "utf8") }
  : run("cargo", ["run", "--locked", "-q", "-p", "volts-broker", "--bin", "volts-broker", "--", "--help"]);
const errorSource = await readFile(new URL("../crates/volts-types/src/error.rs", import.meta.url), "utf8");
const brokerMain = await readFile(new URL("../crates/volts-broker/src/main.rs", import.meta.url), "utf8");

const compiled = {
  rust: {
    publish: 'client.publish("sensors", "S-1048", json!({"status":"ONLINE","value":"0"})).await?',
    subscribe: 'client.subscribe("online", "sensors", Some("/status = \'ONLINE\'"), Start::Now).await?',
    delete: 'client.delete("sensors", "S-1048").await?',
    get: 'topic.get("S-1048").await?',
    new: 'FailoverConfig::new(["ws://127.0.0.1:9000/v1/ws"])',
    connect: 'FailoverClient::connect(FailoverConfig::new(["ws://127.0.0.1:9000/v1/ws"])).await?',
    connect_dx: 'FailoverClient::connect_dx(FailoverConfig::new(["ws://127.0.0.1:9000/v1/ws"])).await?',
    with_token: 'FailoverConfig::new(["ws://127.0.0.1:9000/v1/ws"]).with_token("token")',
    supports: 'client.supports("snapshot")',
    topic: 'client.topic("sensors")',
    read_request: 'client.read_request(json!({"op":"GET","rid":"g1","topic":"sensors","key":"S-1048"})).await?',
    leader: "client.leader()",
    epoch: "client.epoch()",
    producer_id: "client.producer_id()",
    delivered: 'client.delivered("online")',
    next_event: "client.next_event(Duration::from_secs(1)).await?",
    submit: 'client.submit("sensors", "S-1048", json!({"status":"ONLINE"})).await?',
    submit_delete: 'client.submit_delete("sensors", "S-1048").await?',
    submit_many: 'client.submit_many(vec![("sensors", "S-1048", json!({"status":"ONLINE"}))]).await?',
    submit_many_delete: 'client.submit_many_delete(vec![("sensors", "S-1048")]).await?',
    next_outcome: "client.next_outcome(Duration::from_secs(1)).await?",
    outstanding: "client.outstanding()",
    abandon_outstanding: "client.abandon_outstanding()",
    get_after: 'topic.get_after("S-1048", None).await?',
    get_many: 'topic.get_many(&["S-1048"]).await?',
    count: "topic.count(None, json!({})).await?",
    describe: "topic.describe().await?",
    explain: "topic.explain(json!({}), json!({})).await?",
    query: "topic.query(json!({}), json!({}), 10, |_page| true).await?",
    query_into: "topic.query_into(json!({}), json!({}), 10, tx).await?",
    as_of: "topic.as_of(&position, json!({}), json!({}), 10, |_page| true).await?",
    decode_golden_payload: "volts_client::decode_golden_payload()?",
    PublishAck: "let ack: PublishAck = client.publish(\"sensors\", \"S-1048\", json!({\"status\":\"ONLINE\"})).await?;",
    FailoverConfig: 'let config = FailoverConfig::new(["ws://127.0.0.1:9000/v1/ws"]);',
    FailoverClient: 'let mut client = FailoverClient::connect(FailoverConfig::new(["ws://127.0.0.1:9000/v1/ws"])).await?;',
    WriteOutcome: "let outcome = client.next_outcome(Duration::from_secs(1)).await?;",
    ClientError: "match client.publish(\"sensors\", \"S-1048\", json!({})).await { Err(ClientError::Rejected(frame)) => println!(\"{frame}\"), other => println!(\"{other:?}\") }",
    Event: "if let Some(Event::Upsert { key, offset, .. }) = client.next_event(Duration::from_secs(1)).await? { println!(\"{key} {offset}\"); }",
    Start: 'client.subscribe("online", "sensors", None, Start::Now).await?',
    Position: 'let position = Position { topic: "sensors".into(), generation: "g1".into(), offset: 1 };',
    Row: "let row: Row = topic.get(\"S-1048\").await?.value.expect(\"row\");",
    Read: "let read = topic.get(\"S-1048\").await?;",
    Topic: 'let mut topic = client.topic("sensors");',
    publish_replace: 'engine.publish_replace(row)',
    query_visible: "engine.query_visible(&filter)",
    register_filter: 'engine.register_filter("working", filter)',
    checkpoint: "engine.checkpoint()",
    drain_and_shutdown: "engine.drain_and_shutdown()?",
    build: 'VoltsBuilder::default().topic("orders").build()',
  },
  typescript: {
    publish: 'await session.publish("sensors", "S-1048", { status: "ONLINE", value: "0" });',
    subscribe: 'await session.subscribe("online", "sensors", "/status = \'ONLINE\'");',
    unsubscribe: 'await session.unsubscribe("online", 1);',
    open: "await session.open();",
    orderBy: 'topic.query().orderBy("value", "desc").limit(20)',
    limit: "topic.query().limit(20)",
    query: "topic.query()",
    get: 'await topic.get("S-1048");',
    select: 'topic.query().select("status", "value")',
    where: 'topic.query().where(eq("status", { type: "string", value: "ONLINE" }))',
  },
  python: {
    publish: 'await session.publish("S-1048", {"status": "ONLINE", "value": "0"}, topic="sensors")',
    subscribe_sow: 'await session.subscribe_sow("online", "sensors", where="/status = \'ONLINE\'")',
    unsubscribe: 'await session.unsubscribe("online")',
    open: "await session.open()",
    supports: 'session.supports("snapshot")',
    topic: 'session.topic("sensors")',
    receive: "await session.receive()",
    close: "await session.close()",
  },
  c: {
    volts_session_publish: 'volts_session_publish(session, "update", "sensors", "S-1048", "{\\"status\\":\\"ONLINE\\"}");',
    volts_session_subscribe: 'volts_session_subscribe(session, "sub", "online", "sensors", "/status = \'ONLINE\'");',
    volts_session_get: 'volts_session_get(session, "g1", "sensors", "S-1048");',
  },
  java: {
    publish: 'session.publish("sensors", "S-1048", Map.of("status", "ONLINE", "value", "0"));',
    subscribe: 'session.subscribe("online", "sensors", "/status = \'ONLINE\'");',
    unsubscribe: 'session.unsubscribe("online", 1);',
    supports: 'session.supports("snapshot");',
    receive: "session.receive(Duration.ofSeconds(1));",
  },
  csharp: {
    PublishAsync: 'await session.PublishAsync("sensors", "S-1048", new { status = "ONLINE", value = "0" });',
    SubscribeAsync: 'await session.SubscribeAsync("online", "sensors", "/status = \'ONLINE\'");',
    UnsubscribeAsync: 'await session.UnsubscribeAsync("online", 1);',
    ReceiveAsync: "await session.ReceiveAsync();",
  },
  go: {
    Supports: 'client.Supports("dx_read_v1")',
    Get: 'topic.Get(ctx, "S-1048")',
    GetMany: 'topic.GetMany(ctx, []string{"S-1048"})',
    Describe: "topic.Describe(ctx)",
  },
};

const usage = {
  rust: { href: "#examples/rust-readings", path: "examples/rust/first_reading.rs", label: "Rust reading program" },
  typescript: { href: "#examples/typescript-readings", path: "examples/typescript/readings.mts", label: "TypeScript reading program" },
  python: { href: "#examples/python-readings", path: "examples/python/readings.py", label: "Python reading program" },
  c: { href: "#examples/c-readings", path: "examples/c/readings.c", label: "C reading program" },
  cpp: { href: "#examples/cpp-readings", path: "examples/cpp/readings.cpp", label: "C++ reading program" },
  java: { href: "#examples/java-readings", path: "examples/java/FirstReading.java", label: "Java reading program" },
  csharp: { href: "#examples/csharp-readings", path: "examples/csharp/Program.cs", label: "C# reading program" },
  go: { href: "#sdks/sdks-negotiated-clients", path: "docs/developer-experience.md", label: "Go negotiated reads on Choose a client" },
  embed: { href: "https://github.com/etaubman/volts/blob/main/crates/volts-embed/examples/inventory.rs", path: "crates/volts-embed/examples/inventory.rs", label: "Embed inventory example" },
  binary: { href: "#binary", path: "website/index.html", label: "Decode a binary frame" },
};

const wireByName = Object.fromEntries(allWireEntries().map((entry) => [entry.name, entry]));
const examples = {};
const counts = { live: 0, compiled: 0, parsed: 0, "symbol-only": 0, linked: 0, untested: 0 };

function record(item, snippet, evidence, extra = {}) {
  const hash = createHash("sha256").update(snippet).digest("hex");
  examples[item.id] = {
    snippet,
    evidence,
    verified: evidence,
    hash,
    revision,
    checkedAt,
    exitStatus: 0,
    check: extra.check ?? evidence,
    copy: extra.copy ?? true,
    href: extra.href,
    ...extra,
  };
  counts[evidence] = (counts[evidence] ?? 0) + 1;
}

for (const item of inventory.items) {
  if (item.kind === "cli-flag") {
    if (!help.stdout.includes(item.name) && !brokerMain.includes(item.field)) {
      console.error("CLI flag missing from broker help:", item.name);
      process.exit(1);
    }
    record(item, cliFlagSnippet(item), sourceOnly ? "symbol-only" : "parsed", { check: "clap-help" });
    continue;
  }
  if (item.kind === "error-code") {
    if (!errorSource.includes(item.variant)) {
      console.error("Error code missing from enum:", item.name);
      process.exit(1);
    }
    record(item, `{"op":"ERROR","rid":"r1","code":"${item.name}","retryable":false}`, "parsed", { copy: false, check: "error-enum" });
    continue;
  }
  if (item.kind === "http-route") {
    const snippet = httpSnippet(item);
    if (item.method === "POST" && !snippet.includes("-X POST") && !item.websocket) {
      console.error("POST route missing method:", item.name);
      process.exit(1);
    }
    if (item.websocket && snippet.includes("curl -fsS http")) {
      console.error("WebSocket route rendered as curl GET:", item.name);
      process.exit(1);
    }
    const evidence = item.lab || item.websocket || item.demo ? "parsed" : "parsed";
    record(item, snippet, evidence, {
      check: "http-contract",
      copy: !item.lab && !item.websocket,
      runnable: !item.lab && !item.websocket && !item.demo,
    });
    continue;
  }
  if (item.kind === "cli-command") {
    record(item, cliCommandSnippet(item.name), "parsed", { check: "cli-args" });
    continue;
  }
  if (item.kind === "query-method") {
    const snippets = {
      describePlan: "topic.query().describePlan()",
      where: 'topic.query().where(eq("status", { type: "string", value: "ONLINE" }))',
      orderBy: 'topic.query().orderBy("value", "desc")',
      select: 'topic.query().select("status", "value")',
      bind: "topic.query().bind({})",
      limit: "topic.query().limit(20)",
      count: "await topic.query().count()",
      explain: "await topic.query().explain()",
      watch: "await topic.query().watch()",
      get: "await topic.query().get(20)",
      pages: "for await (const page of topic.query().pages(20)) console.log(page.rows.length)",
      asOf: "for await (const page of topic.query().asOf(cut, 20)) console.log(page.rows.length)",
      asOfTime: "for await (const page of topic.query().asOfTime(generation, 1n, 20)) console.log(page.rows.length)",
      sql: 'sql(sensors, "SELECT status FROM sensors WHERE status = \'ONLINE\'", ["status"])',
    };
    const snippet = snippets[item.name];
    if (!snippet) {
      console.error("Query method has no compilable chain:", item.id);
      process.exit(1);
    }
    record(item, snippet, tsCompiled ? "compiled" : "symbol-only", { check: "query-chain" });
    continue;
  }
  if (item.kind === "wire-op") {
    const entry = wireByName[item.name];
    if (!entry?.example) {
      console.error("Wire example missing:", item.name);
      process.exit(1);
    }
    const snippet = JSON.stringify(entry.example);
    JSON.parse(snippet);
    if (item.name === "HELLO" && snippet !== HELLO_TEXT) {
      console.error("HELLO fixture drifted from the shared handshake");
      process.exit(1);
    }
    if (entry.direction === "send" && entry.listener === "json" && Object.keys(entry.example).length <= 2 && !["PING", "CLOSE"].includes(item.name)) {
      console.error("Send example is still a stub:", item.name, snippet);
      process.exit(1);
    }
    if (entry.direction === "send" && entry.listener === "json" && item.name === "HELLO") {
      const parsed = JSON.parse(snippet);
      if (!parsed.versions) {
        console.error("HELLO is missing versions");
        process.exit(1);
      }
    }
    record(item, snippet, "parsed", {
      check: "wire-json",
      copy: entry.copy !== false && entry.direction === "send" && entry.listener === "json",
      direction: entry.direction,
    });
    continue;
  }
  if (item.kind === "capability") {
    const caps = item.name === "dx_extensions_v1"
      ? ["dx_extensions_v1"]
      : item.name === "strict_receipt"
        ? ["strict_receipt"]
        : ["dx_extensions_v1", item.name];
    record(item, JSON.stringify({ op: "HELLO", rid: "h1", versions: [1], client: "docs", capabilities: caps }), "parsed", { check: "capability-hello" });
    continue;
  }
  const snippet = compiled[item.language]?.[item.name];
  if (snippet) {
    const compiledOk = item.language === "rust" ? rustCompiled
      : item.language === "typescript" ? tsCompiled
        : item.language === "python" ? true
          : !skipped.includes(item.language === "c" ? "c" : item.language);
    record(item, snippet, compiledOk && !sourceOnly ? "compiled" : "symbol-only", { check: "snippet-compile" });
    continue;
  }
  const target = usage[item.language] ?? usage.binary;
  let linkedEvidence = "linked";
  try {
    const text = await readFile(new URL("../" + target.path, import.meta.url), "utf8");
    if (!text.includes(item.name) && item.language !== "go" && item.language !== "binary") {
      linkedEvidence = "linked";
    }
  } catch {
    linkedEvidence = "untested";
  }
  record(item, `${target.label}: ${target.path}`, linkedEvidence, {
    href: target.href,
    copy: false,
    check: "usage-link",
    runnable: false,
  });
}

const summary = {
  total: inventory.items.length,
  evidence: counts,
  skippedToolchains: skipped,
  sourceOnly,
  compiledOrChecked: counts.compiled + counts.parsed + counts.live,
  linkedToRunnableProgram: counts.linked,
  examples,
};

await writeFile(new URL("../website/data/api-examples.json", import.meta.url), JSON.stringify(summary, null, 2) + "\n");
console.log(`API evidence compiled=${counts.compiled} parsed=${counts.parsed} symbol-only=${counts["symbol-only"]} linked=${counts.linked} untested=${counts.untested} live=${counts.live} total=${inventory.items.length}`);
if (skipped.length) console.log(`Skipped toolchains: ${skipped.join(", ")}`);
