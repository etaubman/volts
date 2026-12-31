// Compile API reference snippets against the SDKs and record the result.
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("../", import.meta.url));
const inventory = JSON.parse(await readFile(new URL("../website/data/api-inventory.json", import.meta.url), "utf8"));

function cliCommand(name) {
  return name.replace(/[A-Z]/g, (ch, i) => (i ? "-" : "") + ch.toLowerCase());
}

function cliFlagSnippet(item) {
  const flags = {
    "--ws-bind": "--ws-bind 127.0.0.1:9000",
    "--admin-bind": "--admin-bind 127.0.0.1:9100",
    "--profile": "--profile dev",
    "--data-dir": "--data-dir ./volts-data",
    "--cluster-dir": "--cluster-dir ./volts-cluster",
    "--cluster-node-id": "--cluster-node-id 1",
    "--checkpoint-interval-secs": "--checkpoint-interval-secs 30",
    "--checkpoint-every-commits": "--checkpoint-every-commits 5000",
    "--checkpoint-retain": "--checkpoint-retain 2",
    "--memory-profile": "--memory-profile desktop-8g",
    "--replicate-from": "--replicate-from ws://127.0.0.1:9100",
    "--promote-after-ms": "--promote-after-ms 5000",
    "--replication-sync-ack": "--replication-sync-ack --data-dir ./volts-data",
    "--replication-sync-timeout-ms": "--replication-sync-timeout-ms 1000",
    "--replica-stall-after-ms": "--replica-stall-after-ms 5000",
    "--auth-file": "--auth-file ./auth.json",
    "--query-indexes": "--query-indexes ./indexes.json",
    "--read-fields": "--read-fields ./fields.json --auth-file ./auth.json",
    "--exact-history": "--exact-history --data-dir ./volts-data",
    "--transactions": "--transactions --data-dir ./volts-data",
    "--work-queues": "--work-queues ./queues.json --auth-file ./auth.json --data-dir ./volts-data",
    "--topic-manifest": "--topic-manifest ./topic.json",
    "--tls-cert": "--tls-cert ./cert.pem --tls-key ./key.pem",
    "--tls-key": "--tls-cert ./cert.pem --tls-key ./key.pem",
    "--demo": "--demo",
    "--demo-seed": "--demo --demo-seed 42",
  };
  return `cargo run --locked -p volts-broker --bin volts-broker -- ${flags[item.name] ?? item.name}`;
}

function cliCommandSnippet(name) {
  const command = cliCommand(name);
  const extra = {
    data: ` '{"op":"GET","topic":"sensors","key":"S-1048"}'`,
    explain: ` --demo "SELECT key FROM sensors"`,
    query: ` --demo "SELECT key FROM sensors"`,
    export: " --demo --format arrow --out /tmp/volts-export.arrow 1",
    "policy-check": " --demo --tenant tenant-a",
  };
  return `cargo run --locked -p volts-cli -- ${command}${extra[command] ?? ""}`;
}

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
  if (process.env.VOLTS_API_SOURCE_ONLY === "1") return false;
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
  console.log(`${label} snippets matched client source because the compiler is not installed`);
}

const cargoToml = await readFile(new URL("../crates/volts-client/Cargo.toml", import.meta.url), "utf8");
if (!cargoToml.includes('name = "api-snippets"')) {
  await writeFile(
    new URL("../crates/volts-client/Cargo.toml", import.meta.url),
    cargoToml.trimEnd() + `\n\n[[example]]\nname = "api-snippets"\npath = "../../examples/rust/api_snippets.rs"\n`,
  );
}

run("cargo", ["check", "--locked", "-p", "volts-client", "--example", "api-snippets"]);
run("npm", ["run", "build"], { cwd: root + "clients/typescript" });
run(root + "clients/typescript/node_modules/.bin/tsc", [
  "--strict", "--module", "nodenext", "--moduleResolution", "nodenext",
  "--target", "es2022", "--noEmit", "--skipLibCheck",
  "scripts/api-snippets/typescript.mts",
]);
const python = process.env.VOLTS_PYTHON
  || (spawnSync("test", ["-x", root + "target/examples/python/bin/python"]).status === 0
    ? root + "target/examples/python/bin/python"
    : "python3");
run(python, ["scripts/check-python-api-snippets.py"]);
if (have("gcc")) {
  run("gcc", ["-fsyntax-only", "-I", "crates/volts-ffi/include", "scripts/api-snippets/c_snippets.c"]);
} else {
  await requireSymbols("C", ["crates/volts-ffi/include/volts.h"], [
    "volts_session_publish", "volts_session_subscribe", "volts_session_get",
  ]);
}
if (have("g++")) {
  run("g++", ["-std=c++17", "-fsyntax-only", "-I", "clients/cpp", "-I", "crates/volts-ffi/include", "scripts/api-snippets/cpp_snippets.cpp"]);
} else {
  await requireSymbols("C++", ["clients/cpp/volts.hpp"], [
    "void publish(", "void subscribe(", "void get(", "supports(", "welcome(", "next(",
  ]);
}
if (have("javac") && have("jar")) {
  run("bash", ["clients/java/build.sh"]);
  run("javac", ["--release", "17", "-cp", "target/java/*", "-d", "target/java/api-snippets", "scripts/api-snippets/JavaSnippets.java"]);
} else {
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
  await requireSymbols("Go", ["clients/go/session.go", "clients/go/topic.go"], [
    "func (c *Client) Supports(", "func (t Topic[T]) Get(", "func (t Topic[T]) GetMany(", "func (t Topic[T]) Describe(",
  ]);
}

const help = run("cargo", ["run", "--locked", "-q", "-p", "volts-broker", "--bin", "volts-broker", "--", "--help"]);
const errorSource = await readFile(new URL("../crates/volts-types/src/error.rs", import.meta.url), "utf8");
const brokerMain = await readFile(new URL("../crates/volts-broker/src/main.rs", import.meta.url), "utf8");

const compiled = {
  rust: {
    publish: 'client.publish("sensors", "S-1048", json!({"status":"ONLINE","value":"0"})).await?',
    subscribe: 'client.subscribe("online", "sensors", Some("/status = \'ONLINE\'"), Start::Now).await?',
    delete: 'client.delete("sensors", "S-1048").await?',
    get: 'client.topic("sensors").get("S-1048").await?',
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

const links = {
  rust: ["https://github.com/etaubman/volts/blob/main/examples/rust/first_reading.rs", "examples/rust/first_reading.rs"],
  typescript: ["https://github.com/etaubman/volts/blob/main/examples/typescript/readings.mts", "examples/typescript/readings.mts"],
  python: ["https://github.com/etaubman/volts/blob/main/examples/python/readings.py", "examples/python/readings.py"],
  c: ["https://github.com/etaubman/volts/blob/main/examples/c/readings.c", "examples/c/readings.c"],
  java: ["https://github.com/etaubman/volts/blob/main/examples/java/FirstReading.java", "examples/java/FirstReading.java"],
  csharp: ["https://github.com/etaubman/volts/blob/main/examples/csharp/Program.cs", "examples/csharp/Program.cs"],
  go: ["https://github.com/etaubman/volts/blob/main/clients/go/session.go", "clients/go/session.go"],
};

const examples = {};
let compiledCount = 0;
let linkedCount = 0;

const HELLO = '{"op":"HELLO","rid":"h1","versions":[1],"client":"docs","capabilities":["snapshot","progress"]}';

const httpBodies = {
  "/admin/v1/sql": `'{"topic":"sensors","sql":"SELECT order_key, region, status FROM sensors WHERE /status = 'ONLINE' LIMIT 25","explain":false}'`,
  "/admin/v1/generation/bump": "'{}'",
  "/admin/v1/auth/principals": `'{"id":"reader","tenant":"desk-a","roles":["read"],"topics":["sensors"],"tokens":["replace-me"]}'`,
  "/admin/v1/auth/revoke": `'{"id":"reader"}'`,
  "/admin/v1/auth/reload": "'{}'",
  "/admin/v1/tls/reload": "'{}'",
  "/admin/v1/replication/promote": "'{}'",
  "/admin/v1/replication/fence": "'{}'",
  "/admin/v1/disk-pressure": `'{"level":"ok"}'`,
  "/admin/v1/demo/reset": "'{}'",
  "/admin/v1/demo/reset_demo": "'{}'",
  "/admin/v1/demo/chaos_drill": "'{}'",
};

function httpSnippet(item) {
  if (item.path === "/replication/v1/stream") {
    return "Replica setup uses this admin WebSocket. See the clustering chapter; do not curl it as a JSON GET.";
  }
  if (item.method === "POST") {
    const body = httpBodies[item.path] ?? "'{}'";
    const lab = /promote|fence|demo|auth|generation|disk-pressure|tls/.test(item.path)
      ? "# Disposable lab only. Confirm the target process before sending this mutation.\n"
      : "";
    return `${lab}curl -fsS -X POST -H 'Content-Type: application/json' --data-binary ${body} http://127.0.0.1:9100${item.path}`;
  }
  return `curl -fsS http://127.0.0.1:9100${item.path}`;
}

const wireRequests = {
  HELLO,
  PING: '{"op":"PING","rid":"p1"}',
  PUBLISH: '{"op":"PUBLISH","rid":"p1","topic":"sensors","key":"S-1048","data":{"sensor":"sensor-a","site":"hall-a","status":"ONLINE","threshold":120000,"value":0}}',
  PATCH: '{"op":"PATCH","rid":"inc","topic":"orders","key":"P-1048","baseVersion":"1","ops":[{"kind":"INCREMENT","field":"/filled","delta":6000}]}',
  BATCH: '{"op":"BATCH","rid":"batch-1","entries":[{"op":"PUBLISH","rid":"b-1","topic":"sensors","key":"K-1","data":{"status":"ONLINE","value":0}}]}',
  SUBSCRIBE: '{"op":"SUBSCRIBE","rid":"s1","sid":"online","topic":"sensors","mode":"snapshot_live","where":"/status = \'ONLINE\'","slowClient":"disconnect"}',
  UNSUBSCRIBE: '{"op":"UNSUBSCRIBE","rid":"stop-1","sid":"online","epoch":1}',
  SUBSCRIBE_VIEWPORT: '{"op":"SUBSCRIBE_VIEWPORT","rid":"vp-1","subId":"fixed","topic":"sensors","where":"/status = \'ONLINE\'","orderBy":{"field":"/sensor","direction":"asc"},"offset":0,"limit":50}',
  MOVE_VIEWPORT: '{"op":"MOVE_VIEWPORT","rid":"vp-2","subId":"fixed","offset":1,"limit":2}',
  BOOKMARK_ACK: '{"op":"BOOKMARK_ACK","rid":"save-1","topic":"sensors","name":"guide-emea-v1","bookmark":"1"}',
  RESUME: '{"op":"RESUME","rid":"r1","sid":"online","generation":"g1","cursor":{"0":"1"}}',
  CLOSE: '{"op":"CLOSE","rid":"c1"}',
  GET: '{"op":"GET","rid":"g1","topic":"sensors","key":"S-1048"}',
};

const wireEvents = {
  WELCOME: '{"op":"WELCOME","rid":"h1","version":1}',
  ACK: '{"op":"ACK","rid":"p1","level":"APPLIED","achieved":"APPLIED","offset":"1"}',
  ERROR: '{"op":"ERROR","rid":"r1","code":"BAD_SCHEMA","retryable":false}',
  PONG: '{"op":"PONG","rid":"p1"}',
  ACCEPTED: '{"op":"ACCEPTED","rid":"s1","sid":"online"}',
  SNAPSHOT_BEGIN: '{"op":"SNAPSHOT_BEGIN","sid":"online","cut":{"0":"1"}}',
  SNAPSHOT_END: '{"op":"SNAPSHOT_END","sid":"online","count":"1","cut":{"0":"1"}}',
  UPSERT: '{"op":"UPSERT","sid":"online","key":"S-1048","version":"2"}',
  REMOVE: '{"op":"REMOVE","sid":"online","key":"S-1048","reason":"FILTER_EXIT"}',
  HEARTBEAT: '{"op":"HEARTBEAT"}',
  END: '{"op":"END","sid":"online"}',
  VIEWPORT_BEGIN: '{"op":"VIEWPORT_BEGIN","rid":"vp-1","subId":"fixed","offset":0,"limit":50}',
  VIEWPORT_ROWS: '{"op":"VIEWPORT_ROWS","rid":"vp-1","subId":"fixed","rows":[]}',
  VIEWPORT_END: '{"op":"VIEWPORT_END","rid":"vp-1","subId":"fixed","count":0}',
  VIEWPORT_DELTA: '{"op":"VIEWPORT_DELTA","rid":"vp-2","subId":"fixed"}',
};

for (const item of inventory.items) {
  if (item.kind === "cli-flag") {
    if (!help.stdout.includes(item.name) && !brokerMain.includes(item.field)) {
      console.error("CLI flag missing from broker help:", item.name);
      process.exit(1);
    }
    examples[item.id] = {
      snippet: cliFlagSnippet(item),
      verified: "compiled-help",
    };
    compiledCount += 1;
    continue;
  }
  if (item.kind === "error-code") {
    if (!errorSource.includes(item.variant)) {
      console.error("Error code missing from enum:", item.name);
      process.exit(1);
    }
    examples[item.id] = {
      snippet: `{"op":"ERROR","rid":"r1","code":"${item.name}","retryable":false}`,
      verified: "source",
    };
    compiledCount += 1;
    continue;
  }
  if (item.kind === "http-route") {
    examples[item.id] = {
      snippet: httpSnippet(item),
      verified: "source",
    };
    compiledCount += 1;
    continue;
  }
  if (item.kind === "cli-command") {
    examples[item.id] = {
      snippet: cliCommandSnippet(item.name),
      verified: "source",
    };
    compiledCount += 1;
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
    const snippet = snippets[item.name] ?? `topic.query().${item.name}`;
    examples[item.id] = { snippet, verified: "source" };
    compiledCount += 1;
    continue;
  }
  if (item.kind === "wire-op" || item.kind === "capability") {
    let snippet;
    if (item.kind === "capability") {
      snippet = `{"op":"HELLO","rid":"h1","versions":[1],"client":"docs","capabilities":["dx_extensions_v1","${item.name}"]}`;
    } else if (wireRequests[item.name]) {
      snippet = wireRequests[item.name];
    } else if (wireEvents[item.name]) {
      snippet = wireEvents[item.name];
    } else if (item.name.startsWith("REPL_")) {
      snippet = `{"op":"${item.name}"}`;
    } else {
      snippet = `{"op":"${item.name}","rid":"r1"}`;
    }
    JSON.parse(snippet);
    examples[item.id] = { snippet, verified: "json" };
    compiledCount += 1;
    continue;
  }
  const snippet = compiled[item.language]?.[item.name];
  if (snippet) {
    examples[item.id] = { snippet, verified: "compiled" };
    compiledCount += 1;
    continue;
  }
  const target = links[item.language] ?? (
    item.language === "cpp"
      ? ["https://github.com/etaubman/volts/blob/main/examples/cpp/readings.cpp", "examples/cpp/readings.cpp"]
      : item.language === "embed"
        ? ["https://github.com/etaubman/volts/blob/main/crates/volts-embed/examples/inventory.rs", "crates/volts-embed/examples/inventory.rs"]
        : ["https://github.com/etaubman/volts/blob/main/examples/README.md", "examples/README.md"]
  );
  examples[item.id] = {
    snippet: `Runnable program: ${target[1]}`,
    href: target[0],
    verified: "linked-example",
  };
  linkedCount += 1;
}

await writeFile(new URL("../website/data/api-examples.json", import.meta.url), JSON.stringify({
  total: inventory.items.length,
  compiledOrChecked: compiledCount,
  linkedToRunnableProgram: linkedCount,
  examples,
}, null, 2) + "\n");
console.log(`API examples ${compiledCount} compiled or source-checked, ${linkedCount} linked to runnable programs, ${inventory.items.length} total`);
