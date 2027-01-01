// Acceptance checks for guide findings V10-V16 and V29. Loopback brokers only.
import { spawn, spawnSync } from "node:child_process";
import { closeSync, existsSync, mkdtempSync, openSync, readFileSync, rmSync } from "node:fs";
import { createServer, connect } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

const ROOT = fileURLToPath(new URL("../", import.meta.url));
const BROKER = join(ROOT, "target/debug/volts-broker");
const CLI = join(ROOT, "target/debug/volts-cli");

function fail(message) {
  console.error(message);
  process.exit(1);
}

function port() {
  return new Promise((resolve, reject) => {
    const server = createServer();
    server.listen(0, "127.0.0.1", () => {
      const address = server.address();
      server.close((error) => (error ? reject(error) : resolve(address.port)));
    });
    server.on("error", reject);
  });
}

function dumpBrokerLog(logPath) {
  try {
    const text = readFileSync(logPath, "utf8").trim();
    if (text) console.error(`broker log (${logPath}):\n${text}`);
  } catch {
    // The log may already have been removed with the temp directory.
  }
}

function wsAccepting(port) {
  return new Promise((resolve) => {
    const socket = connect({ host: "127.0.0.1", port }, () => {
      socket.end();
      resolve(true);
    });
    socket.on("error", () => resolve(false));
  });
}

async function waitReady(base, child, ws, logPath) {
  const deadline = Date.now() + 10_000;
  while (Date.now() < deadline) {
    if (child.exitCode !== null) {
      dumpBrokerLog(logPath);
      throw new Error("broker exited before ready");
    }
    try {
      const response = await fetch(base + "/readyz", { signal: AbortSignal.timeout(1000) });
      // Admin /readyz can succeed before the WebSocket listener binds.
      if (response.ok && (await wsAccepting(ws))) return;
    } catch {
      // Broker is still starting.
    }
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  dumpBrokerLog(logPath);
  throw new Error("broker did not become ready");
}

function cleanEnv() {
  return Object.fromEntries(Object.entries(process.env).filter(([key]) => !key.startsWith("VOLTS_")));
}

class Broker {
  constructor() {
    this.dir = mkdtempSync(join(tmpdir(), "volts-api-audit-"));
  }

  async start() {
    let lastError = "broker did not become ready";
    for (let attempt = 1; attempt <= 5; attempt += 1) {
      this.ws = await port();
      this.admin = await port();
      while (this.admin === this.ws) this.admin = await port();
      this.base = `http://127.0.0.1:${this.admin}`;
      this.logPath = join(this.dir, "broker.log");
      const logFd = openSync(this.logPath, "w");
      this.proc = spawn(
        BROKER,
        ["--ws-bind", `127.0.0.1:${this.ws}`, "--admin-bind", `127.0.0.1:${this.admin}`],
        { cwd: this.dir, stdio: ["ignore", logFd, logFd], env: cleanEnv() },
      );
      closeSync(logFd);
      try {
        await waitReady(this.base, this.proc, this.ws, this.logPath);
        return;
      } catch (error) {
        lastError = error instanceof Error ? error.message : String(error);
        await this.close();
        this.dir = mkdtempSync(join(tmpdir(), "volts-api-audit-"));
      }
    }
    fail(lastError);
  }

  async close() {
    if (this.proc && this.proc.exitCode === null) {
      this.proc.kill("SIGTERM");
      await new Promise((resolve) => this.proc.once("exit", resolve));
    }
    rmSync(this.dir, { recursive: true, force: true });
  }
}

function wsExchange(broker, frames) {
  return new Promise((resolve, reject) => {
    const socket = new WebSocket(`ws://127.0.0.1:${broker.ws}/v1/ws`, ["flux.json.v1"]);
    const replies = [];
    let index = 0;
    const timer = setTimeout(() => {
      socket.close();
      reject(new Error("websocket exchange timed out"));
    }, 8000);
    const sendNext = () => {
      const frame = frames[index];
      socket.send(typeof frame === "string" ? frame : JSON.stringify(frame));
    };
    socket.addEventListener("open", sendNext);
    socket.addEventListener("message", (event) => {
      replies.push(JSON.parse(String(event.data)));
      index += 1;
      if (index >= frames.length) {
        clearTimeout(timer);
        socket.close();
        resolve(replies);
        return;
      }
      sendNext();
    });
    socket.addEventListener("error", () => {
      clearTimeout(timer);
      reject(new Error("websocket exchange failed"));
    });
  });
}

async function httpJson(url, data) {
  const response = await fetch(url, {
    method: data === undefined ? "GET" : "POST",
    headers: data === undefined ? undefined : { "Content-Type": "application/json" },
    body: data === undefined ? undefined : JSON.stringify(data),
    signal: AbortSignal.timeout(3000),
  });
  return { status: response.status, body: await response.json() };
}

if (!existsSync(BROKER) || !existsSync(CLI)) {
  fail("build target/debug/volts-broker and volts-cli first");
}

const inventory = JSON.parse(readFileSync(join(ROOT, "website/data/api-inventory.json"), "utf8"));
const examples = JSON.parse(readFileSync(join(ROOT, "website/data/api-examples.json"), "utf8"));
const page = readFileSync(join(ROOT, "website/index.html"), "utf8")
  + (existsSync(join(ROOT, "website/api-body.html")) ? readFileSync(join(ROOT, "website/api-body.html"), "utf8") : "");
const ids = new Set(inventory.items.map((item) => item.id));

const hello = examples.examples["wire.HELLO"].snippet;
const parsed = JSON.parse(hello);
if (JSON.stringify(parsed.versions) !== "[1]" || !parsed.rid) {
  fail(`V10 HELLO is not a valid handshake: ${hello}`);
}
if (page.includes('{"op":"HELLO","rid":"r1"}')) {
  fail("V10 stub HELLO is still rendered");
}

const sql = inventory.items.find((item) => item.name === "POST /admin/v1/sql");
const sqlSnippet = examples.examples[sql.id].snippet;
if (!sqlSnippet.includes("-X POST") || !sqlSnippet.includes("--data-binary")) {
  fail(`V11 SQL example is not a POST with a body: ${sqlSnippet}`);
}
const stream = inventory.items.find((item) => item.path === "/replication/v1/stream");
if (examples.examples[stream.id].snippet.includes("curl -fsS http")) {
  fail("V11 replica stream is still an ordinary curl GET");
}

for (const name of ["PATCH", "UNSUBSCRIBE", "ROWS", "CLAIM", "COMPLETE", "RELEASE", "EXTEND_LEASE"]) {
  if (!ids.has(`wire.${name}`)) fail(`V14 missing wire name ${name}`);
}
if (!ids.has("cap.strict_receipt")) fail("V14 missing strict_receipt");
if (inventory.counts["wire-op"] === 82) fail("V14 still combines the old 82-item wire label");

if (!ids.has("query.typescript.select") || ids.has("query.typescript.BigInt")) {
  fail("V13 Query.select missing or Query.BigInt still present");
}
if (!ids.has("typescript.Topic.get") || !ids.has("typescript.Query.get")) {
  fail("V13 same-named methods on different owners were collapsed");
}
if (inventory.items.some((item) => ["catch", "super", "clearTimeout"].includes(item.name))) {
  fail("V13 fabricated TypeScript members remain");
}

const evidence = examples.evidence || {};
if (!("compiled" in evidence) || !("parsed" in evidence)) fail("V15 evidence levels missing");
if (!page.includes("Parsing JSON or matching a source file is not a behavior check.")) {
  fail("V15 blanket verification wording remains");
}

if (JSON.stringify(examples.examples["go.Connect"] || {}).includes("clients/go/session.go")) {
  fail("V16 Go still points at a library source file as a runnable program");
}
if (!page.includes("#sdks/sdks-negotiated-clients")) fail("V16 Go starting page missing");
if (!page.includes('href="#binary"') || (inventory.counts["binary-codec"] || 0) < 1) {
  fail("V16 binary surface is still empty");
}

const demo = spawnSync(
  CLI,
  ["--demo", "query", "SELECT desk, currency, SUM(quantity) FROM orders GROUP BY desk, currency"],
  { encoding: "utf8" },
);
if (demo.status !== 0) fail(`V29 demo query failed: ${demo.stderr || demo.stdout}`);
const demoJson = JSON.parse(demo.stdout);
const row = demoJson.rows[0].values;
if (demoJson.mode !== "demo" || row.desk !== "DESK_A" || row.currency !== "USD") {
  fail(`V29 demo query dimensions drifted: ${demo.stdout}`);
}
if (row.count !== 100 || row.sum_qty !== 4950) fail(`V29 demo totals drifted: ${demo.stdout}`);
if (page.includes("SELECT site, currency, SUM(threshold) FROM sensors")) {
  fail("V29 offline CLI SQL still names site/threshold/sensors");
}

const broker = new Broker();
try {
  await broker.start();
  const welcome = (await wsExchange(broker, [hello]))[0];
  if (welcome.op !== "WELCOME" || welcome.version !== 1) {
    fail(`V10 displayed HELLO did not return WELCOME version 1: ${JSON.stringify(welcome)}`);
  }
  const sqlBody = {
    topic: "orders",
    sql: "SELECT order_key, region, status FROM orders LIMIT 25",
    explain: false,
  };
  const getSql = await fetch(broker.base + "/admin/v1/sql", { signal: AbortSignal.timeout(3000) });
  if (getSql.status !== 405) fail(`V11 GET SQL returned ${getSql.status}, expected 405`);
  const posted = await httpJson(broker.base + "/admin/v1/sql", sqlBody);
  if (posted.body.error) fail(`V11 SQL POST returned error: ${JSON.stringify(posted.body)}`);
  await wsExchange(broker, [
    hello,
    {
      op: "PUBLISH",
      rid: "p1",
      topic: "orders",
      key: "P-1048",
      data: { region: "EMEA", status: "WORKING", filled: 0 },
    },
  ]);
  const liveQuery = spawnSync(
    CLI,
    ["--admin-url", broker.base, "query", "SELECT order_key, region, status FROM orders LIMIT 25"],
    { encoding: "utf8" },
  );
  if (liveQuery.status !== 0) fail(`V29 live query failed: ${liveQuery.stderr || liveQuery.stdout}`);
  const liveJson = JSON.parse(liveQuery.stdout);
  const liveRow = liveJson.sql.rows[0];
  if (liveJson.mode !== "broker" || liveRow.order_key !== "P-1048") {
    fail(`V29 live query projection drifted: ${liveQuery.stdout}`);
  }
  for (const field of ["order_key", "key", "region", "status", "filled"]) {
    if (!(field in liveRow)) fail(`V29 live projection missing ${field}: ${JSON.stringify(liveRow)}`);
  }

  const legacy = (await wsExchange(broker, [{ op: "HELLO", rid: "legacy", versions: [1], client: "legacy" }]))[0];
  if ("extensions" in legacy) {
    fail(`V14 legacy WELCOME unexpectedly included extensions: ${JSON.stringify(legacy.extensions)}`);
  }
  const opted = (
    await wsExchange(broker, [
      {
        op: "HELLO",
        rid: "dx",
        versions: [1],
        client: "dx",
        capabilities: ["dx_extensions_v1", "dx_read_v1"],
      },
    ])
  )[0];
  const extensions = opted.extensions || {};
  if (!("dx_read_v1" in extensions)) {
    fail(`V14 opted-in WELCOME missing dx_read_v1: ${JSON.stringify(extensions)}`);
  }
  if ("dx_queue_v1" in extensions) fail("V14 queue capability appeared without a declared queue");
} finally {
  await broker.close();
}

const live = spawnSync(CLI, ["--admin-url", "http://127.0.0.1:9", "topics"], { encoding: "utf8" });
if (live.status === 0) fail("V29 live CLI unexpectedly succeeded against a closed port");

console.log("PASS V10 HELLO WELCOME v1");
console.log("PASS V11 SQL POST and stream classification");
console.log("PASS V13 Query.select and owner-qualified methods");
console.log("PASS V14 wire names, strict_receipt, legacy and opted-in subsets");
console.log("PASS V15 evidence levels");
console.log("PASS V16 Go and binary starting surfaces");
console.log("PASS V29 demo desk/currency/count/sum_qty");
