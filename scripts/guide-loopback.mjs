// Shared loopback helpers for guide checks. Brokers bind only to 127.0.0.1.
import { spawn } from "node:child_process";
import { closeSync, openSync, readFileSync } from "node:fs";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer, connect } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";

export const root = new URL("..", import.meta.url);
const READY_TIMEOUT_MS = 10_000;

export async function freePort() {
  return await new Promise((resolve, reject) => {
    const server = createServer();
    server.listen(0, "127.0.0.1", () => {
      const { port } = server.address();
      server.close((error) => (error ? reject(error) : resolve(port)));
    });
    server.on("error", reject);
  });
}

async function distinctPorts() {
  const ws = await freePort();
  let admin = await freePort();
  while (admin === ws) admin = await freePort();
  return { ws, admin };
}

function dumpBrokerLog(logPath) {
  try {
    const text = readFileSync(logPath, "utf8").trim();
    if (text) console.error(`broker log (${logPath}):\n${text}`);
  } catch {}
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

export async function waitReady(admin, child, ws, logPath) {
  const deadline = Date.now() + READY_TIMEOUT_MS;
  while (Date.now() < deadline) {
    if (child.exitCode != null) {
      dumpBrokerLog(logPath);
      throw new Error("broker exited");
    }
    try {
      const res = await fetch(`http://127.0.0.1:${admin}/readyz`);
      // Admin /readyz can succeed before the WebSocket listener binds.
      if (res.ok && (ws == null || (await wsAccepting(ws)))) return;
    } catch {}
    await sleep(50);
  }
  dumpBrokerLog(logPath);
  throw new Error("broker not ready");
}

async function stopBroker(child) {
  if (child.exitCode == null) child.kill("SIGINT");
  if (child.exitCode == null) {
    await Promise.race([
      new Promise((resolve) => child.once("exit", resolve)),
      sleep(5_000).then(() => {
        if (child.exitCode == null) child.kill("SIGKILL");
      }),
    ]);
  }
}

export async function withBroker(extraArgs, fn) {
  const broker = join(new URL("../target/debug/volts-broker", import.meta.url).pathname);
  const env = Object.fromEntries(Object.entries(process.env).filter(([key]) => !key.startsWith("VOLTS_")));
  let lastError;
  for (let attempt = 1; attempt <= 5; attempt++) {
    const { ws, admin } = await distinctPorts();
    const dir = await mkdtemp(join(tmpdir(), "volts-guide-"));
    const logPath = join(dir, "broker.log");
    const logFd = openSync(logPath, "w");
    const child = spawn(broker, ["--ws-bind", `127.0.0.1:${ws}`, "--admin-bind", `127.0.0.1:${admin}`, ...extraArgs(dir)], {
      cwd: dir,
      env,
      stdio: ["ignore", logFd, logFd],
    });
    closeSync(logFd);
    try {
      await waitReady(admin, child, ws, logPath);
    } catch (error) {
      lastError = error;
      await stopBroker(child);
      await rm(dir, { recursive: true, force: true });
      if (attempt === 5) throw error;
      continue;
    }
    try {
      return await fn({ ws, admin, dir, url: `ws://127.0.0.1:${ws}/v1/ws`, http: `http://127.0.0.1:${admin}` });
    } catch (error) {
      dumpBrokerLog(logPath);
      throw error;
    } finally {
      await stopBroker(child);
      await rm(dir, { recursive: true, force: true });
    }
  }
  throw lastError;
}

export async function openSession(url, hello = {}) {
  const ws = new WebSocket(url, "flux.json.v1");
  const inbox = [];
  const waiters = [];
  ws.addEventListener("message", (event) => {
    const msg = JSON.parse(event.data);
    if (msg.op === "HEARTBEAT" || msg.op === "PING") {
      if (msg.op === "PING") ws.send(JSON.stringify({ op: "PONG", rid: msg.rid }));
      return;
    }
    const waiter = waiters.shift();
    if (waiter) waiter(msg);
    else inbox.push(msg);
  });
  await new Promise((resolve, reject) => {
    ws.addEventListener("open", resolve);
    ws.addEventListener("error", () => reject(new Error("socket failed")));
  });
  const next = () => inbox.length ? Promise.resolve(inbox.shift()) : new Promise((resolve) => waiters.push(resolve));
  ws.send(JSON.stringify({ op: "HELLO", rid: "hello", versions: [1], client: "guide-check", ...hello }));
  const welcome = await next();
  if (welcome.op !== "WELCOME") throw new Error(JSON.stringify(welcome));
  return {
    ws,
    welcome,
    next,
    async send(frame, stop = ["ACK", "ERROR", "WELCOME", "QUEUE_RESULT"]) {
      ws.send(JSON.stringify(frame));
      const out = [];
      for (let i = 0; i < 40; i++) {
        const msg = await next();
        out.push(msg);
        if (stop.includes(msg.op)) break;
      }
      return out;
    },
    close() {
      ws.close();
    },
  };
}

export async function getJson(http, path, body) {
  const res = await fetch(http + path, body ? {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  } : undefined);
  return { status: res.status, body: await res.json() };
}
