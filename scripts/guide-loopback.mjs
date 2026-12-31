// Shared loopback helpers for guide checks. Brokers bind only to 127.0.0.1.
import { spawn } from "node:child_process";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";

export const root = new URL("..", import.meta.url);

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

export async function waitReady(admin, child) {
  for (let i = 0; i < 100; i++) {
    if (child.exitCode != null) throw new Error("broker exited");
    try {
      const res = await fetch(`http://127.0.0.1:${admin}/readyz`);
      if (res.ok) return;
    } catch {}
    await sleep(50);
  }
  throw new Error("broker not ready");
}

export async function withBroker(extraArgs, fn) {
  const ws = await freePort();
  const admin = await freePort();
  const dir = await mkdtemp(join(tmpdir(), "volts-guide-"));
  const broker = join(new URL("../target/debug/volts-broker", import.meta.url).pathname);
  const env = Object.fromEntries(Object.entries(process.env).filter(([key]) => !key.startsWith("VOLTS_")));
  const child = spawn(broker, ["--ws-bind", `127.0.0.1:${ws}`, "--admin-bind", `127.0.0.1:${admin}`, ...extraArgs(dir)], {
    cwd: dir,
    env,
    stdio: "ignore",
  });
  try {
    await waitReady(admin, child);
    return await fn({ ws, admin, dir, url: `ws://127.0.0.1:${ws}/v1/ws`, http: `http://127.0.0.1:${admin}` });
  } finally {
    if (child.exitCode == null) child.kill("SIGINT");
    await new Promise((resolve) => child.once("exit", resolve));
    await rm(dir, { recursive: true, force: true });
  }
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
