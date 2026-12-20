import { VoltsSession, type WireMessage } from "@volts/client";

const MAX_LINES = 200;
const logEl = document.getElementById("log")!;
const statusEl = document.getElementById("status")!;
const pauseBtn = document.getElementById("pause") as HTMLButtonElement;
const resumeBtn = document.getElementById("resume") as HTMLButtonElement;

const brokerWs =
  (import.meta.env.VITE_BROKER_WS as string | undefined) ??
  "ws://127.0.0.1:9000/v1/ws";

let paused = false;
const lines: string[] = [];

function append(msg: WireMessage): void {
  if (paused) {
    return;
  }
  lines.push(JSON.stringify(msg));
  while (lines.length > MAX_LINES) {
    lines.shift();
  }
  logEl.textContent = lines.join("\n");
}

async function run(): Promise<void> {
  const session = new VoltsSession({
    url: brokerWs,
    hello: { rid: "ui-1", client: "console-f1" },
  });

  await session.open();
  statusEl.textContent = "connected";

  session.onData((msg) => {
    if (["UPSERT", "REMOVE", "ROWS", "PROGRESS", "ACCEPTED"].includes(msg.op)) {
      append(msg);
    }
  });

  await session.send({
    op: "SUBSCRIBE",
    rid: "ui-sub",
    sid: "console",
    topic: "orders",
    mode: "snapshot_live",
  });
}

pauseBtn.addEventListener("click", () => {
  paused = true;
  pauseBtn.disabled = true;
  resumeBtn.disabled = false;
  statusEl.textContent = "source paused (UI still connected)";
});

resumeBtn.addEventListener("click", () => {
  paused = false;
  pauseBtn.disabled = false;
  resumeBtn.disabled = true;
  statusEl.textContent = "live";
});

run().catch((err) => {
  statusEl.textContent = `error: ${err instanceof Error ? err.message : String(err)}`;
});