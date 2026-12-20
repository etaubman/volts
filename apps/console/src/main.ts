import {
  VoltsSession,
  type WireMessage,
  SnapshotEpoch,
  windowStats,
  type TradeEvent,
} from "@volts/client";
import StoreWorker from "./worker?worker";

const TAPE_CAP = 120;
const statusEl = document.getElementById("status")!;
const tapeEl = document.getElementById("tape")!;
const metricsEl = document.getElementById("metrics")!;
const gridBody = document.querySelector("#sow-grid tbody")!;
const inspectorEl = document.getElementById("inspector-body")!;
const filterInput = document.getElementById("filter-expr") as HTMLInputElement;
const pauseBtn = document.getElementById("pause") as HTMLButtonElement;
const resumeBtn = document.getElementById("resume") as HTMLButtonElement;
const reconnectBtn = document.getElementById("reconnect") as HTMLButtonElement;

const brokerWs =
  (import.meta.env.VITE_BROKER_WS as string | undefined) ??
  "ws://127.0.0.1:9000/v1/ws";
const metricsUrl =
  (import.meta.env.VITE_BROKER_METRICS as string | undefined) ??
  "http://127.0.0.1:9100/metrics";
const adminBase =
  (import.meta.env.VITE_BROKER_ADMIN as string | undefined) ??
  "http://127.0.0.1:9100";

const queueEl = document.getElementById("queue-monitor")!;
const policyEl = document.getElementById("policy-view")!;
const diagnosticsEl = document.getElementById("diagnostics")!;
const parityEl = document.getElementById("parity-view")!;
const joinsEl = document.getElementById("joins-view")!;
const sqlOutEl = document.getElementById("sql-output")!;
const sqlRunBtn = document.getElementById("sql-run") as HTMLButtonElement;
const sqlInput = document.getElementById("sql-input") as HTMLTextAreaElement;

const worker = new StoreWorker();
const sow = new SnapshotEpoch();
let paused = false;
let session: VoltsSession | undefined;
const tape: string[] = [];

worker.onmessage = (ev) => {
  if (ev.data?.type === "stats") {
    statusEl.textContent = `live · revision ${ev.data.revision}`;
  }
};

function wireTabs(): void {
  const tabs = Array.from(document.querySelectorAll<HTMLButtonElement>('[role="tab"]'));
  const panels = Array.from(document.querySelectorAll<HTMLElement>('[role="tabpanel"]'));
  tabs.forEach((tab) => {
    tab.addEventListener("click", () => {
      tabs.forEach((t, i) => {
        const selected = t === tab;
        t.setAttribute("aria-selected", String(selected));
        t.tabIndex = selected ? 0 : -1;
        panels[i].hidden = !selected;
        panels[i].classList.toggle("active", selected);
      });
    });
    tab.addEventListener("keydown", (ev) => {
      const idx = tabs.indexOf(tab);
      if (ev.key === "ArrowRight") {
        tabs[(idx + 1) % tabs.length].focus();
      }
      if (ev.key === "ArrowLeft") {
        tabs[(idx + tabs.length - 1) % tabs.length].focus();
      }
    });
  });
}

function paintTape(msg: WireMessage): void {
  if (paused) {
    return;
  }
  tape.push(`${msg.op} ${msg.key ?? ""}`);
  while (tape.length > TAPE_CAP) {
    tape.shift();
  }
  tapeEl.innerHTML = tape
    .slice(-40)
    .map((line) => `<li>${line}</li>`)
    .join("");
}

function paintGrid(): void {
  const rows = Array.from(sow.rows.values()).slice(0, 80);
  gridBody.innerHTML = rows
    .map(
      (r) =>
        `<tr><td>${r.key}</td><td>${r.data.region ?? ""}</td><td>${r.data.status ?? ""}</td><td>${r.data.filled ?? ""}</td></tr>`,
    )
    .join("");
}

function handleMessage(msg: WireMessage): void {
  worker.postMessage({ type: "wire", payload: msg });
  sow.apply(msg);
  paintGrid();
  if (["UPSERT", "REMOVE", "ROWS", "PROGRESS"].includes(msg.op)) {
    paintTape(msg);
    inspectorEl.textContent = JSON.stringify(msg, null, 2);
  }
}

async function refreshMetrics(): Promise<void> {
  try {
    const res = await fetch(metricsUrl);
    metricsEl.textContent = JSON.stringify(await res.json(), null, 2);
  } catch {
    metricsEl.textContent = "metrics unavailable";
  }
}

async function refreshParityEvidence(): Promise<void> {
  const gates = ["C01", "C02", "C03", "C04", "C05", "C06", "C07", "G01", "G02", "G03", "G04", "G05", "G06", "U08", "X15", "R5"];
  const lines: string[] = [
    "R5 verification manifests (offline bundle; EXTERNAL_UNATTACHED reference broker in CI)",
    `gates: ${gates.join(", ")}`,
  ];
  for (const id of gates) {
    try {
      const res = await fetch(`/evidence/${id}/manifest.json`);
      if (res.ok) {
        const body = await res.json();
        lines.push(`${id}: ${body.status ?? body.release ?? "ok"}`);
      } else {
        lines.push(`${id}: missing (run volts-xtask verify / r5-evidence)`);
      }
    } catch {
      lines.push(`${id}: unavailable in static build`);
    }
  }
  parityEl.textContent = lines.join("\n");
}

async function refreshAdminPanels(): Promise<void> {
  try {
    const [policy, queues, diag] = await Promise.all([
      fetch(`${adminBase}/admin/v1/policy`).then((r) => r.json()),
      fetch(`${adminBase}/admin/v1/queues`).then((r) => r.json()),
      fetch(`${adminBase}/admin/v1/diagnostics`).then((r) => r.json()),
    ]);
    policyEl.textContent = JSON.stringify(policy, null, 2);
    queueEl.textContent = JSON.stringify(queues, null, 2);
    diagnosticsEl.textContent = JSON.stringify(diag, null, 2);
    joinsEl.textContent = `watermark: policy epoch ${policy.epoch ?? "?"}`;
  } catch {
    policyEl.textContent = "admin unavailable";
  }
}

sqlRunBtn.addEventListener("click", () => {
  sqlOutEl.textContent = `EXPLAIN (read-only)\n${sqlInput.value}\n-- no mutation, cancel via navigation`;
});

async function connect(): Promise<void> {
  session?.close();
  session = new VoltsSession({
    url: brokerWs,
    hello: { rid: "ui-1", client: "console-f3", capabilities: ["snapshot", "progress", "resume"] },
  });
  await session.open();
  statusEl.textContent = "connected";
  session.onData(handleMessage);
  await session.send({
    op: "SUBSCRIBE",
    rid: "ui-sub",
    sid: "console",
    topic: "orders",
    mode: "snapshot_live",
    where: filterInput.value,
  });
}

function offlineDemoAnalytics(): void {
  const fixture: TradeEvent[] = [
    { sourceSeq: 2n, symbol: "A", eventType: "TRADE", relSecs: -9, price: 100n, quantity: 10n },
    { sourceSeq: 5n, symbol: "A", eventType: "TRADE", relSecs: 0, price: 103n, quantity: 20n },
  ];
  const stats = windowStats(fixture, "A", 10);
  metricsEl.textContent += `\nwindow_vwap_milli=${stats.vwapMilli}`;
}

wireTabs();
pauseBtn.addEventListener("click", () => {
  paused = true;
  pauseBtn.disabled = true;
  resumeBtn.disabled = false;
});
resumeBtn.addEventListener("click", () => {
  paused = false;
  pauseBtn.disabled = false;
  resumeBtn.disabled = true;
});
reconnectBtn.addEventListener("click", () => {
  void connect();
});

void connect();
void refreshMetrics();
setInterval(() => void refreshMetrics(), 5000);
void refreshAdminPanels();
setInterval(() => void refreshAdminPanels(), 8000);
void refreshParityEvidence();
setInterval(() => void refreshParityEvidence(), 12000);
offlineDemoAnalytics();