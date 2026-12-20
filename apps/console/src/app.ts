import {
  VoltsSession,
  type WireMessage,
  type WireRow,
  SnapshotEpoch,
  windowStats,
  type TradeEvent,
} from "@volts/client";
import StoreWorker from "./worker?worker";
import { brokerConfig } from "./config.js";
import { BatchedFlush } from "./batch.js";
import {
  categoryChipLabels,
  filterMetricRows,
  metricRowsFromSnapshot,
  type MetricCategory,
} from "./metrics_table.js";

const TAPE_CAP = 200;
const adminBase = brokerConfig.adminBase;

type TapeRow = {
  t: number;
  op: string;
  topic: string;
  key: string;
  summary: string;
  raw: WireMessage;
};

export function bootConsole(): void {
  const statusEl = document.getElementById("status")!;
  const tapeBody = document.querySelector("#tape") as HTMLTableSectionElement;
  const metricsTableBody = document.querySelector(
    "#metrics-table-body",
  ) as HTMLTableSectionElement;
  const metricsRawJson = document.getElementById("metrics-raw-json")!;
  const metricsCategoryChips = document.getElementById("metrics-category-chips")!;
  const gridBody = document.querySelector("#sow-grid tbody")!;
  const inspectorEl = document.getElementById("inspector-body")!;
  const filterInput = document.getElementById("filter-expr") as HTMLInputElement;
  const pauseBtn = document.getElementById("pause") as HTMLButtonElement;
  const resumeBtn = document.getElementById("resume") as HTMLButtonElement;
  const reconnectBtn = document.getElementById("reconnect") as HTMLButtonElement;
  const queueEl = document.getElementById("queue-monitor")!;
  const policyEl = document.getElementById("policy-view")!;
  const diagnosticsEl = document.getElementById("diagnostics")!;
  const parityEl = document.getElementById("parity-view")!;
  const joinsGroupedBody = document.querySelector("#joins-view") as HTMLTableSectionElement;
  const joinedRowsBody = document.querySelector("#joined-rows") as HTMLTableSectionElement;
  const joinLineageEl = document.getElementById("join-lineage")!;
  const sqlOutEl = document.getElementById("sql-output")!;
  const sqlPlanEl = document.getElementById("sql-plan")!;
  const sqlRunBtn = document.getElementById("sql-run") as HTMLButtonElement;
  const sqlExplainBtn = document.getElementById("sql-explain") as HTMLButtonElement;
  const sqlCancelBtn = document.getElementById("sql-cancel") as HTMLButtonElement;
  const sqlInput = document.getElementById("sql-input") as HTMLTextAreaElement;
  const sqlTimingEl = document.getElementById("sql-timing")!;
  const sqlHead = document.getElementById("sql-result-head")!;
  const sqlResultBody = document.getElementById("sql-result-body")!;
  const sqlHistory = document.getElementById("sql-history")!;
  const topicSelect = document.getElementById("topic-select") as HTMLSelectElement;
  const showProgress = document.getElementById("show-progress") as HTMLInputElement;
  const tapePauseBtn = document.getElementById("tape-pause") as HTMLButtonElement;
  const tapeResumeBtn = document.getElementById("tape-resume") as HTMLButtonElement;
  const inspectorPauseBtn = document.getElementById("inspector-pause") as HTMLButtonElement;
  const inspectorResumeBtn = document.getElementById("inspector-resume") as HTMLButtonElement;
  const liveIndicator = document.getElementById("live-indicator")!;
  const kpiStrip = document.getElementById("kpi-strip")!;
  const clusterHealth = document.getElementById("cluster-health")!;
  const sparkThroughput = document.getElementById("spark-throughput")!;
  const analyticsSummary = document.getElementById("analytics-summary")!;
  const metricsFilter = document.getElementById("metrics-filter") as HTMLInputElement;
  const envPill = document.getElementById("env-pill")!;

  const worker = new StoreWorker();
  const sow = new SnapshotEpoch();
  let session: VoltsSession | undefined;
  const tapeBuffer: TapeRow[] = [];
  let tapeFrozen: TapeRow[] | null = null;
  let inspectorFrozen: string | null = null;
  let inspectorPaused = false;
  let tapePaused = false;
  let livePaused = false;
  let activeTopic = "orders";
  let lastMetrics: Record<string, unknown> | null = null;
  let metricsText = "";
  const activeMetricCategories = new Set<MetricCategory>();
  let lastSqlRows: Record<string, unknown>[] = [];
  let sqlAbort: AbortController | null = null;
  const tradeEvents: TradeEvent[] = [];
  const throughputSamples: number[] = [];
  let lastMsgCount = 0;
  let lastInspectorMsg: WireMessage | null = null;
  let selectedSowKey: string | null = null;
  let connectStarted = 0;
  let latencyMs = 0;

  worker.onmessage = (ev) => {
    if (ev.data?.type === "stats") {
      statusEl.textContent = `live · rev ${ev.data.revision} · ${latencyMs}ms`;
      statusEl.classList.add("ok");
    }
  };

  const uiFlush = new BatchedFlush(() => {
    paintTape();
    paintGrid();
    paintKpis();
    paintAnalytics();
  });

  function adminUrl(path: string): string {
    return `${adminBase}${path}`;
  }

  function showPanel(panelId: string): void {
    document.querySelectorAll(".view-panel").forEach((p) => {
      const el = p as HTMLElement;
      const on = el.id === panelId;
      el.classList.toggle("active", on);
      el.hidden = !on;
    });
    document.querySelectorAll(".nav-item").forEach((btn) => {
      btn.classList.toggle("active", btn.getAttribute("data-panel") === panelId);
    });
  }

  function openInspector(): void {
    document.querySelector(".workspace")?.classList.remove("inspector-closed");
    document.getElementById("inspector")?.classList.remove("closed");
  }

  function closeInspector(): void {
    document.querySelector(".workspace")?.classList.add("inspector-closed");
    document.getElementById("inspector")?.classList.add("closed");
  }

  function wireNavigation(): void {
    document.querySelectorAll<HTMLButtonElement>(".nav-item").forEach((btn) => {
      btn.addEventListener("click", () => {
        const panel = btn.getAttribute("data-panel");
        if (panel) {
          showPanel(panel);
        }
      });
    });
    document.getElementById("sidebar-collapse")?.addEventListener("click", () => {
      document.getElementById("app")?.classList.toggle("sidebar-collapsed");
    });
    document.getElementById("theme-toggle")?.addEventListener("click", () => {
      document.body.classList.toggle("theme-light");
      document.body.classList.toggle("theme-dark");
    });
    document.getElementById("inspector-close")?.addEventListener("click", () => {
      closeInspector();
    });
    document.getElementById("inspector-toggle")?.addEventListener("click", () => {
      const closed =
        document.getElementById("inspector")?.classList.contains("closed") ||
        document.querySelector(".workspace")?.classList.contains("inspector-closed");
      if (closed) {
        openInspector();
      } else {
        closeInspector();
      }
    });
  }

  function wireMetricCategoryChips(): void {
    metricsCategoryChips.innerHTML = categoryChipLabels()
      .filter((c) => c !== "Other")
      .map(
        (c) =>
          `<button type="button" class="chip metrics-cat" data-cat="${escapeHtml(
            c,
          )}">${escapeHtml(c)}</button>`,
      )
      .join("");
    metricsCategoryChips.querySelectorAll<HTMLButtonElement>(".metrics-cat").forEach((btn) => {
      btn.addEventListener("click", () => {
        const cat = btn.getAttribute("data-cat") as MetricCategory;
        if (activeMetricCategories.has(cat)) {
          activeMetricCategories.delete(cat);
          btn.classList.remove("active");
        } else {
          activeMetricCategories.add(cat);
          btn.classList.add("active");
        }
        paintMetricsTable();
      });
    });
  }

  function wireCommandPalette(): void {
    const palette = document.getElementById("cmd-palette")!;
    const input = document.getElementById("cmd-palette-input") as HTMLInputElement;
    const list = document.getElementById("cmd-palette-list")!;
    const commands = [
      { label: "Go: Overview", action: () => showPanel("panel-overview") },
      { label: "Go: Live Stream", action: () => showPanel("panel-live") },
      { label: "Go: Metrics & Telemetry", action: () => showPanel("panel-metrics") },
      { label: "Go: SOW Explorer", action: () => showPanel("panel-sow") },
      { label: "Go: SQL Studio", action: () => showPanel("panel-sql") },
      { label: "Go: Queues / DLQ", action: () => showPanel("panel-queues") },
      { label: "Reconnect broker", action: () => void connect() },
      { label: "Toggle theme", action: () => document.getElementById("theme-toggle")?.click() },
    ];

    function openPalette(): void {
      palette.hidden = false;
      palette.classList.remove("hidden");
      input.value = "";
      list.innerHTML = commands
        .map(
          (c, i) =>
            `<li><button type="button" data-idx="${i}">${c.label}</button></li>`,
        )
        .join("");
      input.focus();
    }

    function closePalette(): void {
      palette.hidden = true;
      palette.classList.add("hidden");
    }

    document.getElementById("cmd-palette-open")?.addEventListener("click", openPalette);
    document.addEventListener("keydown", (ev) => {
      if ((ev.metaKey || ev.ctrlKey) && ev.key.toLowerCase() === "k") {
        ev.preventDefault();
        openPalette();
      }
      if (ev.key === "Escape") {
        closePalette();
      }
    });
    list.addEventListener("click", (ev) => {
      const btn = (ev.target as HTMLElement).closest("button");
      if (!btn) {
        return;
      }
      const idx = Number(btn.getAttribute("data-idx"));
      commands[idx]?.action();
      closePalette();
    });
    palette.addEventListener("click", (ev) => {
      if (ev.target === palette) {
        closePalette();
      }
    });
  }

  function paintTape(): void {
    const rows = tapeFrozen ?? tapeBuffer;
    const showProg = showProgress.checked;
    const filtered = showProg ? rows : rows.filter((r) => r.op !== "PROGRESS");
    const slice = filtered.slice(-80);
    tapeBody.innerHTML = slice
      .map((r) => {
        const cls = `badge-op ${r.op}`;
        return `<tr data-key="${escapeHtml(r.key)}"><td class="mono">${formatTime(
          r.t,
        )}</td><td><span class="${cls}">${escapeHtml(r.op)}</span></td><td>${escapeHtml(
          r.topic,
        )}</td><td>${escapeHtml(r.key)}</td><td>${escapeHtml(r.summary)}</td></tr>`;
      })
      .join("");
    tapeBody.querySelectorAll("tr").forEach((tr) => {
      tr.addEventListener("click", () => {
        const key = tr.getAttribute("data-key") ?? "";
        const row = slice.find((x) => x.key === key);
        if (row) {
          openInspector();
          setInspector(row.raw);
        }
      });
    });
  }

  function paintGrid(): void {
    const rows = Array.from(sow.rows.values()) as WireRow[];
    gridBody.innerHTML = rows
      .slice(0, 500)
      .map((r) => {
        const sel = r.key === selectedSowKey ? "selected" : "";
        return `<tr class="${sel}" data-key="${escapeHtml(r.key)}"><td>${escapeHtml(
          r.key,
        )}</td><td>${escapeHtml(String(r.data.region ?? ""))}</td><td>${escapeHtml(
          String(r.data.status ?? ""),
        )}</td><td>${escapeHtml(String(r.data.filled ?? ""))}</td><td>${cellOrDash(
          r.data.desk,
        )}</td></tr>`;
      })
      .join("");
    gridBody.querySelectorAll("tr").forEach((tr) => {
      tr.addEventListener("click", () => {
        selectedSowKey = tr.getAttribute("data-key");
        const row = sow.rows.get(selectedSowKey ?? "");
        if (row) {
          openInspector();
          setInspector({
            op: "ROWS",
            key: row.key,
            data: row.data,
          } as WireMessage);
        }
        paintGrid();
      });
    });
  }

  function setInspector(msg: WireMessage): void {
    lastInspectorMsg = msg;
    if (inspectorPaused) {
      return;
    }
    inspectorEl.textContent = JSON.stringify(msg, null, 2);
  }

  function ingestTradeFromMessage(msg: WireMessage): void {
    const data = msg.data;
    if (!data) {
      return;
    }
    const price = data.price ?? data.sec_price ?? data.last_price;
    const qty = data.quantity ?? data.qty ?? data.filled;
    const symbol = data.symbol ?? data.instrument_id ?? msg.key ?? "—";
    const priceN = coerceBigInt(price);
    const qtyN = coerceBigInt(qty);
    if (priceN === null || qtyN === null || qtyN <= 0n) {
      return;
    }
    const seq = BigInt(String(msg.offset ?? msg.dseq ?? tradeEvents.length));
    tradeEvents.push({
      sourceSeq: seq,
      symbol: String(symbol),
      eventType: "TRADE",
      relSecs: 0,
      price: priceN,
      quantity: qtyN,
    });
    if (tradeEvents.length > 5_000) {
      tradeEvents.splice(0, tradeEvents.length - 4_000);
    }
  }

  function handleMessage(msg: WireMessage): void {
    worker.postMessage({ type: "wire", payload: msg });
    sow.apply(msg);
    ingestTradeFromMessage(msg);
    lastMsgCount += 1;

    const op = String(msg.op);
    if (!tapePaused) {
      const row: TapeRow = {
        t: Date.now(),
        op,
        topic: activeTopic,
        key: String(msg.key ?? ""),
        summary: summarizeMsg(msg),
        raw: msg,
      };
      tapeBuffer.push(row);
      while (tapeBuffer.length > TAPE_CAP) {
        tapeBuffer.shift();
      }
    }

    if (["UPSERT", "REMOVE", "ROWS", "PROGRESS", "PUBLISH", "DELTA", "OOF"].includes(op)) {
      if (!inspectorPaused) {
        setInspector(msg);
      }
    }

    uiFlush.schedule();
  }

  function summarizeMsg(msg: WireMessage): string {
    if (msg.data && Object.keys(msg.data).length) {
      const parts = Object.entries(msg.data)
        .slice(0, 3)
        .map(([k, v]) => `${k}=${v}`);
      return parts.join(" ");
    }
    return "";
  }

  function paintKpis(): void {
    if (!lastMetrics) {
      return;
    }
    const m = lastMetrics;
    const committed = Number(m.committed ?? 0);
    const transmitted = Number(m.transmitted ?? 0);
    const sdk = Number(m.sdk_applied ?? 0);
    const keys = sow.rows.size;
    const subs = 1;
    const qDepth = Number(
      (m.instrumentation as { queues?: { depth?: number } })?.queues?.depth ?? 0,
    );
    const rss =
      (m.instrumentation as { allocation?: { bytes_allocated?: number } })?.allocation
        ?.bytes_allocated ?? "—";
    const rate = throughputSamples.length
      ? throughputSamples[throughputSamples.length - 1]
      : 0;
    kpiStrip.innerHTML = [
      kpi("Throughput", `${rate.toFixed(0)} msg/s`),
      kpi("p99 latency", `${latencyMs} ms`),
      kpi("SOW keys", String(keys)),
      kpi("Subs", String(subs)),
      kpi("Queue depth", String(qDepth)),
      kpi("Committed", String(committed)),
      kpi("Transmitted", String(transmitted)),
      kpi("SDK applied", String(sdk)),
      kpi("Memory", String(rss)),
    ].join("");
    paintSpark();
  }

  function kpi(label: string, value: string): string {
    return `<div class="kpi"><div class="kpi-label">${escapeHtml(
      label,
    )}</div><div class="kpi-value">${escapeHtml(value)}</div></div>`;
  }

  function paintSpark(): void {
    if (!sparkThroughput || throughputSamples.length < 2) {
      return;
    }
    const w = 200;
    const h = 40;
    const max = Math.max(...throughputSamples, 1);
    const pts = throughputSamples
      .slice(-40)
      .map((v, i, arr) => {
        const x = (i / Math.max(arr.length - 1, 1)) * w;
        const y = h - (v / max) * (h - 4) - 2;
        return `${x.toFixed(1)},${y.toFixed(1)}`;
      })
      .join(" ");
    sparkThroughput.innerHTML = `<polyline fill="none" stroke="var(--accent)" stroke-width="1.5" points="${pts}" />`;
  }

  function paintAnalytics(): void {
    const symbols = new Set(tradeEvents.map((e) => e.symbol));
    const lines: string[] = [];
    for (const sym of symbols) {
      const stats = windowStats(tradeEvents, sym, 3600);
      const vwap =
        stats.vwapMilli !== undefined
          ? (Number(stats.vwapMilli) / 10_000).toFixed(4)
          : "—";
      const notional =
        stats.vwapMilli !== undefined && stats.volume > 0n
          ? (Number(stats.vwapMilli * stats.volume) / 10_000).toFixed(2)
          : "—";
      lines.push(
        `${sym}: trades_vol=${stats.volume} vwap=${vwap} notional=${notional} high=${stats.high ?? "—"} low=${stats.low ?? "—"}`,
      );
    }
    const fillRate =
      lastMetrics && Number(lastMetrics.committed) > 0
        ? (
            (Number(lastMetrics.transmitted) / Number(lastMetrics.committed)) *
            100
          ).toFixed(1)
        : "—";
    lines.unshift(`fill_rate_pct=${fillRate} trades=${tradeEvents.length} vwap_window=3600s`);
    analyticsSummary.textContent = lines.join("\n");
  }

  function paintMetricsTable(): void {
    if (!lastMetrics) {
      metricsTableBody.innerHTML =
        '<tr><td colspan="4">metrics unavailable (check broker / CORS / proxy)</td></tr>';
      return;
    }
    const rows = filterMetricRows(
      metricRowsFromSnapshot(lastMetrics),
      metricsFilter.value,
      activeMetricCategories,
    );
    metricsTableBody.innerHTML = rows
      .map(
        (r) =>
          `<tr><td>${escapeHtml(r.name)}</td><td>${escapeHtml(r.value)}</td><td>${escapeHtml(
            r.unit,
          )}</td><td>${escapeHtml(r.category)}</td></tr>`,
      )
      .join("");
    metricsRawJson.textContent = metricsText;
  }

  async function refreshMetrics(): Promise<void> {
    try {
      const res = await fetch(brokerConfig.metricsUrl);
      lastMetrics = (await res.json()) as Record<string, unknown>;
      metricsText = JSON.stringify(lastMetrics, null, 2);
      paintMetricsTable();
      uiFlush.schedule();
    } catch {
      metricsTableBody.innerHTML =
        '<tr><td colspan="4">metrics unavailable (check broker / CORS / proxy)</td></tr>';
      metricsRawJson.textContent = "";
      statusEl.classList.add("warn");
    }
  }

  async function refreshParityEvidence(): Promise<void> {
    const gates = [
      "C01",
      "C02",
      "C03",
      "C04",
      "C05",
      "C06",
      "C07",
      "G01",
      "G02",
      "G03",
      "G04",
      "G05",
      "G06",
      "U08",
      "X15",
      "R5",
      "R6",
    ];
    const lines: string[] = [
      "R5/R6 verification manifests (offline bundle)",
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
      const [policy, queues, diag, cluster] = await Promise.all([
        fetch(adminUrl("/admin/v1/policy")).then((r) => r.json()),
        fetch(adminUrl("/admin/v1/queues")).then((r) => r.json()),
        fetch(adminUrl("/admin/v1/diagnostics")).then((r) => r.json()),
        fetch(adminUrl("/admin/v1/cluster")).then((r) => r.json()),
      ]);
      policyEl.textContent = JSON.stringify({ policy, audit_hint: "GET /admin/v1/audit" }, null, 2);
      queueEl.textContent = JSON.stringify(queues, null, 2);
      diagnosticsEl.textContent = JSON.stringify(diag, null, 2);
      clusterHealth.textContent = JSON.stringify(cluster, null, 2);
      envPill.textContent = String(policy.profile ?? "dev").replace(/.*::/, "");
    } catch {
      policyEl.textContent = "admin unavailable — start volts-broker admin listener";
    }
  }

  async function refreshViews(): Promise<void> {
    try {
      const res = await fetch(
        adminUrl(`/admin/v1/views?topic=${encodeURIComponent(activeTopic)}`),
      );
      const body = await res.json();
      joinLineageEl.textContent = JSON.stringify(body.joinLineage ?? {}, null, 2);
      const grouped = (body.grouped ?? []) as Record<string, unknown>[];
      joinsGroupedBody.innerHTML = grouped
        .map(
          (g) =>
            `<tr><td>${esc(g.desk)}</td><td>${esc(g.currency)}</td><td>${esc(
              g.count,
            )}</td><td>${esc(g.sumQty)}</td><td>${esc(g.minQty)}</td><td>${esc(
              g.maxQty,
            )}</td><td>${esc(g.avgQty)}</td></tr>`,
        )
        .join("");
      const joined = (body.joined ?? []) as Record<string, unknown>[];
      joinedRowsBody.innerHTML = joined
        .slice(0, 200)
        .map(
          (j) =>
            `<tr><td>${esc(j.orderKey)}</td><td>${esc(j.desk)}</td><td>${esc(
              j.securitySymbol ?? j.instrumentId,
            )}</td><td>${cellOrDash(j.quantity)}</td><td>${cellOrDash(
              j.securityPrice ?? j.sec_price,
            )}</td></tr>`,
        )
        .join("");
    } catch {
      joinLineageEl.textContent = "views unavailable";
    }
  }

  async function loadTopics(): Promise<void> {
    try {
      const res = await fetch(adminUrl("/admin/v1/topics"));
      const body = await res.json();
      const topics = (body.topics ?? ["orders"]) as string[];
      topicSelect.innerHTML = topics
        .map((t) => `<option value="${escapeHtml(t)}">${escapeHtml(t)}</option>`)
        .join("");
      activeTopic = body.default ?? topics[0] ?? "orders";
      topicSelect.value = activeTopic;
    } catch {
      topicSelect.innerHTML = `<option value="orders">orders</option>`;
    }
  }

  async function runSql(explain: boolean): Promise<void> {
    sqlAbort?.abort();
    sqlAbort = new AbortController();
    sqlCancelBtn.disabled = false;
    const sql = sqlInput.value.trim();
    try {
      const res = await fetch(adminUrl("/admin/v1/sql"), {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ sql, explain, topic: activeTopic }),
        signal: sqlAbort.signal,
      });
      const body = await res.json();
      if (body.error) {
        sqlOutEl.textContent = String(body.error);
        sqlPlanEl.textContent = "";
        return;
      }
      sqlTimingEl.textContent = body.timingMs
        ? `${Number(body.timingMs).toFixed(2)} ms · ${body.rowCount ?? 0} rows`
        : "";
      sqlPlanEl.textContent = JSON.stringify(body.plan ?? {}, null, 2);
      lastSqlRows = (body.rows ?? []) as Record<string, unknown>[];
      renderSqlResults(lastSqlRows);
      sqlOutEl.textContent = explain ? "EXPLAIN" : "OK";
      const li = document.createElement("li");
      li.textContent = sql.slice(0, 120);
      sqlHistory.prepend(li);
    } catch (e) {
      if ((e as Error).name !== "AbortError") {
        sqlOutEl.textContent = String(e);
      }
    } finally {
      sqlCancelBtn.disabled = true;
    }
  }

  function renderSqlResults(rows: Record<string, unknown>[]): void {
    if (!rows.length) {
      sqlHead.innerHTML = "";
      sqlResultBody.innerHTML = "";
      return;
    }
    const cols = Object.keys(rows[0]);
    sqlHead.innerHTML = cols.map((c) => `<th>${escapeHtml(c)}</th>`).join("");
    sqlResultBody.innerHTML = rows
      .map((r) => {
        return `<tr>${cols
          .map((c) => `<td>${escapeHtml(String(r[c] ?? ""))}</td>`)
          .join("")}</tr>`;
      })
      .join("");
  }

  async function connect(): Promise<void> {
    session?.close();
    statusEl.textContent = "connecting…";
    statusEl.classList.remove("ok", "warn", "err");
    connectStarted = performance.now();
    session = new VoltsSession({
      url: brokerConfig.wsUrl,
      hello: {
        rid: "ui-1",
        client: "console-r6",
        capabilities: ["snapshot", "progress", "resume"],
      },
    });
    await session.open();
    latencyMs = Math.round(performance.now() - connectStarted);
    statusEl.textContent = `connected · ${latencyMs}ms`;
    statusEl.classList.add("ok");
    session.onData(handleMessage);
    await resubscribe();
  }

  async function resubscribe(): Promise<void> {
    if (!session) {
      return;
    }
    await session.send({
      op: "SUBSCRIBE",
      rid: "ui-sub",
      sid: "console",
      topic: activeTopic,
      mode: "snapshot_live",
      where: filterInput.value,
    });
  }

  function exportSql(fmt: "csv" | "json"): void {
    if (!lastSqlRows.length) {
      return;
    }
    let blob: Blob;
    if (fmt === "json") {
      blob = new Blob([JSON.stringify(lastSqlRows, null, 2)], {
        type: "application/json",
      });
    } else {
      const cols = Object.keys(lastSqlRows[0]);
      const lines = [
        cols.join(","),
        ...lastSqlRows.map((r) => cols.map((c) => JSON.stringify(r[c] ?? "")).join(",")),
      ];
      blob = new Blob([lines.join("\n")], { type: "text/csv" });
    }
    const a = document.createElement("a");
    a.href = URL.createObjectURL(blob);
    a.download = `volts-query.${fmt}`;
    a.click();
  }

  wireNavigation();
  wireCommandPalette();
  wireMetricCategoryChips();

  pauseBtn.addEventListener("click", () => {
    livePaused = true;
    liveIndicator.textContent = "PAUSED";
    liveIndicator.classList.remove("live");
    liveIndicator.classList.add("paused");
    pauseBtn.disabled = true;
    resumeBtn.disabled = false;
  });
  resumeBtn.addEventListener("click", () => {
    livePaused = false;
    liveIndicator.textContent = "LIVE";
    liveIndicator.classList.add("live");
    liveIndicator.classList.remove("paused");
    pauseBtn.disabled = false;
    resumeBtn.disabled = true;
    uiFlush.flushNow();
  });

  tapePauseBtn.addEventListener("click", () => {
    tapePaused = true;
    tapeFrozen = tapeBuffer.slice();
    tapePauseBtn.disabled = true;
    tapeResumeBtn.disabled = false;
  });
  tapeResumeBtn.addEventListener("click", () => {
    tapePaused = false;
    tapeFrozen = null;
    tapePauseBtn.disabled = false;
    tapeResumeBtn.disabled = true;
    paintTape();
  });

  inspectorPauseBtn.addEventListener("click", () => {
    inspectorPaused = true;
    inspectorFrozen = inspectorEl.textContent;
    inspectorPauseBtn.disabled = true;
    inspectorResumeBtn.disabled = false;
  });
  inspectorResumeBtn.addEventListener("click", () => {
    inspectorPaused = false;
    inspectorFrozen = null;
    inspectorPauseBtn.disabled = false;
    inspectorResumeBtn.disabled = true;
    if (lastInspectorMsg) {
      setInspector(lastInspectorMsg);
    }
  });

  reconnectBtn.addEventListener("click", () => void connect());
  document.getElementById("filter-apply")?.addEventListener("click", () => void resubscribe());
  document.querySelectorAll(".chip").forEach((chip) => {
    chip.addEventListener("click", () => {
      const f = chip.getAttribute("data-filter");
      if (f) {
        filterInput.value = f;
        void resubscribe();
      }
    });
  });
  topicSelect.addEventListener("change", () => {
    activeTopic = topicSelect.value;
    void connect();
    void refreshViews();
  });

  sqlRunBtn.addEventListener("click", () => void runSql(false));
  sqlExplainBtn.addEventListener("click", () => void runSql(true));
  sqlCancelBtn.addEventListener("click", () => sqlAbort?.abort());
  document.getElementById("sql-export-csv")?.addEventListener("click", () => exportSql("csv"));
  document.getElementById("sql-export-json")?.addEventListener("click", () => exportSql("json"));
  metricsFilter.addEventListener("input", () => {
    paintMetricsTable();
  });

  document.getElementById("diag-bundle")?.addEventListener("click", () => {
    const blob = new Blob(
      [
        JSON.stringify(
          { metrics: lastMetrics, diagnostics: diagnosticsEl.textContent, at: new Date().toISOString() },
          null,
          2,
        ),
      ],
      { type: "application/json" },
    );
    const a = document.createElement("a");
    a.href = URL.createObjectURL(blob);
    a.download = "volts-diagnostics.json";
    a.click();
  });

  document.getElementById("wb-publish")?.addEventListener("click", () => {
    void session?.send({
      op: "PUBLISH",
      rid: "wb-pub",
      topic: activeTopic,
      key: `test-${Date.now()}`,
      data: {
        region: "EMEA",
        status: "WORKING",
        desk: "desk-ui",
        filled: "0",
      },
    });
  });

  setInterval(() => {
    const now = performance.now();
    throughputSamples.push(lastMsgCount);
    if (throughputSamples.length > 60) {
      throughputSamples.shift();
    }
    lastMsgCount = 0;
    void refreshMetrics();
    void refreshViews();
  }, 1000);

  void loadTopics();
  void connect();
  void refreshMetrics();
  void refreshAdminPanels();
  setInterval(() => void refreshAdminPanels(), 8000);
  void refreshParityEvidence();
  setInterval(() => void refreshParityEvidence(), 12000);
  void refreshViews();
  uiFlush.flushNow();
}

function escapeHtml(s: string): string {
  return s
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;");
}

function esc(v: unknown): string {
  return escapeHtml(String(v ?? ""));
}

function cellOrDash(v: unknown): string {
  if (v === null || v === undefined || v === "") {
    return "—";
  }
  return escapeHtml(String(v));
}

function coerceBigInt(v: unknown): bigint | null {
  if (v === null || v === undefined) {
    return null;
  }
  if (typeof v === "bigint") {
    return v;
  }
  if (typeof v === "number" && Number.isFinite(v)) {
    return BigInt(Math.trunc(v));
  }
  const s = String(v).trim();
  if (!s) {
    return null;
  }
  if (s.includes(".")) {
    const [whole, frac = "0"] = s.split(".");
    const fracPad = frac.padEnd(4, "0").slice(0, 4);
    return BigInt(whole || "0") * 10_000n + BigInt(fracPad);
  }
  const digits = s.replace(/[^\d-]/g, "");
  if (!digits || digits === "-") {
    return null;
  }
  return BigInt(digits);
}

function formatTime(t: number): string {
  const d = new Date(t);
  return d.toISOString().slice(11, 23);
}