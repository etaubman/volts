import { wireConnections } from "./connections/inspection.js";
import {
  VoltsSession,
  VoltsError,
  type WireMessage,
  type WireRow,
  SnapshotEpoch,
  allWindowStats,
  type TradeEvent,
} from "@volts/client";
import { GridSubscriptions } from "./subscriptions.js";
import { OrderPin, observeOrder, renderComparison, type Observation } from "./order_pin.js";
import { wireRecipes } from "./recipe.js";
import { wireWatch } from "./watch.js";
import { wireSchemaPanel } from "./schema_panel.js";
import { scope } from "./watchlist.js";
import StoreWorker from "./worker?worker";
import { brokerConfig } from "./config.js";
import { BatchedFlush } from "./batch.js";
import {
  categoryChipLabels,
  filterMetricRows,
  metricRowsFromSnapshot,
  type MetricCategory,
} from "./metrics_table.js";
import { RingBuffer } from "./ring_buffer.js";
import { collectNewestTapeMatches } from "./tape_collect.js";
import { collectVisibleSowRows, normalizeSowGridQuery } from "./sow_grid.js";
import { InspectorAutoRender } from "./inspector_schedule.js";
import { ConsoleWorkerBridge } from "./worker_bridge.js";
import {
  formatSqlPageLabel,
  sqlPageCount,
  sqlPageSlice,
} from "./sql_result_page.js";
import { patchTableBody, sortRows, type SortDir } from "./table_patch.js";
import {
  cycleThemeMode,
  readStoredTheme,
  resolvedTheme,
  setThemeMode,
  themeLabel,
  wireSystemThemeListener,
  type ThemeMode,
} from "./theme.js";
import {
  formatUs,
  parseMonitorSnapshot,
  slowDropTotal,
  type MonitorSnapshot,
} from "./telemetry.js";
import { drawSparkline } from "./sparkline.js";
import { buildDemoPublishFrame, buildWorkbenchPublishFrame } from "./demo_publish.js";
import {
  subscriberRowCells,
  subscriberRowsFromAdminStats,
  subscriberWirePayload,
  type SubscriberRow,
} from "./subscribers.js";
import { queueMonitorRows } from "./queue_rows.js";
import {
  summarizeWireMessage,
} from "./tape_summary.js";
import { onSessionClose } from "./session_hooks.js";
import {
  clusterTopologyFromInputs,
  renderClusterTopologyHtml,
  type BrokerPathHealth,
} from "./cluster_health.js";
import { readJsonResponse } from "./fetch_json.js";
import {
  classifyStreamEmpty,
  streamEmptyRowHtml,
  type WsLinkState,
} from "./stream_empty_state.js";
import { renderInspectorBody } from "./inspector_frame.js";
import {
  buildOverviewTapeRows,
  mergeOverviewTopics,
  overviewEmptyRowHtml,
  overviewTapeCells,
  overviewTopicCells,
  sortOverviewTopics,
  topicSummaryWireMessage,
  type OverviewTopicRow,
} from "./overview_live.js";
import {
  chartCalloutsHtml,
  chartStats,
  drawMetricsChart,
  hoverAt,
  pickHoverIndex,
  type ChartHover,
} from "./metrics_chart.js";
import { applyPauseToggleButton } from "./pause_toggle.js";
import { SQL_PRESETS } from "./sql_presets.js";
import { liveTapeCells } from "./tape_cells.js";

const TAPE_CAP = 400;
const WS_PRESETS_KEY = "volts-console-ws-presets";
const WS_ACTIVE_KEY = "volts-console-ws-active";
const VIEWS_PIN_KEY = "volts-console-views-pin";
const JOINED_UI_LIMIT = 200;
const adminBase = brokerConfig.adminBase;

type TapeRow = {
  ordinal: number;
  t: number;
  op: string;
  topic: string;
  key: string;
  summary: string;
  raw: WireMessage;
};

/**
 * Bind the page once, after the console markup is available. Event handlers,
 * polling timers and the store worker live for the lifetime of the document.
 * Socket sessions can change many times within that lifetime.
 *
 * The socket feeds the live grid and event tape. HTTP requests sample broker
 * state independently, so a panel refresh can lag a frame already on screen.
 */
export function bootConsole(): void {
  const statusEl = document.getElementById("status")!;
  const tapeBody = document.querySelector("#tape") as HTMLTableSectionElement;
  const metricsTableBody = document.querySelector(
    "#metrics-table-body",
  ) as HTMLTableSectionElement;
  const metricsRawJson = document.getElementById("metrics-raw-json")!;
  const metricsCategoryChips = document.getElementById("metrics-category-chips")!;
  const gridBody = document.querySelector("#sow-grid tbody") as HTMLTableSectionElement;
  const inspectorEl = document.getElementById("inspector-body")!;
  const filterInput = document.getElementById("filter-expr") as HTMLInputElement;
  const livePauseToggle = document.getElementById("live-pause-toggle") as HTMLButtonElement;
  const reconnectBtn = document.getElementById("reconnect") as HTMLButtonElement;
  const queueTableBody = document.querySelector(
    "#queues-table-body",
  ) as HTMLTableSectionElement;
  const queueDlqKpi = document.getElementById("queue-dlq-depth")!;
  const subscribersFilter = document.getElementById(
    "subscribers-filter",
  ) as HTMLInputElement;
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
  const sqlRowCountEl = document.getElementById("sql-row-count")!;
  const sqlElapsedEl = document.getElementById("sql-elapsed")!;
  const sqlPresetChips = document.getElementById("sql-preset-chips")!;
  const sqlHead = document.getElementById("sql-result-head")!;
  const sqlResultBody = document.getElementById("sql-result-body")!;
  const sqlPagePrev = document.getElementById("sql-page-prev") as HTMLButtonElement | null;
  const sqlPageNext = document.getElementById("sql-page-next") as HTMLButtonElement | null;
  const sqlPageStatus = document.getElementById("sql-page-status");
  const sqlHistory = document.getElementById("sql-history")!;
  const liveTapeBadge = document.getElementById("live-tape-badge");
  const sowLiveBadge = document.getElementById("sow-live-badge");
  const sowGridSearch = document.getElementById("sow-grid-search") as HTMLInputElement | null;
  const topicSelect = document.getElementById("topic-select") as HTMLSelectElement;
  const endpointSelect = document.getElementById("endpoint-select") as HTMLSelectElement;
  const streamFilterInput = document.getElementById("stream-filter") as HTMLInputElement;
  const topicsTableBody = document.querySelector(
    "#topics-table-body",
  ) as HTMLTableSectionElement;
  const subscribersTableBody = document.querySelector(
    "#subscribers-table-body",
  ) as HTMLTableSectionElement;
  const overviewMetricsChart = document.getElementById(
    "overview-metrics-chart",
  ) as HTMLCanvasElement;
  const overviewChartCallouts = document.getElementById("overview-chart-callouts")!;
  const overviewChartTooltip = document.getElementById("overview-chart-tooltip")!;
  const overviewTopicsBody = document.querySelector(
    "#overview-topics-body",
  ) as HTMLTableSectionElement;
  const overviewTapeBody = document.querySelector(
    "#overview-tape-body",
  ) as HTMLTableSectionElement;
  const sparkBrokerThroughput = document.getElementById(
    "spark-broker-throughput",
  ) as HTMLCanvasElement;
  const sparkBrokerLatency = document.getElementById(
    "spark-broker-latency",
  ) as HTMLCanvasElement;
  const brokerQueueTelemetry = document.getElementById("broker-queue-telemetry")!;
  const telHealth = document.getElementById("tel-health")!;
  const telRate = document.getElementById("tel-rate")!;
  const telP50 = document.getElementById("tel-p50")!;
  const telP99 = document.getElementById("tel-p99")!;
  const telTopics = document.getElementById("tel-topics")!;
  const telSubs = document.getElementById("tel-subs")!;
  const telDrops = document.getElementById("tel-drops")!;
  const themeToggleBtn = document.getElementById("theme-toggle") as HTMLButtonElement;
  const themeToggleLabel = document.getElementById("theme-toggle-label");
  const themeIcon = document.getElementById("theme-icon");
  const showProgress = document.getElementById("show-progress") as HTMLInputElement;
  const tapePauseBtn = document.getElementById("tape-pause") as HTMLButtonElement;
  const tapeResumeBtn = document.getElementById("tape-resume") as HTMLButtonElement;
  const liveIndicator = document.getElementById("live-indicator")!;
  const kpiStrip = document.getElementById("kpi-strip")!;
  const clusterHealth = document.getElementById("cluster-health")!;
  const analyticsSummary = document.getElementById("analytics-summary")!;
  const metricsFilter = document.getElementById("metrics-filter") as HTMLInputElement;
  const envPill = document.getElementById("env-pill")!;

  // The grid reads the local SnapshotEpoch synchronously. The worker runs a
  // separate SDK reducer and batches wire frames before reporting progress.
  const worker = new StoreWorker();
  const workerBridge = new ConsoleWorkerBridge(worker, (stats) => {
    if (wsLinkState !== "connected" || !subscriptions?.active) return;
    statusEl.textContent = `live · rev ${stats.revision} · ${latencyMs}ms`;
    statusEl.classList.add("ok");
  });
  const sowGridCellCache = new Map<string, string[]>();
  let sowGridSearchNorm = "";
  let sqlResultPage = 0;
  let sqlResultGeneration = 0;
  const inspectorAuto = new InspectorAutoRender(
    (msg) => {
      if (pin?.comparison) return;
      const theme = resolvedTheme(themeMode);
      inspectorEl.innerHTML = renderInspectorBody(msg, theme);
    },
    () =>
      !document.getElementById("inspector")?.classList.contains("closed") &&
      !document.querySelector(".workspace")?.classList.contains("inspector-closed"),
  );
  let sow = new SnapshotEpoch();
  const subscriptionNotice = document.getElementById("subscription-notice")!;
  const updateWatch = wireWatch();
  const previewButton = document.querySelector<HTMLButtonElement>("#filter-preview")!;
  const applyButton = document.querySelector<HTMLButtonElement>("#filter-apply")!;
  const cancelButton = document.querySelector<HTMLButtonElement>("#filter-cancel")!;
  const refreshButton = document.querySelector<HTMLButtonElement>("#filter-refresh")!;
  const acceptedLabel = document.getElementById("accepted-filter")!;
  let subscriptions: GridSubscriptions | undefined;
  const symbols = document.querySelector<HTMLInputElement>("#watch-symbols")!;
  let acceptedScope = scope(filterInput.value, "");
  let draftScope = acceptedScope;
  let acceptedFilter = acceptedScope.where;
  let session: VoltsSession | undefined;
  let ordinal = 0;
  const displayedRows = new Map<string, WireRow>();
  let displayedPosition = "unknown";
  let displayedSid: string | undefined;
  let displayedEpoch: number | undefined;
  const tapeBuffer = new RingBuffer<TapeRow>(TAPE_CAP);
  let tapeFrozen: TapeRow[] | null = null;
  let tapePaused = false;
  let frozenAt = 0;
  const tapeGap = document.getElementById("tape-gap")!;

  function freezeTape() {
    if (tapeFrozen) return;
    frozenAt = ordinal;
    tapeFrozen = tapeBuffer.snapshot();
    tapeGap.textContent = "";
  }

  function releaseTape() {
    if (!tapeFrozen || livePaused || tapePaused) return;
    tapeFrozen = null;
    const missed = ordinal - frozenAt - TAPE_CAP;
    if (missed > 0) tapeGap.textContent = "Tape truncated · " + missed + " missed during pause";
  }
  let livePaused = false;
  let activeTopic = "events";
  let lastMetrics: Record<string, unknown> | null = null;
  let metricsText = "";
  const activeMetricCategories = new Set<MetricCategory>();
  let lastSqlRows: Record<string, unknown>[] = [];
  let lastSqlElapsedMs: number | null = null;
  let sqlAbort: AbortController | null = null;
  const tradeEvents: TradeEvent[] = [];
  const throughputSamples: number[] = [];
  const latencyP99Samples: number[] = [];
  const latencyP50Samples: number[] = [];
  const topicMsgCounts = new Map<string, number>();
  const topicDrops = new Map<string, number>();
  const topicSparkHistories = new Map<string, number[]>();
  let lastOverviewTopicRows: OverviewTopicRow[] = [];
  let overviewTopicKbdIndex = -1;
  let overviewTapeKbdIndex = -1;
  let lastClusterRaw: Record<string, unknown> = { cluster: "disabled" };
  let clusterPollOk = true;
  let brokerSessionStarted = Date.now();
  let overviewTopicSortKey: keyof OverviewTopicRow = "msgps";
  let overviewTopicSortDir: SortDir = "desc";
  let chartHover: ChartHover = null;
  let lastMsgCount = 0;
  let lastMonitor: MonitorSnapshot | null = null;
  let themeMode: ThemeMode = readStoredTheme();
  let wsUrl = brokerConfig.wsUrl;
  let reconnectAttempt = 0;
  let reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  let topicSortKey: "topic" | "msgps" | "sow" | "subs" = "topic";
  let topicSortDir: SortDir = "asc";
  let lastInspectorMsg: WireMessage | null = null;
  let selectedSowKey: string | null = null;
  let connectStarted = 0;
  let latencyMs = 0;
  let wsLinkState: WsLinkState = "connecting";
  let adminPathOk = false;
  let metricsPathOk = false;
  let lastAdminOkAt: number | null = null;
  let lastMetricsOkAt: number | null = null;
  let adminFetchAbort: AbortController | null = null;
  let totalMsgsOnActiveTopic = 0;
  let viewsPinRefresh = localStorage.getItem(VIEWS_PIN_KEY) === "1";
  let viewsTopicGeneration = "";
  let viewsFetchInflight: { topic: string; generation: string } | null = null;
  let viewsAbort: AbortController | null = null;
  let viewsLineageDelayed = false;
  let tradeEventsRevision = 0;
  let analyticsCache: { revision: number; text: string } | null = null;

  function brokerPathHealth(): BrokerPathHealth {
    return {
      ws: wsLinkState,
      admin: adminPathOk,
      metrics: metricsPathOk,
      lastAdminOkAt,
      lastMetricsOkAt,
    };
  }

  // Switching endpoints invalidates pending queries and polls as well as the
  // socket. Give subsequent polls a fresh signal and reset the chart samples.
  function resetBrokerState(clearEndpointDisplay = false): void {
    sqlAbort?.abort();
    sqlAbort = null;
    sqlCancelBtn.disabled = true;
    if (reconnectTimer) {
      clearTimeout(reconnectTimer);
      reconnectTimer = null;
    }
    adminFetchAbort?.abort();
    adminFetchAbort = new AbortController();
    subscriptions?.dispose();
    session?.close();
    session = undefined;
    reconnectAttempt = 0;
    lastMetrics = null;
    metricsText = "";
    lastMonitor = null;
    lastClusterRaw = { cluster: "disabled" };
    clusterPollOk = true;
    adminPathOk = false;
    metricsPathOk = false;
    lastAdminOkAt = null;
    lastMetricsOkAt = null;
    totalMsgsOnActiveTopic = 0;
    topicMsgCounts.clear();
    topicDrops.clear();
    tapeBuffer.clear();
    frozenAt = ordinal;
    tapeGap.textContent = "";
    tapeFrozen = null;
    livePaused = tapePaused = false;
    tapePauseBtn.disabled = false;
    tapeResumeBtn.disabled = true;
    applyPauseToggleButton(livePauseToggle, false);
    syncPanelLiveBadges();
    throughputSamples.length = 0;
    latencyP50Samples.length = 0;
    latencyP99Samples.length = 0;
    lastMsgCount = 0;
    sow = new SnapshotEpoch();
    workerBridge.reset();
    sowGridCellCache.clear();
    sowGridSearchNorm = "";
    wsLinkState = "connecting";
    if (clearEndpointDisplay) {
      statusEl.textContent = "connecting…";
    }
    statusEl.classList.remove("ok", "warn", "err", "reconnecting");
    liveIndicator.textContent = "CONNECTING";
    liveIndicator.classList.remove("live", "paused");
    paintMetricsTable();
    paintSubscribersTable([]);
    subscribersTableBody.innerHTML =
      '<tr><td colspan="7" class="empty-state">Subscribers loading…</td></tr>';
    policyEl.textContent = "Loading admin…";
    joinLineageEl.textContent = "Views idle — open Views & Joins to activate";
    viewsTopicGeneration = "";
    viewsFetchInflight = null;
    viewsAbort?.abort();
    viewsAbort = null;
    paintClusterTopology();
    uiFlush.flushNow();
  }

  // Both tapes share the inspector lookup. Paint the filtered live tape first
  // to rebuild the map, then add the overview's independent, unfiltered slice.
  const uiFlush = new BatchedFlush(() => {
    workerBridge.commitStatsOnPaint();
    paintTape();
    if (!livePaused) {
      paintGrid();
      paintKpis();
    }
    paintTopicsTable();
    paintAnalytics();
    paintTopbarTelemetry();
    paintBrokerHealth();
    paintClusterTopology();
    paintOverviewChart();
    paintOverviewTopicsTable();
    paintOverviewTapeTable();
  }, 100);

  function adminUrl(path: string): string {
    return `${adminBase}${path}`;
  }

  function joinsPanelVisible(): boolean {
    const panel = document.getElementById("panel-joins");
    return !!panel && !panel.hidden && panel.classList.contains("active");
  }

  function shouldPollLiveViews(): boolean {
    return joinsPanelVisible() || viewsPinRefresh;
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
    if (panelId === "panel-joins") {
      void refreshViews();
    }
  }

  function openInspector(): void {
    document.querySelector(".workspace")?.classList.remove("inspector-closed");
    document.getElementById("inspector")?.classList.remove("closed");
    if (lastInspectorMsg) {
      inspectorAuto.renderIfVisible(lastInspectorMsg);
    } else {
      inspectorEl.innerHTML =
        '<p class="inspector-empty muted">Select a tape or SOW row to inspect payload JSON.</p>';
    }
  }

  function closeInspector(): void {
    document.querySelector(".workspace")?.classList.add("inspector-closed");
    document.getElementById("inspector")?.classList.add("closed");
  }

  function wireNavigation(): void {
    document.querySelectorAll<HTMLButtonElement>(".nav-item").forEach((btn) => {
      const label = btn.textContent!.trim();
      btn.setAttribute("aria-label", label);
      btn.title = label;
      btn.addEventListener("click", () => {
        const panel = btn.getAttribute("data-panel");
        if (panel) {
          showPanel(panel);
        }
      });
    });
    const toggle = document.getElementById("sidebar-collapse")!;
    toggle.addEventListener("click", () => {
      const collapsed = document.getElementById("app")!.classList.toggle("sidebar-collapsed");
      toggle.textContent = collapsed ? "»" : "«";
      toggle.title = collapsed ? "Expand sidebar" : "Collapse sidebar";
      toggle.setAttribute("aria-label", toggle.title);
      toggle.setAttribute("aria-expanded", String(!collapsed));
    });
    updateThemeToggleUi();
    themeToggleBtn?.addEventListener("click", () => {
      themeMode = cycleThemeMode(themeMode);
      updateThemeToggleUi();
      paintBrokerHealth();
      paintOverviewChart();
      if (lastInspectorMsg) {
        inspectorAuto.renderIfVisible(lastInspectorMsg);
      }
    });
    wireSystemThemeListener(() => {
      if (themeMode === "system") {
        setThemeMode("system");
        updateThemeToggleUi();
        paintBrokerHealth();
      }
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

  function closeCommandPalette(): void {
    const palette = document.getElementById("cmd-palette");
    if (!palette) {
      return;
    }
    palette.hidden = true;
    palette.classList.add("hidden");
  }

  function wireCommandPalette(): void {
    const palette = document.getElementById("cmd-palette")!;
    const input = document.getElementById("cmd-palette-input") as HTMLInputElement;
    const list = document.getElementById("cmd-palette-list")!;
    type PaletteCommand = { label: string; keywords?: string; action: () => void };
    let filteredCommands: PaletteCommand[] = [];
    let focusedIdx = 0;

    function navCommands(): PaletteCommand[] {
      const staticNav: PaletteCommand[] = [
        { label: "Go: Overview", action: () => showPanel("panel-overview") },
        { label: "Go: Live Stream & SOW", action: () => showPanel("panel-live") },
        { label: "Go: Broker Health", action: () => showPanel("panel-broker") },
        { label: "Go: Metrics & Telemetry", action: () => showPanel("panel-metrics") },
        { label: "Go: Topics & SOW", action: () => showPanel("panel-sow") },
        { label: "Go: Subscribers", action: () => showPanel("panel-subscribers") },
        { label: "Go: Views & Joins", action: () => showPanel("panel-joins") },
        { label: "Go: Schemas", action: () => showPanel("panel-schema") },
        { label: "Go: SQL Studio", action: () => showPanel("panel-sql") },
        { label: "Go: Queues & DLQ", action: () => showPanel("panel-queues") },
        { label: "Go: Demo & Load", action: () => showPanel("panel-demo") },
        { label: "Go: Auth & Policy", action: () => showPanel("panel-policy") },
        { label: "Go: Diagnostics", action: () => showPanel("panel-diagnostics") },
        { label: "Go: Parity & Gate Evidence", action: () => showPanel("panel-parity") },
        { label: "Focus stream filter", action: () => streamFilterInput?.focus() },
        { label: "Reconnect broker", action: () => void connect() },
        { label: "Send demo burst", action: () => void sendDemoBurst() },
        { label: "Toggle theme", action: () => themeToggleBtn?.click() },
      ];
      const topicNav = Array.from(topicSelect.options).map((opt) => {
        const topic = opt.value;
        return {
          label: `Topic: ${topic}`,
          keywords: topic,
          action: () => {
            selectTopic(topic);
            showPanel("panel-sow");
          },
        };
      });
      return [...staticNav, ...topicNav];
    }

    function paintPaletteList(commands: PaletteCommand[]): void {
      filteredCommands = commands;
      focusedIdx = 0;
      list.innerHTML = commands
        .map(
          (c, i) =>
            `<li><button type="button" data-idx="${i}" class="${
              i === 0 ? "focused" : ""
            }">${escapeHtml(c.label)}</button></li>`,
        )
        .join("");
    }

    function syncFocusRing(): void {
      list.querySelectorAll<HTMLButtonElement>("button").forEach((btn, i) => {
        btn.classList.toggle("focused", i === focusedIdx);
      });
      const active = list.querySelector<HTMLButtonElement>("button.focused");
      active?.scrollIntoView({ block: "nearest" });
    }

    function runFocused(): void {
      filteredCommands[focusedIdx]?.action();
      closeCommandPalette();
    }

    function openPalette(): void {
      palette.hidden = false;
      palette.classList.remove("hidden");
      input.value = "";
      paintPaletteList(navCommands());
      input.focus();
    }

    document.getElementById("cmd-palette-open")?.addEventListener("click", openPalette);
    input.addEventListener("input", () => {
      const q = input.value.trim().toLowerCase();
      const all = navCommands();
      if (!q) {
        paintPaletteList(all);
        return;
      }
      paintPaletteList(
        all.filter(
          (c) =>
            c.label.toLowerCase().includes(q) ||
            (c.keywords?.toLowerCase().includes(q) ?? false),
        ),
      );
    });
    input.addEventListener("keydown", (ev) => {
      if (!filteredCommands.length) {
        return;
      }
      if (ev.key === "ArrowDown") {
        ev.preventDefault();
        focusedIdx = Math.min(focusedIdx + 1, filteredCommands.length - 1);
        syncFocusRing();
      } else if (ev.key === "ArrowUp") {
        ev.preventDefault();
        focusedIdx = Math.max(focusedIdx - 1, 0);
        syncFocusRing();
      } else if (ev.key === "Enter") {
        ev.preventDefault();
        runFocused();
      }
    });
    list.addEventListener("click", (ev) => {
      const btn = (ev.target as HTMLElement).closest("button");
      if (!btn) {
        return;
      }
      const idx = Number(btn.getAttribute("data-idx"));
      if (Number.isFinite(idx)) {
        focusedIdx = idx;
        runFocused();
      }
    });
    palette.addEventListener("click", (ev) => {
      if (ev.target === palette) {
        closeCommandPalette();
      }
    });
  }

  let tapeClickBound = false;
  let overviewTapeClickBound = false;
  let lastSubscriberRows: SubscriberRow[] = [];
  let lastQueueSnapshot: Record<string, unknown> = {};
  let lastQueueRows: ReturnType<typeof queueMonitorRows> = [];
  let lastMetricDisplayRows: ReturnType<typeof filterMetricRows> = [];

  let keyboardOrder: string | undefined;
  let keyboardTape: string | undefined;
  for (const body of [gridBody, tapeBody]) {
    body.addEventListener("keydown", ev => {
      const rows = Array.from(body.querySelectorAll<HTMLTableRowElement>("tr[data-key]"));
      if (!rows.length) return;
      const index = rows.findIndex(row => row.classList.contains("kbd-focus"));
      let next: number;
      switch (ev.key) {
        case "Home": next = 0; break;
        case "End": next = rows.length - 1; break;
        case "ArrowDown": next = Math.min(index + 1, rows.length - 1); break;
        case "ArrowUp": next = Math.max(index - 1, 0); break;
        case "Enter":
          ev.preventDefault();
          rows[Math.max(index, 0)].click();
          if (!orderTools.hidden && !pin) pinButton.focus();
          return;
        default: return;
      }
      ev.preventDefault();
      rows[index]?.classList.remove("kbd-focus");
      if (body === gridBody) keyboardOrder = rows[next].dataset.key;
      else keyboardTape = rows[next].dataset.key;
      rows[next].classList.add("kbd-focus");
      rows[next].scrollIntoView?.({ block: "nearest" });
    });
  }

  function wireTapeDelegation(): void {
    if (tapeClickBound) {
      return;
    }
    tapeClickBound = true;
    tapeBody.addEventListener("click", (ev) => {
      const tr = (ev.target as HTMLElement).closest("tr");
      if (!tr?.dataset.key) {
        return;
      }
      const row = tapeRowByKey.get(tr.dataset.key);
      if (row) {
        openInspector();
        setInspector(row.raw);
      }
    });
  }

  function wireOverviewTapeDelegation(): void {
    if (overviewTapeClickBound) {
      return;
    }
    overviewTapeClickBound = true;
    overviewTapeBody.addEventListener("click", (ev) => {
      const tr = (ev.target as HTMLElement).closest("tr");
      if (!tr?.dataset.key) {
        return;
      }
      const row = tapeRowByKey.get(tr.dataset.key) ?? findTapeByRowKey(tr.dataset.key);
      if (row) {
        openInspector();
        setInspector(row.raw);
      }
    });
  }

  const tapeRowByKey = new Map<string, TapeRow>();

  function syncTapeRowKeys(slice: TapeRow[]): void {
    for (const r of slice) {
      tapeRowByKey.set(String(r.ordinal), r);
    }
  }

  function streamMatchesFilter(row: TapeRow, query: string): boolean {
    const q = query.trim();
    if (!q) {
      return true;
    }
    const hay = `${row.topic} ${row.key} ${row.op} ${row.summary}`;
    if (q.startsWith("/") && q.endsWith("/") && q.length > 2) {
      try {
        return new RegExp(q.slice(1, -1), "i").test(hay);
      } catch {
        return hay.toLowerCase().includes(q.toLowerCase());
      }
    }
    return hay.toLowerCase().includes(q.toLowerCase());
  }

  // Search the retained frames before limiting DOM rows. A match can be
  // older than the newest 120 events, even while the display is paused.
  function paintTape(): void {
    wireTapeDelegation();
    const source: RingBuffer<TapeRow> | TapeRow[] = tapeFrozen ?? tapeBuffer;
    const showProg = showProgress.checked;
    const streamQ = streamFilterInput?.value ?? "";
    tapeRowByKey.clear();
    const slice = collectNewestTapeMatches(source, 120, (r) => {
      if (!showProg && r.op === "PROGRESS") {
        return false;
      }
      return streamMatchesFilter(r, streamQ);
    });
    syncTapeRowKeys(slice);
    if (!slice.length) {
      const kind = classifyStreamEmpty({
        wsState: wsLinkState,
        hasMessagesOnTopic: totalMsgsOnActiveTopic > 0,
        filterActive: Boolean(streamQ.trim()),
        sowRowCount: sow.rows.size,
        tableFilteredEmpty: true,
      });
      tapeBody.innerHTML = streamEmptyRowHtml(5, kind, activeTopic, streamQ);
      syncPanelLiveBadges();
      return;
    }
    patchTableBody(
      tapeBody,
      slice.map((r, i) => {
        const rowKey = String(r.ordinal);
        const prev = i > 0 ? slice[i - 1] : undefined;
        return {
          key: rowKey,
          className: [r.op === "ERROR" ? "tape-row-error" : "", rowKey === keyboardTape ? "kbd-focus" : ""].join(" ").trim(),
          cellsHtml: liveTapeCells(r, prev),
        };
      }),
    );
    syncPanelLiveBadges();
  }

  function syncPanelLiveBadges(): void {
    const live = wsLinkState === "connected" && !!subscriptions?.active;
    for (const badge of [liveIndicator, liveTapeBadge, sowLiveBadge]) {
      if (!badge) continue;
      const paused = livePaused || (badge === liveTapeBadge && tapePaused);
      const label = !live ? "STALE" : paused ? "PAUSED" : "LIVE";
      if (badge.textContent !== label) badge.textContent = label;
      badge.classList.toggle("live", label === "LIVE");
      badge.classList.toggle("paused", label !== "LIVE");
    }
  }

  function paintGrid(): void {
    const searchQ = sowGridSearch?.value ?? "";
    const normQ = normalizeSowGridQuery(searchQ);
    if (normQ !== sowGridSearchNorm) {
      sowGridCellCache.clear();
      sowGridSearchNorm = normQ;
    }
    const subscriptionFilter = acceptedFilter.trim();
    const { visible } = collectVisibleSowRows(
      sow.rows as Map<string, WireRow>,
      normQ,
      800,
      (r) => [
        escapeHtml(r.key),
        escapeHtml(String(r.data.region ?? "")),
        escapeHtml(String(r.data.status ?? "")),
        escapeHtml(String(r.data.filled ?? "")),
        cellOrDash(r.data.desk),
      ],
      selectedSowKey,
      sowGridCellCache,
    );
    displayedRows.clear();
    displayedSid = subscriptions?.active?.sid;
    displayedEpoch = subscriptions?.active?.epoch;
    displayedPosition = subscriptions?.active?.position ?? "unknown";
    for (const item of visible) displayedRows.set(item.key, sow.rows.get(item.key)!);
    if (!visible.length) {
      const filterActive = Boolean(subscriptionFilter || searchQ.trim());
      const kind = classifyStreamEmpty({
        wsState: wsLinkState,
        hasMessagesOnTopic: totalMsgsOnActiveTopic > 0,
        filterActive,
        sowRowCount: sow.rows.size,
        tableFilteredEmpty: true,
      });
      const filterLabel = subscriptionFilter || searchQ.trim();
      gridBody.innerHTML = streamEmptyRowHtml(5, kind, activeTopic, filterLabel);
      return;
    }
    const focused = visible.find(row => row.key === keyboardOrder);
    if (focused) focused.className += " kbd-focus";
    patchTableBody(gridBody, visible);
  }

  if (!gridBody.dataset.wired) {
    gridBody.dataset.wired = "1";
    gridBody.addEventListener("click", (ev) => {
      const tr = (ev.target as HTMLElement).closest("tr");
      if (!tr?.dataset.key) {
        return;
      }
      selectedSowKey = tr.dataset.key;
      const row = displayedRows.get(selectedSowKey);
      if (row) {
        openInspector();
        setInspector({
          op: "ROWS",
          topic: activeTopic,
          sid: displayedSid,
          epoch: displayedEpoch,
          offset: displayedPosition,
          version: row.version,
          key: row.key,
          data: row.data,
        } as WireMessage);
      }
      if (!livePaused) paintGrid();
    });
  }

  function paintTopicsTable(): void {
    const monitorTopics = lastMonitor?.sowTopics ?? [];
    type TopicRow = { topic: string; msgps: number; sow: number; subs: number };
    const merged = new Map<string, TopicRow>();
    for (const t of monitorTopics) {
      merged.set(t.topic, {
        topic: t.topic,
        msgps: topicMsgCounts.get(t.topic) ?? 0,
        sow: t.sowRecords,
        subs: t.subscriptions,
      });
    }
    for (const [topic, count] of topicMsgCounts) {
      if (!merged.has(topic)) {
        merged.set(topic, { topic, msgps: count, sow: 0, subs: 0 });
      }
    }
    let list = [...merged.values()];
    const accessor = (r: TopicRow) => {
      if (topicSortKey === "topic") {
        return r.topic;
      }
      if (topicSortKey === "msgps") {
        return r.msgps;
      }
      if (topicSortKey === "sow") {
        return r.sow;
      }
      return r.subs;
    };
    list = sortRows(list, accessor, topicSortDir);
    patchTableBody(
      topicsTableBody,
      list.map((r) => ({
        key: r.topic,
        className: r.topic === activeTopic ? "selected" : "",
        cellsHtml: [
          escapeHtml(r.topic),
          escapeHtml(String(r.msgps)),
          escapeHtml(String(r.sow)),
          escapeHtml(String(r.subs)),
        ],
      })),
    );
  }

  function paintSubscribersTable(rows: SubscriberRow[]): void {
    lastSubscriberRows = rows;
    const q = subscribersFilter?.value?.trim().toLowerCase() ?? "";
    const filtered = q
      ? rows.filter((r) => {
          const hay = `${r.topic} ${r.sid} ${r.policy} ${r.filter}`.toLowerCase();
          return hay.includes(q);
        })
      : rows;
    patchTableBody(
      subscribersTableBody,
      filtered.map((r) => ({
        key: r.key,
        cellsHtml: subscriberRowCells(r),
      })),
    );
  }

  function updateThemeToggleUi(): void {
    if (!themeToggleBtn) {
      return;
    }
    const label = themeLabel(themeMode);
    themeToggleBtn.title = `Theme: ${label} (T)`;
    if (themeIcon) {
      themeIcon.textContent = resolvedTheme(themeMode) === "dark" ? "◑" : "◐";
    }
    if (themeToggleLabel) {
      themeToggleLabel.textContent = label;
    }
  }

  function paintClusterTopology(): void {
    const uptimeSec =
      wsLinkState === "connected" ? (Date.now() - brokerSessionStarted) / 1000 : 0;
    const vm = clusterTopologyFromInputs({
      clusterRaw: lastClusterRaw,
      wsUrl,
      metrics: lastMetrics,
      monitor: lastMonitor,
      uptimeSec,
      paths: brokerPathHealth(),
      clusterPollOk,
    });
    clusterHealth.innerHTML = renderClusterTopologyHtml(vm);
  }

  function paintOverviewChart(): void {
    const series = {
      throughput: throughputSamples,
      latencyP50: latencyP50Samples,
      latencyP99: latencyP99Samples,
    };
    drawMetricsChart(overviewMetricsChart, series, chartHover);
    const tpStats = chartStats(throughputSamples);
    const latStats = chartStats(latencyP99Samples);
    overviewChartCallouts.innerHTML = chartCalloutsHtml(tpStats, latStats);
    if (chartHover) {
      overviewChartTooltip.classList.remove("hidden");
      const fmtLat = (us: number) =>
        us >= 1000 ? `${(us / 1000).toFixed(2)} ms` : `${Math.round(us)} µs`;
      overviewChartTooltip.textContent = `${chartHover.throughput.toFixed(0)} msg/s · p50 ${fmtLat(chartHover.p50)} · p99 ${fmtLat(chartHover.p99)}`;
    } else {
      overviewChartTooltip.classList.add("hidden");
    }
  }

  function snapshotTopicSparkHistories(): void {
    for (const [topic, count] of topicMsgCounts) {
      const hist = topicSparkHistories.get(topic) ?? [];
      hist.push(count);
      while (hist.length > 24) {
        hist.shift();
      }
      topicSparkHistories.set(topic, hist);
    }
  }

  function topicRowClass(topic: string, kbdIndex: number, rowIndex: number): string {
    const parts: string[] = [];
    if (topic === activeTopic) {
      parts.push("selected");
    }
    if (kbdIndex === rowIndex) {
      parts.push("kbd-focus");
    }
    return parts.join(" ");
  }

  function paintOverviewTopicsTable(): void {
    const rows = sortOverviewTopics(
      mergeOverviewTopics(lastMonitor?.sowTopics ?? [], topicMsgCounts, topicDrops),
      overviewTopicSortKey,
      overviewTopicSortDir,
    );
    lastOverviewTopicRows = rows;
    if (overviewTopicKbdIndex >= rows.length) {
      overviewTopicKbdIndex = rows.length - 1;
    }
    if (rows.length === 0) {
      overviewTopicsBody.innerHTML = overviewEmptyRowHtml(6, "Awaiting topic samples…", true);
      return;
    }
    const maxMsgps = Math.max(...rows.map((r) => r.msgps), 1);
    const maxDrops = Math.max(...rows.map((r) => r.drops), 1);
    patchTableBody(
      overviewTopicsBody,
      rows.map((r, i) => ({
        key: r.topic,
        className: topicRowClass(r.topic, overviewTopicKbdIndex, i),
        cellsHtml: overviewTopicCells(r, {
          sparkSamples: topicSparkHistories.get(r.topic) ?? [],
          maxMsgps,
          maxDrops,
        }),
      })),
    );
  }

  function paintOverviewTapeTable(): void {
    wireOverviewTapeDelegation();
    const source: RingBuffer<TapeRow> | TapeRow[] = tapeFrozen ?? tapeBuffer;
    const newest = Array.isArray(source) ? source.slice(-48) : source.newestChronological(48);
    const tapeRows = buildOverviewTapeRows(newest, 48);
    syncTapeRowKeys(newest);
    if (overviewTapeKbdIndex >= tapeRows.length) {
      overviewTapeKbdIndex = tapeRows.length - 1;
    }
    if (tapeRows.length === 0) {
      overviewTapeBody.innerHTML = overviewEmptyRowHtml(5, "Awaiting stream frames…", true);
      return;
    }
    patchTableBody(
      overviewTapeBody,
      tapeRows.map((r, i) => ({
        key: r.rowKey,
        className: [r.op === "ERROR" ? "tape-row-error" : "", overviewTapeKbdIndex === i ? "kbd-focus" : ""]
          .filter(Boolean)
          .join(" "),
        cellsHtml: overviewTapeCells(r),
      })),
    );
  }

  function activateOverviewTopic(topic: string): void {
    selectTopic(topic);
    const row = lastOverviewTopicRows.find((r) => r.topic === topic);
    openInspector();
    if (row) {
      setInspector(topicSummaryWireMessage(row) as WireMessage);
    }
  }

  async function sendDemoBurst(count = 40): Promise<void> {
    if (!session) {
      await connect();
    }
    const topic = activeTopic || topicSelect.value || "events";
    const burstAt = Date.now();
    for (let i = 0; i < count; i++) {
      await session?.send(buildDemoPublishFrame(topic, i, burstAt));
    }
    uiFlush.schedule();
  }

  function paintTopbarTelemetry(): void {
    const rate = throughputSamples.length ? throughputSamples[throughputSamples.length - 1]! : 0;
    telRate.textContent = `${rate.toFixed(0)}`;
    const lat = lastMonitor?.latencyUs;
    telP50.textContent = formatUs(lat?.deliveryP50 ?? lat?.ingressP50);
    telP99.textContent = formatUs(lat?.deliveryP99 ?? lat?.ingressP99);
    telTopics.textContent = String(lastMonitor?.sowTopicCount ?? "—");
    telSubs.textContent = String(lastMonitor?.activeSubscribers ?? "—");
    const drops = slowDropTotal(lastMonitor);
    telDrops.textContent = String(drops);
    telDrops.classList.toggle("warn", drops > 0);
    const paths = brokerPathHealth();
  const fullyHealthy =
    wsLinkState === "connected" && paths.admin && paths.metrics;
    telHealth.textContent = fullyHealthy
      ? "OK"
      : wsLinkState === "connected" && (!paths.admin || !paths.metrics)
        ? "DEGRADED"
        : statusEl.classList.contains("reconnecting")
          ? "…"
          : "—";
    telHealth.classList.toggle("err", !fullyHealthy && wsLinkState !== "connecting");
  }

  function paintBrokerHealth(): void {
    drawSparkline(sparkBrokerThroughput, throughputSamples);
    drawSparkline(sparkBrokerLatency, latencyP99Samples, "--warn-stroke");
    const inst = lastMonitor?.counters?.instrumentation?.queues;
    const rss = lastMonitor?.counters?.gauges?.processRssBytes;
    const lines = [
      `queue_depth ${inst?.depth ?? "—"}`,
      `ingress_delay_ns ${inst?.ingressDelayNs ?? "—"}`,
      `delivery_delay_ns ${inst?.deliveryDelayNs ?? "—"}`,
      `process_rss ${rss !== undefined ? `${(rss / 2 ** 20).toFixed(1)} MiB` : "—"}`,
      `slow_drops ${slowDropTotal(lastMonitor)}`,
    ];
    brokerQueueTelemetry.textContent = lines.join("\n");
  }

  const orderTools = document.getElementById("order-tools")!;
  const orderStatus = document.getElementById("order-status")!;
  const pinButton = document.querySelector<HTMLButtonElement>("#order-pin")!;
  const compareButton = document.querySelector<HTMLButtonElement>("#order-compare")!;
  const copyDiff = document.querySelector<HTMLButtonElement>("#order-copy")!;
  const followButton = document.querySelector<HTMLButtonElement>("#order-follow")!;
  let selectedOrder: Observation | undefined;
  let pin: OrderPin | undefined;

  function clearOrder(): void {
    selectedOrder = pin = undefined;
    lastInspectorMsg = null;
    inspectorAuto.clear();
    inspectorEl.replaceChildren();
    inspectorEl.classList.remove("comparing");
    orderTools.hidden = true;
    orderStatus.textContent = "";
    inspectorCopyBtn.hidden = false;
    compareButton.disabled = copyDiff.disabled = true;
    pinButton.disabled = false;
  }

  function clearOrderContext(): void {
    clearOrder();
    displayedRows.clear();
    keyboardOrder = keyboardTape = undefined;
    tapeRowByKey.clear();
    tapeBuffer.clear();
    frozenAt = ordinal;
    tapeGap.textContent = "";
    tapeFrozen = livePaused || tapePaused ? [] : null;
    tapeBody.replaceChildren();
    overviewTapeBody.replaceChildren();
  }

  pinButton.addEventListener("click", () => {
    if (!selectedOrder) return;
    try {
      pin = new OrderPin(selectedOrder);
      for (const entry of tapeBuffer.toArray()) pin.observe(entry.raw);
      pinButton.disabled = true;
      inspectorCopyBtn.hidden = true;
      compareButton.disabled = false;
      orderStatus.textContent = `Pinned · ${selectedOrder.key} at ${selectedOrder.position}`;
      compareButton.focus();
    } catch (error) {
      orderStatus.textContent = (error as Error).message;
    }
  });

  compareButton.addEventListener("click", () => {
    const current = subscriptions?.active;
    if (!pin || !current || pin.image.sid !== current.sid || pin.image.epoch !== current.epoch ||
        pin.image.topic !== activeTopic) return;
    try {
      const diff = pin.compare(current.grid.rows.get(pin.image.key), current.position);
      inspectorEl.classList.add("comparing");
      inspectorEl.innerHTML = renderComparison(diff);
      copyDiff.disabled = false;
      orderStatus.textContent = diff.reason ?? (diff.changes.length === 1 ? "1 changed field" : `${diff.changes.length} changed fields`);
    } catch (error) {
      copyDiff.disabled = true;
      inspectorEl.replaceChildren();
      orderStatus.textContent = (error as Error).message;
    }
  });
  copyDiff.addEventListener("click", async () => {
    const diff = pin?.comparison;
    if (!diff) return;
    try {
      await navigator.clipboard.writeText(JSON.stringify(diff, null, 2));
      if (pin?.comparison === diff) orderStatus.textContent = "Diff copied";
    } catch {
      if (pin?.comparison === diff) orderStatus.textContent = "Clipboard unavailable";
    }
  });
  followButton.addEventListener("click", () => {
    const key = selectedOrder?.key;
    clearOrder();
    const row = key && subscriptions?.active?.grid.rows.get(key);
    if (row) setInspector({ op: "ROWS", ...row, offset: subscriptions?.active?.position }, false);
    else inspectorEl.textContent = "Following incoming events";
    document.getElementById("inspector-close")?.focus();
  });

  function setInspector(msg: WireMessage, immediate = true): void {
    if (pin || (!immediate && selectedOrder)) return;
    if (immediate) {
      const current = subscriptions?.active;
      selectedOrder = current && msg.sid === current.sid && msg.epoch === current.epoch
        ? observeOrder(msg, activeTopic) : undefined;
      orderTools.hidden = !selectedOrder;
      orderStatus.textContent = selectedOrder ? "Selected · automatic follow paused" : "";
    }
    lastInspectorMsg = msg;
    if (immediate) {
      inspectorAuto.renderExplicit(msg);
    } else {
      inspectorAuto.noteAuto(msg);
    }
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
    tradeEventsRevision += 1;
    if (tradeEvents.length > 5_000) {
      tradeEvents.splice(0, tradeEvents.length - 4_000);
    }
  }

  function handleMessage(msg: WireMessage): void {
    pin?.observe(msg);
    const op = String(msg.op);
    const boundary =
      op === "SNAPSHOT_BEGIN" || op === "SNAPSHOT_END" || op === "REPLAY_BEGIN";
    if (op !== "SNAPSHOT_END") workerBridge.enqueue(msg, boundary);
    if (op === "SNAPSHOT_END") {
      sowGridCellCache.clear();
    } else if (msg.key && (op === "UPSERT" || op === "REMOVE" || op === "DELTA")) {
      sowGridCellCache.delete(String(msg.key));
    }
    ingestTradeFromMessage(msg);
    lastMsgCount += 1;
    const msgTopic = String((msg as { topic?: string }).topic ?? activeTopic);
    topicMsgCounts.set(msgTopic, (topicMsgCounts.get(msgTopic) ?? 0) + 1);
    if (msgTopic === activeTopic) {
      totalMsgsOnActiveTopic += 1;
    }

    tapeBuffer.push({
      ordinal: ++ordinal,
      t: Date.now(),
      op,
      topic: msgTopic,
      key: String(msg.key ?? "").trim(),
      summary: summarizeWireMessage(msg),
      raw: msg,
    });
    if (livePaused) return;

    if (["UPSERT", "REMOVE", "ROWS", "PROGRESS", "PUBLISH", "DELTA", "OOF"].includes(op)) {
      setInspector(msg, false);
    }

    uiFlush.schedule();
  }

  function paintKpis(): void {
    if (!lastMetrics) {
      return;
    }
    const m = lastMetrics;
    const committed = Number(m.committed ?? 0);
    const transmitted = Number(m.transmitted ?? 0);
    const keys = sow.rows.size;
    const subs = lastMonitor?.activeSubscribers ?? 1;
    const qDepth = Number(
      (m.instrumentation as { queues?: { depth?: number } })?.queues?.depth ?? 0,
    );
    const rssBytes =
      (m.gauges as { processRssBytes?: number } | undefined)?.processRssBytes ??
      lastMonitor?.counters?.gauges?.processRssBytes ??
      0;
    const rss = rssBytes > 0 ? `${(rssBytes / 2 ** 20).toFixed(0)} MB` : "—";
    const rate = throughputSamples.length
      ? throughputSamples[throughputSamples.length - 1]
      : 0;
    const lat = lastMonitor?.latencyUs;
    const p50 = formatUs(lat?.deliveryP50 ?? lat?.ingressP50);
    const p99 = formatUs(lat?.deliveryP99 ?? lat?.ingressP99);
    const delta = committed - transmitted;
    const drops = slowDropTotal(lastMonitor);
    kpiStrip.innerHTML = [
      kpi("Throughput", `${rate.toFixed(0)} msg/s`, "kpi-accent"),
      kpi("p50 latency", p50, ""),
      kpi("p99 latency", p99, ""),
      kpi("SOW keys", String(keys), ""),
      kpi("Subscribers", String(subs), ""),
      kpi("Queue depth", String(qDepth), qDepth > 100 ? "kpi-warn" : ""),
      kpi("Commit Δ", String(delta), delta > 0 ? "kpi-warn" : ""),
      kpi("Slow drops", String(drops), drops > 0 ? "kpi-warn" : ""),
    ].join("");
  }

  function kpi(label: string, value: string, extraClass: string): string {
    const cls = extraClass ? `kpi ${extraClass}` : "kpi";
    return `<div class="${cls}"><div class="kpi-label">${escapeHtml(
      label,
    )}</div><div class="kpi-value">${escapeHtml(value)}</div></div>`;
  }

  function paintAnalytics(): void {
    if (analyticsCache?.revision === tradeEventsRevision) {
      analyticsSummary.textContent = analyticsCache.text;
      return;
    }
    const statsBySymbol = allWindowStats(tradeEvents, 3600);
    const lines: string[] = [];
    for (const [sym, stats] of statsBySymbol) {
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
    const text = lines.join("\n");
    analyticsCache = { revision: tradeEventsRevision, text };
    analyticsSummary.textContent = text;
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
    lastMetricDisplayRows = rows;
    patchTableBody(
      metricsTableBody,
      rows.map((r) => ({
        key: r.name,
        cellsHtml: [
          escapeHtml(r.name),
          `<span class="num">${escapeHtml(r.value)}</span>`,
          escapeHtml(r.unit),
          `<span class="meta-chip metric-cat">${escapeHtml(r.category)}</span>`,
        ],
      })),
    );
    metricsRawJson.textContent = metricsText;
  }

  function paintQueueTable(body: Record<string, unknown>): void {
    lastQueueSnapshot = body;
    const rows = queueMonitorRows(body);
    lastQueueRows = rows;
    const dlq = body.dlqLen;
    if (queueDlqKpi) {
      queueDlqKpi.textContent = dlq !== undefined ? String(dlq) : "—";
      queueDlqKpi.classList.toggle("kpi-warn", Number(dlq) > 0);
    }
    if (!queueTableBody) {
      return;
    }
    patchTableBody(
      queueTableBody,
      rows.map((r) => ({
        key: r.key,
        cellsHtml: [
          escapeHtml(r.name),
          `<span class="num">${escapeHtml(r.depth)}</span>`,
          `<span class="num">${escapeHtml(r.inflight)}</span>`,
          `<span class="num">${escapeHtml(r.leased)}</span>`,
          `<span class="status-pill status-pill--${r.state === "healthy" || r.state === "idle" ? "healthy" : "degraded"}">${escapeHtml(r.state)}</span>`,
        ],
      })),
    );
  }

  // Polls share a cancellation signal. An abort during an endpoint change is
  // expected and carries no information about the health of the new endpoint.
  function adminFetchInit(): RequestInit {
    return adminFetchAbort ? { signal: adminFetchAbort.signal } : {};
  }

  async function refreshMonitor(): Promise<void> {
    try {
      const res = await fetch(adminUrl("/admin/v1/monitor"), adminFetchInit());
      const body = (await readJsonResponse(res)) as Record<string, unknown>;
      adminPathOk = true;
      lastAdminOkAt = Date.now();
      lastMonitor = parseMonitorSnapshot(body);
      const p99 = lastMonitor.latencyUs?.deliveryP99 ?? 0;
      const p50 = lastMonitor.latencyUs?.deliveryP50 ?? lastMonitor.latencyUs?.ingressP50 ?? 0;
      latencyP99Samples.push(p99);
      latencyP50Samples.push(p50);
      if (latencyP99Samples.length > 80) {
        latencyP99Samples.shift();
      }
      if (latencyP50Samples.length > 80) {
        latencyP50Samples.shift();
      }
      uiFlush.schedule();
    } catch (e) {
      if ((e as Error).name !== "AbortError") {
        adminPathOk = false;
      }
    }
  }

  async function refreshAdminStats(): Promise<void> {
    try {
      const res = await fetch(adminUrl("/admin/v1/stats"), adminFetchInit());
      const body = (await readJsonResponse(res)) as Record<string, unknown>;
      adminPathOk = true;
      lastAdminOkAt = Date.now();
      paintSubscribersTable(subscriberRowsFromAdminStats(body));
    } catch (e) {
      if ((e as Error).name === "AbortError") {
        return;
      }
      adminPathOk = false;
      subscribersTableBody.innerHTML =
        '<tr><td colspan="7" class="empty-state">Subscribers unavailable — check admin listener</td></tr>';
    }
  }

  async function refreshMetrics(): Promise<void> {
    try {
      const res = await fetch(brokerConfig.metricsUrl, adminFetchInit());
      lastMetrics = (await readJsonResponse(res)) as Record<string, unknown>;
      metricsPathOk = true;
      lastMetricsOkAt = Date.now();
      metricsText = JSON.stringify(lastMetrics, null, 2);
      paintMetricsTable();
      uiFlush.schedule();
    } catch (e) {
      if ((e as Error).name === "AbortError") {
        return;
      }
      metricsPathOk = false;
      lastMetrics = null;
      metricsTableBody.innerHTML =
        '<tr><td colspan="4">metrics unavailable (check broker / CORS / proxy)</td></tr>';
      metricsRawJson.textContent = "";
      statusEl.classList.add("warn");
      paintClusterTopology();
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
      const init = adminFetchInit();
      const [policyR, queuesR, diagR, clusterR] = await Promise.allSettled([
        fetch(adminUrl("/admin/v1/policy"), init).then((r) => readJsonResponse(r)),
        fetch(adminUrl("/admin/v1/queues"), init).then((r) => readJsonResponse(r)),
        fetch(adminUrl("/admin/v1/diagnostics"), init).then((r) => readJsonResponse(r)),
        fetch(adminUrl("/admin/v1/cluster"), init).then((r) => readJsonResponse(r)),
      ]);
      if (
        policyR.status === "rejected" &&
        queuesR.status === "rejected" &&
        diagR.status === "rejected" &&
        clusterR.status === "rejected"
      ) {
        throw policyR.reason;
      }
      if (policyR.status === "fulfilled") {
        adminPathOk = true;
        lastAdminOkAt = Date.now();
        const policy = policyR.value;
        policyEl.textContent = JSON.stringify(
          { policy, audit_hint: "GET /admin/v1/audit" },
          null,
          2,
        );
        envPill.textContent = String((policy as Record<string, unknown>).profile ?? "dev").replace(
          /.*::/,
          "",
        );
      }
      if (queuesR.status === "fulfilled") {
        paintQueueTable(queuesR.value as Record<string, unknown>);
      }
      if (diagR.status === "fulfilled") {
        diagnosticsEl.textContent = JSON.stringify(diagR.value, null, 2);
      }
      if (clusterR.status === "fulfilled") {
        clusterPollOk = true;
        lastClusterRaw = clusterR.value as Record<string, unknown>;
      } else {
        clusterPollOk = false;
      }
      paintClusterTopology();
    } catch (e) {
      if ((e as Error).name === "AbortError") {
        return;
      }
      adminPathOk = false;
      clusterPollOk = false;
      policyEl.textContent = "admin unavailable — start volts-broker admin listener";
      paintClusterTopology();
    }
  }

  function paintPassiveViewsStatus(body: Record<string, unknown>): void {
    const maintenance = String(body.maintenance ?? "unknown");
    const joinedRows = body.joinedRows;
    const stale = body.joinStale === true;
    viewsLineageDelayed = stale || maintenance === "building";
    const summary = {
      passive: true,
      maintenance,
      generation: body.generation,
      committedOffset: body.committedOffset,
      joinedRows,
      joinFeedLag: body.joinFeedLag,
      joinStale: body.joinStale,
      joinLineage: body.joinLineage ?? null,
      delayed: viewsLineageDelayed,
    };
    joinLineageEl.textContent = JSON.stringify(summary, null, 2);
  }

  async function refreshViewsStatus(): Promise<void> {
    if (shouldPollLiveViews()) {
      return;
    }
    try {
      const res = await fetch(
        adminUrl(`/admin/v1/views/status?topic=${encodeURIComponent(activeTopic)}`),
        adminFetchInit(),
      );
      const body = (await readJsonResponse(res)) as Record<string, unknown>;
      adminPathOk = true;
      lastAdminOkAt = Date.now();
      const gen = String(body.generation ?? "");
      if (gen) {
        viewsTopicGeneration = gen;
      }
      paintPassiveViewsStatus(body);
    } catch (e) {
      if ((e as Error).name === "AbortError") {
        return;
      }
      adminPathOk = false;
      joinLineageEl.textContent = "views status unavailable";
    }
  }

  async function refreshViews(): Promise<void> {
    if (!shouldPollLiveViews()) {
      return;
    }
    const topic = activeTopic;
    const statusRes = await fetch(
      adminUrl(`/admin/v1/views/status?topic=${encodeURIComponent(topic)}`),
      adminFetchInit(),
    ).catch(() => null);
    let generation = viewsTopicGeneration;
    if (statusRes?.ok) {
      const statusBody = (await readJsonResponse(statusRes)) as Record<string, unknown>;
      generation = String(statusBody.generation ?? generation);
      viewsTopicGeneration = generation;
    }
    if (
      viewsFetchInflight &&
      viewsFetchInflight.topic === topic &&
      viewsFetchInflight.generation === generation
    ) {
      return;
    }
    viewsAbort?.abort();
    viewsAbort = new AbortController();
    const signal = viewsAbort.signal;
    viewsFetchInflight = { topic, generation };
    try {
      const res = await fetch(
        adminUrl(
          `/admin/v1/views?topic=${encodeURIComponent(topic)}&joinedLimit=${JOINED_UI_LIMIT}`,
        ),
        { ...adminFetchInit(), signal },
      );
      const body = (await readJsonResponse(res)) as Record<string, unknown>;
      if (topic !== activeTopic) {
        return;
      }
      const responseGen = String(body.generation ?? generation);
      if (responseGen !== viewsTopicGeneration && viewsTopicGeneration) {
        viewsLineageDelayed = true;
      }
      adminPathOk = true;
      lastAdminOkAt = Date.now();
      const lineage = {
        ...(body.joinLineage as Record<string, unknown>),
        delayed: viewsLineageDelayed,
        joinedRows: body.joinedRows,
        joinedLimit: body.joinedLimit ?? JOINED_UI_LIMIT,
      };
      joinLineageEl.textContent = JSON.stringify(lineage, null, 2);
      const grouped = (body.grouped ?? []) as Record<string, unknown>[];
      patchTableBody(
        joinsGroupedBody,
        grouped.map((g, i) => ({
          key: `${String(g.desk ?? "")}:${String(g.currency ?? "")}:${i}`,
          cellsHtml: [
            esc(g.desk),
            esc(g.currency),
            `<span class="num">${esc(g.count)}</span>`,
            `<span class="num">${esc(g.sumQty)}</span>`,
            `<span class="num">${esc(g.minQty)}</span>`,
            `<span class="num">${esc(g.maxQty)}</span>`,
            `<span class="num">${esc(g.avgQty)}</span>`,
          ],
        })),
      );
      const joined = (body.joined ?? []) as Record<string, unknown>[];
      patchTableBody(
        joinedRowsBody,
        joined.map((j, i) => ({
          key: String(j.orderKey ?? i),
          cellsHtml: [
            esc(j.orderKey),
            esc(j.desk),
            esc(j.securitySymbol ?? j.instrumentId),
            cellOrDash(j.quantity),
            cellOrDash(j.securityPrice ?? j.sec_price),
          ],
        })),
      );
      viewsLineageDelayed = false;
    } catch (e) {
      if ((e as Error).name === "AbortError") {
        return;
      }
      adminPathOk = false;
      joinLineageEl.textContent = "views unavailable";
    } finally {
      if (viewsFetchInflight?.topic === topic && viewsFetchInflight.generation === generation) {
        viewsFetchInflight = null;
      }
    }
  }

  async function loadTopics(): Promise<void> {
    try {
      const res = await fetch(adminUrl("/admin/v1/topics"), adminFetchInit());
      const body = (await readJsonResponse(res)) as Record<string, unknown>;
      adminPathOk = true;
      lastAdminOkAt = Date.now();
      const topics = (body.topics ?? ["events"]) as string[];
      topicSelect.innerHTML = topics
        .map((t) => `<option value="${escapeHtml(t)}">${escapeHtml(t)}</option>`)
        .join("");
      const preferred = topics.includes("td.orders")
        ? "td.orders"
        : (typeof body.default === "string" && body.default) || topics[0] || "events";
      activeTopic = preferred;
      topicSelect.value = activeTopic;
      if (sqlInput.value === sqlInput.defaultValue) {
        sqlInput.value = sqlInput.defaultValue.replace("FROM events", () => `FROM ${activeTopic}`);
      }
    } catch (e) {
      if ((e as Error).name === "AbortError") {
        return;
      }
      adminPathOk = false;
      topicSelect.innerHTML = `<option value="events">events</option>`;
      activeTopic = "events";
    }
  }

  function updateSqlEditorStatus(): void {
    const lines = sqlInput.value.split("\n").length;
    sqlRowCountEl.textContent = `rows ${lines}`;
    if (lastSqlElapsedMs !== null) {
      sqlElapsedEl.textContent = `elapsed ${lastSqlElapsedMs.toFixed(2)} ms`;
    }
  }

  function wireSqlPresets(): void {
    if (!sqlPresetChips.dataset.wired) {
      sqlPresetChips.dataset.wired = "1";
      sqlPresetChips.innerHTML = SQL_PRESETS.map(
        (p) =>
          `<button type="button" class="chip sql-preset" data-preset-id="${escapeHtml(p.id)}">${escapeHtml(p.label)}</button>`,
      ).join("");
      sqlPresetChips.addEventListener("click", (ev) => {
        const btn = (ev.target as HTMLElement).closest<HTMLButtonElement>(".sql-preset");
        if (!btn) {
          return;
        }
        const preset = SQL_PRESETS.find((p) => p.id === btn.dataset.presetId);
        if (!preset) {
          return;
        }
        sqlInput.value = preset.sql.replace("FROM events", () => `FROM ${activeTopic}`);
        sqlPresetChips.querySelectorAll(".sql-preset").forEach((chip) => {
          chip.classList.toggle("active", chip === btn);
        });
        updateSqlEditorStatus();
        void runSql(false);
      });
    }
    updateSqlEditorStatus();
  }

  // A new run supersedes the old one. Abort can race with reading the body,
  // so check the signal after parsing and let only the current request release
  // the Cancel button in finally.
  function updateSqlPageControls(rowCount: number): void {
    const pages = sqlPageCount(rowCount);
    if (sqlPageStatus) {
      sqlPageStatus.textContent = formatSqlPageLabel(sqlResultPage, rowCount);
    }
    if (sqlPagePrev) {
      sqlPagePrev.disabled = rowCount === 0 || sqlResultPage <= 0;
    }
    if (sqlPageNext) {
      sqlPageNext.disabled = rowCount === 0 || sqlResultPage >= pages - 1;
    }
  }

  async function runSql(explain: boolean): Promise<void> {
    sqlAbort?.abort();
    sqlResultGeneration += 1;
    const resultGeneration = sqlResultGeneration;
    const request = new AbortController();
    sqlAbort = request;
    sqlCancelBtn.disabled = false;
    const sql = sqlInput.value.trim();
    const started = performance.now();
    try {
      const res = await fetch(adminUrl("/admin/v1/sql"), {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ sql, explain, topic: activeTopic }),
        signal: request.signal,
      });
      const body = (await readJsonResponse(res)) as Record<string, unknown>;
      if (request.signal.aborted) return;
      if (body.error) {
        sqlOutEl.textContent = String(body.error);
        sqlPlanEl.textContent = "";
        sqlPlanEl.classList.add("hidden");
        sqlPlanEl.hidden = true;
        lastSqlElapsedMs = performance.now() - started;
        sqlElapsedEl.textContent = `elapsed ${lastSqlElapsedMs.toFixed(2)} ms`;
        return;
      }
      lastSqlElapsedMs =
        body.timingMs !== undefined ? Number(body.timingMs) : performance.now() - started;
      lastSqlRows = (body.rows ?? []) as Record<string, unknown>[];
      const rowCount = Number(body.rowCount ?? lastSqlRows.length);
      sqlResultPage = 0;
      sqlElapsedEl.textContent = `elapsed ${lastSqlElapsedMs.toFixed(2)} ms`;
      sqlRowCountEl.textContent = `rows ${rowCount}`;
      if (explain && body.plan) {
        sqlPlanEl.textContent = JSON.stringify(body.plan ?? {}, null, 2);
        sqlPlanEl.classList.remove("hidden");
        sqlPlanEl.hidden = false;
      } else {
        sqlPlanEl.textContent = "";
        sqlPlanEl.classList.add("hidden");
        sqlPlanEl.hidden = true;
      }
      if (resultGeneration === sqlResultGeneration) {
        renderSqlResults(lastSqlRows, resultGeneration);
      }
      sqlOutEl.textContent = explain ? "EXPLAIN" : "OK";
      const pill = document.createElement("button");
      pill.type = "button";
      pill.className = "history-pill";
      pill.setAttribute("role", "listitem");
      const label = sql.length > 88 ? `${sql.slice(0, 85)}…` : sql;
      pill.textContent = label.replaceAll(/\s+/g, " ").trim();
      pill.title = sql;
      pill.addEventListener("click", () => {
        sqlInput.value = sql;
        void runSql(false);
      });
      sqlHistory.prepend(pill);
      while (sqlHistory.children.length > 12) {
        sqlHistory.lastChild?.remove();
      }
    } catch (e) {
      if (!request.signal.aborted && (e as Error).name !== "AbortError") {
        sqlOutEl.textContent = String(e);
      }
    } finally {
      if (sqlAbort === request) {
        sqlAbort = null;
        sqlCancelBtn.disabled = true;
      }
    }
  }

  function renderSqlResults(rows: Record<string, unknown>[], generation = sqlResultGeneration): void {
    if (generation !== sqlResultGeneration) {
      return;
    }
    if (!rows.length) {
      sqlHead.innerHTML = "";
      sqlResultBody.innerHTML = "";
      updateSqlPageControls(0);
      return;
    }
    const cols = Object.keys(rows[0]);
    const { start, slice } = sqlPageSlice(rows, sqlResultPage);
    sqlHead.innerHTML = cols.map((c) => `<th scope="col">${escapeHtml(c)}</th>`).join("");
    sqlResultBody.innerHTML = slice
      .map((r, rowIdx) => {
        const absIdx = start + rowIdx;
        return `<tr data-key="${absIdx}" tabindex="0">${cols
          .map((c) => `<td>${escapeHtml(String(r[c] ?? ""))}</td>`)
          .join("")}</tr>`;
      })
      .join("");
    updateSqlPageControls(rows.length);
  }

  function scheduleReconnect(): void {
    if (reconnectTimer) {
      return;
    }
    const delay = Math.min(30_000, 1000 * 2 ** reconnectAttempt);
    reconnectAttempt += 1;
    statusEl.textContent = `Offline · ↻ ${Math.round(delay / 1000)}s`;
    statusEl.classList.add("reconnecting");
    reconnectTimer = setTimeout(() => {
      reconnectTimer = null;
      void connect();
    }, delay);
  }

  async function connect(): Promise<void> {
    if (reconnectTimer) {
      clearTimeout(reconnectTimer);
      reconnectTimer = null;
    }
    const previous = session;
    const current = new VoltsSession({
      url: wsUrl,
      hello: {
        rid: "ui-1",
        client: "console-r6",
        capabilities: ["snapshot", "progress", "resume"],
      },
    });
    // Assign the replacement before calling close. The old session may still
    // finish opening, deliver queued frames or fire a late close. All three
    // paths check ownership before touching the display or scheduling a retry.
    clearOrderContext();
    subscriptions?.dispose();
    subscriptions = undefined;
    showSubscription("Connecting…");
    workerBridge.reset();
    session = current;
    previous?.close();
    wsLinkState = "connecting";
    statusEl.textContent = "connecting…";
    statusEl.classList.remove("ok", "warn", "err", "reconnecting");
    paintClusterTopology();
    syncPanelLiveBadges();
    connectStarted = performance.now();
    try {
      await current.open();
      if (session !== current) return;
      reconnectAttempt = 0;
      brokerSessionStarted = Date.now();
      wsLinkState = "connected";
      totalMsgsOnActiveTopic = 0;
      latencyMs = Math.round(performance.now() - connectStarted);
      statusEl.textContent = `connected · ${latencyMs}ms`;
      statusEl.classList.add("ok");
      paintClusterTopology();
      // Register the reader before SUBSCRIBE so an immediate snapshot can
      // deliver its opening boundary as soon as the request reaches the broker.
      const owner = subscriptions = new GridSubscriptions(current, activeTopic, (message) => {
        const active = owner.active;
        if (!active) {
          if (pin || selectedOrder) clearOrder();
          statusEl.textContent = "Connected · stale";
          statusEl.classList.remove("ok");
        }
        if (active && active.grid !== sow) {
          statusEl.textContent = "Connected";
          statusEl.classList.add("ok");
          clearOrderContext();
          sow = active.grid;
          if (draftScope.where === active.where) acceptedScope = draftScope;
          acceptedFilter = active.where;
          selectedSowKey = "";
          sowGridCellCache.clear();
          workerBridge.reset();
          const { sid, epoch } = active;
          workerBridge.enqueue({ op: "SNAPSHOT_BEGIN", sid, epoch, cut: sow.snapshotCut() }, true);
          const rows = Array.from(sow.rows.values());
          for (let i = 0; i < rows.length; i += 256) {
            workerBridge.enqueue({ op: "ROWS", sid, epoch, rows: rows.slice(i, i + 256) });
          }
          workerBridge.enqueue({ op: "SNAPSHOT_END", sid, epoch }, true);
          if (!livePaused) paintGrid();
        }
        showSubscription(message);
        syncPanelLiveBadges();
        uiFlush.schedule();
      });
      current.onData((msg: WireMessage) => {
        if (session !== current) return;
        try {
          const wasActive = owner.active;
          const candidate = owner.pending;
          const forward = owner.receive(msg);
          const code = String(msg.code ?? msg.reason ?? "");
          const denied = (msg.op === "ERROR" || msg.op === "END") &&
            /DENIED|AUTH_|FORBIDDEN|PERMISSION|NOT_ENTITLED|POLICY_CHANGED/.test(code);
          const refusedPreview = candidate?.preview &&
            (msg.sid === candidate.sid || msg.rid === candidate.sid);
          if (denied && (!refusedPreview || /AUTH_|POLICY_CHANGED/.test(code))) {
            owner.dispose();
            clearOrderContext();
            sow = new SnapshotEpoch();
            sowGridCellCache.clear();
            gridBody.replaceChildren();
            workerBridge.reset();
            tradeEvents.length = 0;
            tradeEventsRevision++;
            analyticsSummary.textContent = "";
            showSubscription("Access lost · " + code);
            syncPanelLiveBadges();
            current.close();
            return;
          }
          if (wasActive && !owner.active) clearOrderContext();
          if (forward) handleMessage(msg);
        } catch {
          subscriptionNotice.textContent = "Could not process delivery · reconnecting";
          current.close();
        }
      });
      onSessionClose(current, () => {
        if (session !== current) return;
        clearOrderContext();
        owner.dispose();
        if (!subscriptionNotice.textContent?.startsWith("Access lost")) showSubscription("Disconnected · preview cleared");
        wsLinkState = "disconnected";
        syncPanelLiveBadges();
        statusEl.textContent = "disconnected";
        statusEl.classList.remove("ok");
        statusEl.classList.add("warn");
        paintClusterTopology();
        uiFlush.schedule();
        scheduleReconnect();
      });
      owner.request(acceptedFilter);
    } catch (error) {
      if (session !== current) return;
      if (error instanceof VoltsError) {
        subscriptionNotice.textContent = "Broker error · " + String(error.frame.code ?? error.frame.op);
      }
      wsLinkState = "error";
      statusEl.textContent = "connect failed";
      statusEl.classList.add("err");
      paintClusterTopology();
      uiFlush.schedule();
      scheduleReconnect();
    }
  }

  function showSubscription(message: string): void {
    schemaContext(subscriptions?.active ? wsUrl : "", activeTopic);
    updateWatch(subscriptions?.active ? wsUrl : "", activeTopic, acceptedFilter);
    const candidate = subscriptions?.pending;
    const ready = !!candidate?.preview && candidate.grid.isComplete();
    applyButton.disabled = !ready || livePaused;
    cancelButton.disabled = !candidate?.preview;
    refreshButton.hidden = !subscriptions?.canRefresh || !subscriptions.active;
    acceptedLabel.textContent = `${subscriptions?.active ? "Live" : "Last filter"} · ${acceptedFilter || "All rows"}`;
    subscriptionNotice.classList.toggle("ready", ready);
    subscriptionNotice.textContent = message || "Edit the expression and preview its effect before applying.";
  }

  function previewFilter(): void {
    if (!subscriptions || !session?.connected) {
      showSubscription("Disconnected · wait for reconnect");
      return;
    }
    try {
      draftScope = scope(filterInput.value, symbols.value);
      subscriptions.request(draftScope.where, true);
    } catch (error) {
      cancelPreview();
      showSubscription((error as Error).message);
    }
  }

  function cancelPreview(): void {
    if (!subscriptions?.pending?.preview && !subscriptions?.canRefresh) return;
    subscriptions.canRefresh = false;
    subscriptions.cancel();
    showSubscription("Preview cancelled");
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
    const url = URL.createObjectURL(blob);
    a.href = url;
    a.download = `volts-query.${fmt}`;
    a.click();
    URL.revokeObjectURL(url);
  }

  document.addEventListener("keydown", (ev) => {
    const target = ev.target as HTMLElement;
    const typing =
      target.tagName === "INPUT" ||
      target.tagName === "TEXTAREA" ||
      target.tagName === "SELECT" ||
      target.isContentEditable;
    if ((ev.metaKey || ev.ctrlKey) && ev.key.toLowerCase() === "k") {
      ev.preventDefault();
      document.getElementById("cmd-palette-open")?.click();
    }
    if (ev.key === "Escape") {
      closeCommandPalette();
      closeInspector();
      if (streamFilterInput && document.activeElement === streamFilterInput) {
        streamFilterInput.value = "";
        uiFlush.schedule();
      }
      if (metricsFilter && document.activeElement === metricsFilter) {
        metricsFilter.value = "";
        paintMetricsTable();
      }
    }
    if (!typing && ev.key === "/") {
      ev.preventDefault();
      streamFilterInput?.focus();
    }
    if (!typing && ev.key === " ") {
      ev.preventDefault();
      toggleLivePause();
    }
    if (!typing && ev.key.toLowerCase() === "t") {
      themeToggleBtn?.click();
    }
  });

  setThemeMode(themeMode);
  updateThemeToggleUi();
  closeInspector();
  wireEndpoints();
  wireConnections(location.search);
  wireNavigation();
  const viewsPinInput = document.getElementById("views-pin-refresh") as HTMLInputElement | null;
  if (viewsPinInput) {
    viewsPinInput.checked = viewsPinRefresh;
    viewsPinInput.addEventListener("change", () => {
      viewsPinRefresh = viewsPinInput.checked;
      localStorage.setItem(VIEWS_PIN_KEY, viewsPinRefresh ? "1" : "0");
      if (viewsPinRefresh) {
        void refreshViews();
      } else if (!joinsPanelVisible()) {
        void refreshViewsStatus();
      }
    });
  }
  wireCommandPalette();
  wireMetricCategoryChips();

  // Both pause controls share the first frozen tape. Release it only when
  // both controls have resumed, regardless of the order of the clicks.
  function toggleLivePause(): void {
    livePaused = !livePaused;
    applyButton.disabled = livePaused || !subscriptions?.pending?.grid.isComplete();
    applyButton.title = livePaused ? "Resume to apply" : "";
    applyPauseToggleButton(livePauseToggle, livePaused);
    if (livePaused) {
      freezeTape();
    } else {
      releaseTape();
      uiFlush.flushNow();
      if (lastInspectorMsg) {
        inspectorAuto.renderIfVisible(lastInspectorMsg);
      }
    }
    syncPanelLiveBadges();
  }

  applyPauseToggleButton(livePauseToggle, livePaused);
  livePauseToggle.addEventListener("click", () => toggleLivePause());

  // The saved preset selects a WebSocket only. Admin and metrics keep their
  // configured HTTP routes, which may be served through the local proxy.
  function wireEndpoints(): void {
    const presets: { id: string; label: string; url: string }[] = [
      { id: "origin", label: "Same-origin proxy", url: brokerConfig.wsUrl },
      {
        id: "local",
        label: "127.0.0.1:9000",
        url: "ws://127.0.0.1:9000/v1/ws",
      },
    ];
    const saved = localStorage.getItem(WS_ACTIVE_KEY);
    if (saved) {
      wsUrl = saved;
    }
    endpointSelect.innerHTML = presets
      .map(
        (p) =>
          `<option value="${escapeHtml(p.url)}">${escapeHtml(p.label)}</option>`,
      )
      .join("");
    if (Array.from(endpointSelect.options).some((o) => o.value === wsUrl)) {
      endpointSelect.value = wsUrl;
    } else {
      const custom = document.createElement("option");
      custom.value = wsUrl;
      custom.textContent = "Custom";
      endpointSelect.appendChild(custom);
      endpointSelect.value = wsUrl;
    }
    endpointSelect.addEventListener("change", () => {
      wsUrl = endpointSelect.value;
      localStorage.setItem(WS_ACTIVE_KEY, wsUrl);
      resetBrokerState();
      void connect();
      void refreshMetrics();
      void refreshMonitor();
      void refreshAdminStats();
      void refreshAdminPanels();
      if (shouldPollLiveViews()) {
        void refreshViews();
      } else {
        void refreshViewsStatus();
      }
    });
    localStorage.setItem(WS_PRESETS_KEY, JSON.stringify(presets));
  }

  document.querySelectorAll<HTMLTableCellElement>("#topics-table th[data-sort]").forEach((th) => {
    th.addEventListener("click", () => {
      const key = th.getAttribute("data-sort") as typeof topicSortKey;
      if (topicSortKey === key) {
        topicSortDir = topicSortDir === "asc" ? "desc" : "asc";
      } else {
        topicSortKey = key;
        topicSortDir = "desc";
      }
      paintTopicsTable();
    });
  });

  if (!topicsTableBody.dataset.wiredInspect) {
    topicsTableBody.dataset.wiredInspect = "1";
    topicsTableBody.addEventListener("click", (ev) => {
      const tr = (ev.target as HTMLElement).closest("tr");
      if (!tr?.dataset.key) {
        return;
      }
      const topic = tr.dataset.key;
      selectTopic(topic);
      const row = mergeOverviewTopics(lastMonitor?.sowTopics ?? [], topicMsgCounts, topicDrops).find(
        (r) => r.topic === topic,
      );
      openInspector();
      if (row) {
        setInspector(topicSummaryWireMessage(row) as WireMessage);
      }
      paintTopicsTable();
    });
  }

  tapePauseBtn.addEventListener("click", () => {
    tapePaused = true;
    freezeTape();
    tapePauseBtn.disabled = true;
    tapeResumeBtn.disabled = false;
    syncPanelLiveBadges();
  });
  tapeResumeBtn.addEventListener("click", () => {
    tapePaused = false;
    releaseTape();
    tapePauseBtn.disabled = false;
    tapeResumeBtn.disabled = true;
    paintTape();
    syncPanelLiveBadges();
  });

  reconnectBtn.addEventListener("click", () => void connect());
  previewButton.addEventListener("click", previewFilter);
  filterInput.addEventListener("input", cancelPreview);
  symbols.addEventListener("input", cancelPreview);
  applyButton.addEventListener("click", () => {
    if (!livePaused && subscriptions?.apply()) previewButton.focus();
  });
  cancelButton.addEventListener("click", () => {
    cancelPreview();
    filterInput.value = acceptedScope.base;
    symbols.value = acceptedScope.symbols;
    previewButton.focus();
  });
  refreshButton.addEventListener("click", () => subscriptions?.refresh(draftScope.where));
  document.querySelectorAll(".chip").forEach((chip) => {
    chip.addEventListener("click", () => {
      const f = chip.getAttribute("data-filter");
      if (f) {
        filterInput.value = f;
        previewFilter();
      }
    });
  });
  function selectTopic(topic: string): void {
    if (topic === activeTopic) return;
    topicSelect.value = topic;
    topicSelect.dispatchEvent(new Event("change"));
  }

  topicSelect.addEventListener("change", () => {
    activeTopic = topicSelect.value;
    totalMsgsOnActiveTopic = 0;
    sow = new SnapshotEpoch();
    sowGridCellCache.clear();
    paintGrid();
    void connect();
    viewsTopicGeneration = "";
    viewsFetchInflight = null;
    viewsAbort?.abort();
    viewsAbort = null;
    if (shouldPollLiveViews()) {
      void refreshViews();
    } else {
      void refreshViewsStatus();
    }
  });

  const schemaContext = wireSchemaPanel();
  wireRecipes();
  wireSqlPresets();
  sqlInput.addEventListener("input", () => updateSqlEditorStatus());
  sqlInput.addEventListener("keydown", (ev) => {
    if ((ev.metaKey || ev.ctrlKey) && ev.key === "Enter") {
      ev.preventDefault();
      void runSql(false);
    }
  });
  sqlRunBtn.addEventListener("click", () => void runSql(false));
  sqlExplainBtn.addEventListener("click", () => void runSql(true));
  sqlCancelBtn.addEventListener("click", () => sqlAbort?.abort());
  sowGridSearch?.addEventListener("input", () => paintGrid());
  document.getElementById("sql-export-csv")?.addEventListener("click", () => exportSql("csv"));
  document.getElementById("sql-export-json")?.addEventListener("click", () => exportSql("json"));
  sqlPagePrev?.addEventListener("click", () => {
    if (sqlResultPage > 0) {
      sqlResultPage -= 1;
      renderSqlResults(lastSqlRows);
    }
  });
  sqlPageNext?.addEventListener("click", () => {
    if (sqlResultPage < sqlPageCount(lastSqlRows.length) - 1) {
      sqlResultPage += 1;
      renderSqlResults(lastSqlRows);
    }
  });
  metricsFilter.addEventListener("input", () => {
    paintMetricsTable();
  });
  streamFilterInput?.addEventListener("input", () => uiFlush.schedule());
  const inspectorCopyBtn = document.getElementById("inspector-copy-json") as HTMLButtonElement;
  inspectorCopyBtn?.addEventListener("click", async () => {
    if (!lastInspectorMsg || pin) {
      return;
    }
    const text = JSON.stringify(lastInspectorMsg, null, 2);
    await navigator.clipboard.writeText(text);
    const prev = inspectorCopyBtn.textContent;
    inspectorCopyBtn.textContent = "Copied";
    inspectorCopyBtn.disabled = true;
    setTimeout(() => {
      inspectorCopyBtn.textContent = prev ?? "Copy JSON";
      inspectorCopyBtn.disabled = false;
    }, 1200);
  });

  function wireKbdTbody(
    tbody: HTMLTableSectionElement,
    getKeys: () => string[],
    getIndex: () => number,
    setIndex: (n: number) => void,
    onEnter: (key: string, ev: KeyboardEvent) => void,
    onClickRow: (key: string, rowIndex: number) => void,
  ): void {
    if (tbody.dataset.wired === "1") {
      return;
    }
    tbody.dataset.wired = "1";
    tbody.addEventListener("click", (ev) => {
      const tr = (ev.target as HTMLElement).closest("tr");
      if (!tr?.dataset.key) {
        return;
      }
      const keys = getKeys();
      const idx = keys.indexOf(tr.dataset.key);
      if (idx >= 0) {
        setIndex(idx);
      }
      onClickRow(tr.dataset.key, idx);
      paintOverviewTopicsTable();
      paintOverviewTapeTable();
    });
    tbody.addEventListener("keydown", (ev) => {
      const keys = getKeys();
      if (!keys.length) {
        return;
      }
      let idx = getIndex();
      if (idx < 0) {
        idx = 0;
      }
      if (ev.key === "ArrowDown") {
        ev.preventDefault();
        setIndex(Math.min(keys.length - 1, idx + 1));
      } else if (ev.key === "ArrowUp") {
        ev.preventDefault();
        setIndex(Math.max(0, idx - 1));
      } else if (ev.key === "Home") {
        ev.preventDefault();
        setIndex(0);
      } else if (ev.key === "End") {
        ev.preventDefault();
        setIndex(keys.length - 1);
      } else if (ev.key === "Enter" && getIndex() >= 0) {
        ev.preventDefault();
        onEnter(keys[getIndex()]!, ev);
        return;
      } else {
        return;
      }
      paintOverviewTopicsTable();
      paintOverviewTapeTable();
    });
  }

  wireKbdTbody(
    overviewTopicsBody,
    () => lastOverviewTopicRows.map((r) => r.topic),
    () => overviewTopicKbdIndex,
    (n) => {
      overviewTopicKbdIndex = n;
    },
    (key, ev) => {
      activateOverviewTopic(key);
      if (ev.shiftKey) {
        showPanel("panel-sow");
      }
    },
    (key) => {
      activateOverviewTopic(key);
    },
  );

  wireKbdTbody(
    overviewTapeBody,
    () => {
      const source: RingBuffer<TapeRow> | TapeRow[] = tapeFrozen ?? tapeBuffer;
      const newest = Array.isArray(source) ? source.slice(-48) : source.newestChronological(48);
      return buildOverviewTapeRows(newest, 48).map((r) => r.rowKey);
    },
    () => overviewTapeKbdIndex,
    (n) => {
      overviewTapeKbdIndex = n;
    },
    (rowKey) => {
      const row = tapeRowByKey.get(rowKey) ?? findTapeByRowKey(rowKey);
      if (row) {
        openInspector();
        setInspector(row.raw);
      }
    },
    (rowKey) => {
      const row = tapeRowByKey.get(rowKey) ?? findTapeByRowKey(rowKey);
      if (row) {
        openInspector();
        setInspector(row.raw);
      }
    },
  );

  document.addEventListener("click", (ev) => {
    const action = (ev.target as HTMLElement).closest<HTMLElement>("[data-console-action]");
    if (!action) {
      return;
    }
    const kind = action.getAttribute("data-console-action");
    if (kind === "demo-burst") {
      void sendDemoBurst();
    } else if (kind === "go-demo") {
      showPanel("panel-demo");
    } else if (kind === "reconnect-ws") {
      resetBrokerState();
      void connect();
    } else if (kind === "reset-sow-filter") {
      filterInput.value = "";
      symbols.value = "";
      if (streamFilterInput) {
        streamFilterInput.value = "";
      }
      if (sowGridSearch) {
        sowGridSearch.value = "";
      }
      previewFilter();
      uiFlush.schedule();
    }
  });

  function findTapeByRowKey(rowKey: string): TapeRow | undefined {
    const rows = tapeFrozen ?? tapeBuffer.toArray();
    return rows.find(r => String(r.ordinal) === rowKey);
  }

  subscribersTableBody.addEventListener("click", (ev) => {
    const tr = (ev.target as HTMLElement).closest<HTMLTableRowElement>("tr[data-key]");
    if (!tr?.dataset.key) {
      return;
    }
    const row = lastSubscriberRows.find((r) => r.key === tr.dataset.key);
    if (row) {
      openInspector();
      setInspector(subscriberWirePayload(row) as WireMessage);
    }
  });

  metricsTableBody.addEventListener("click", (ev) => {
    const tr = (ev.target as HTMLElement).closest<HTMLTableRowElement>("tr[data-key]");
    if (!tr?.dataset.key) {
      return;
    }
    const row = lastMetricDisplayRows.find((r) => r.name === tr.dataset.key);
    openInspector();
    setInspector({
      op: "METRIC_ROW",
      key: tr.dataset.key,
      data: row
        ? { name: row.name, value: row.value, unit: row.unit, category: row.category }
        : { name: tr.dataset.key },
    } as WireMessage);
  });

  queueTableBody?.addEventListener("click", (ev) => {
    const tr = (ev.target as HTMLElement).closest<HTMLTableRowElement>("tr[data-key]");
    if (!tr?.dataset.key) {
      return;
    }
    const row = lastQueueRows.find((r) => r.key === tr.dataset.key);
    openInspector();
    setInspector({
      op: "QUEUE_STATS",
      key: tr.dataset.key,
      data: row
        ? {
            name: row.name,
            depth: row.depth,
            inflight: row.inflight,
            leased: row.leased,
            state: row.state,
          }
        : {},
      snapshot: lastQueueSnapshot,
    } as WireMessage);
  });

  subscribersFilter?.addEventListener("input", () => paintSubscribersTable(lastSubscriberRows));

  function wireJoinRowInspector(tbody: HTMLTableSectionElement): void {
    tbody.addEventListener("click", (ev) => {
      const tr = (ev.target as HTMLElement).closest<HTMLTableRowElement>("tr[data-key]");
      if (!tr?.dataset.key) {
        return;
      }
      const cells = Array.from(tr.querySelectorAll("td")).map((td) => td.textContent ?? "");
      openInspector();
      setInspector({
        op: "VIEW_ROW",
        key: tr.dataset.key,
        data: { cells: cells.join(" | ") },
      } as WireMessage);
    });
  }

  wireJoinRowInspector(joinsGroupedBody);
  wireJoinRowInspector(joinedRowsBody);

  document.querySelectorAll<HTMLTableCellElement>("#overview-topics-table th[data-sort]").forEach(
    (th) => {
      th.addEventListener("click", () => {
        const key = th.getAttribute("data-sort") as keyof OverviewTopicRow;
        if (overviewTopicSortKey === key) {
          overviewTopicSortDir = overviewTopicSortDir === "asc" ? "desc" : "asc";
        } else {
          overviewTopicSortKey = key;
          overviewTopicSortDir = "desc";
        }
        paintOverviewTopicsTable();
      });
    },
  );

  overviewMetricsChart?.addEventListener("mousemove", (ev) => {
    const rect = overviewMetricsChart.getBoundingClientRect();
    const len = Math.min(
      throughputSamples.length,
      latencyP50Samples.length,
      latencyP99Samples.length,
    );
    const win = Math.min(len, 80);
    const rel = pickHoverIndex(ev.clientX, rect, win);
    if (rel === null || win < 2) {
      chartHover = null;
    } else {
      const abs = len - win + rel;
      chartHover = hoverAt({
        throughput: throughputSamples,
        latencyP50: latencyP50Samples,
        latencyP99: latencyP99Samples,
      }, abs);
      const padL = 36;
      const plotW = rect.width - padL - 8;
      const x = padL + (rel / Math.max(win - 1, 1)) * plotW;
      overviewChartTooltip.style.left = `${x}px`;
      overviewChartTooltip.style.top = "8px";
    }
    paintOverviewChart();
  });
  overviewMetricsChart?.addEventListener("mouseleave", () => {
    chartHover = null;
    paintOverviewChart();
  });
  document.getElementById("demo-burst")?.addEventListener("click", () => {
    void sendDemoBurst();
  });
  document.getElementById("demo-refresh-metrics")?.addEventListener("click", () => {
    void refreshMetrics();
    void refreshMonitor();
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
    void session?.send(buildWorkbenchPublishFrame(activeTopic));
  });

  if (!sqlResultBody.dataset.wiredInspect) {
    sqlResultBody.dataset.wiredInspect = "1";
    sqlResultBody.addEventListener("click", (ev) => {
      const tr = (ev.target as HTMLElement).closest<HTMLTableRowElement>("tr[data-key]");
      if (!tr?.dataset.key) {
        return;
      }
      const row = lastSqlRows[Number(tr.dataset.key)];
      if (!row) {
        return;
      }
      openInspector();
      setInspector({ op: "SQL_ROW", key: tr.dataset.key, data: row } as WireMessage);
    });
  }

  // Sample browser deliveries before zeroing this interval's counters. A
  // sample includes control frames and reflects the browser timer cadence.
  // Broker latency samples arrive separately when monitor requests complete.
  setInterval(() => {
    throughputSamples.push(lastMsgCount);
    if (throughputSamples.length > 120) {
      throughputSamples.shift();
    }
    snapshotTopicSparkHistories();
    for (const k of [...topicMsgCounts.keys()]) {
      topicMsgCounts.set(k, 0);
    }
    lastMsgCount = 0;
    void refreshMetrics();
    void refreshMonitor();
    void refreshAdminStats();
    if (shouldPollLiveViews()) {
      void refreshViews();
    } else {
      void refreshViewsStatus();
    }
  }, 1000);

  adminFetchAbort = new AbortController();
  syncPanelLiveBadges();
  // Choose the seeded or default topic before the first subscription. If
  // discovery fails, loadTopics falls back to events so the socket can proceed.
  void loadTopics().then(() => connect());
  void refreshMetrics();
  void refreshAdminPanels();
  setInterval(() => void refreshAdminPanels(), 8000);
  void refreshParityEvidence();
  setInterval(() => void refreshParityEvidence(), 12000);
  void refreshViewsStatus();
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
