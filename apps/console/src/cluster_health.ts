import type { MonitorSnapshot } from "./telemetry.js";
import { slowDropTotal } from "./telemetry.js";

export type ClusterMode = "standalone" | "clustered";

export type BrokerPathHealth = {
  ws: "connecting" | "connected" | "disconnected" | "error";
  admin: boolean;
  metrics: boolean;
  lastAdminOkAt: number | null;
  lastMetricsOkAt: number | null;
};

export type ClusterTopologyVm = {
  mode: ClusterMode;
  health: "ok" | "degraded" | "unknown";
  healthDetail: string;
  endpoint: string;
  uptimeLabel: string;
  committed: number | null;
  transmitted: number | null;
  delta: number | null;
  rssBytes: number | null;
  queueDepth: number | null;
  topicCount: number | null;
  partitionHint: string;
  leader: string | null;
  leaderWsBind: string | null;
  drops: number;
};

export type ClusterTopologyInputs = {
  clusterRaw: Record<string, unknown>;
  wsUrl: string;
  metrics: Record<string, unknown> | null;
  monitor: MonitorSnapshot | null;
  uptimeSec?: number;
  paths?: BrokerPathHealth;
  /** When false, clustered topology must not report ok even if live paths are healthy. */
  clusterPollOk?: boolean;
};

type ParsedLeader = {
  leader: string | null;
  leaderWsBind: string | null;
};

/** Parse leader id and ws bind without coercing objects to "[object Object]". */
export function parseClusterLeader(clusterRaw: Record<string, unknown>): ParsedLeader {
  if (clusterRaw.leaderId != null) {
    const id = String(clusterRaw.leaderId).trim();
    return { leader: id || null, leaderWsBind: null };
  }
  const raw = clusterRaw.leader;
  if (raw == null) {
    return { leader: null, leaderWsBind: null };
  }
  if (typeof raw === "string" || typeof raw === "number" || typeof raw === "boolean") {
    const id = String(raw).trim();
    return { leader: id || null, leaderWsBind: null };
  }
  if (typeof raw === "object") {
    const o = raw as Record<string, unknown>;
    const nodeId = o.node_id ?? o.nodeId;
    const wsBind = o.ws_bind ?? o.wsBind;
    const leader = nodeId != null ? String(nodeId).trim() : "";
    const leaderWsBind = wsBind != null ? String(wsBind).trim() : "";
    return {
      leader: leader || null,
      leaderWsBind: leaderWsBind || null,
    };
  }
  return { leader: null, leaderWsBind: null };
}

function clusterLeaderIsValid(parsed: ParsedLeader, clusterRaw: Record<string, unknown>): boolean {
  if (clusterRaw.leaderId != null && parsed.leader) {
    return true;
  }
  const raw = clusterRaw.leader;
  if (raw != null && (typeof raw === "string" || typeof raw === "number")) {
    return !!parsed.leader;
  }
  return !!(parsed.leader && parsed.leaderWsBind);
}

function num(v: unknown): number | null {
  if (v === null || v === undefined) {
    return null;
  }
  const n = Number(v);
  return Number.isFinite(n) ? n : null;
}

function formatFreshness(ts: number | null | undefined): string {
  if (ts == null || !Number.isFinite(ts)) {
    return "—";
  }
  const ageSec = Math.max(0, (Date.now() - ts) / 1000);
  if (ageSec < 2) {
    return "just now";
  }
  if (ageSec < 60) {
    return `${Math.round(ageSec)}s ago`;
  }
  return `${Math.floor(ageSec / 60)}m ago`;
}

/**
 * Present connectivity from this browser's perspective. When available,
 * live path checks take precedence over cached leader or role data.
 * Confirm writer ownership separately before routing any publications.
 */
export function clusterTopologyFromInputs(input: ClusterTopologyInputs): ClusterTopologyVm {
  const { clusterRaw, wsUrl, metrics, monitor, paths } = input;
  const disabled =
    clusterRaw.cluster === "disabled" ||
    (typeof clusterRaw.mode === "string" && clusterRaw.mode === "disabled");
  const mode: ClusterMode = disabled ? "standalone" : "clustered";

  const { leader, leaderWsBind } = parseClusterLeader(clusterRaw);
  const leaderValid = clusterLeaderIsValid({ leader, leaderWsBind }, clusterRaw);
  const clusterPollOk = input.clusterPollOk !== false;

  let health: ClusterTopologyVm["health"] = "unknown";
  let healthDetail = "Awaiting connectivity samples";
  const degradedParts: string[] = [];

  if (paths) {
    if (paths.ws !== "connected") {
      degradedParts.push(`WebSocket ${paths.ws}`);
    }
    if (!paths.admin) {
      degradedParts.push("admin unreachable");
    }
    if (!paths.metrics) {
      degradedParts.push("metrics unreachable");
    }
    if (degradedParts.length) {
      health = "degraded";
      healthDetail = `DEGRADED — ${degradedParts.join("; ")} · admin ${formatFreshness(paths.lastAdminOkAt)} · metrics ${formatFreshness(paths.lastMetricsOkAt)}`;
    } else if (mode === "clustered" && !clusterPollOk) {
      health = "degraded";
      healthDetail = `DEGRADED — cluster poll failed · admin ${formatFreshness(paths.lastAdminOkAt)} · metrics ${formatFreshness(paths.lastMetricsOkAt)}`;
    } else if (mode === "clustered" && !leaderValid) {
      health = "degraded";
      healthDetail = `DEGRADED — no cluster leader · admin ${formatFreshness(paths.lastAdminOkAt)} · metrics ${formatFreshness(paths.lastMetricsOkAt)}`;
    } else {
      health = "ok";
      healthDetail = `HEALTH OK · admin ${formatFreshness(paths.lastAdminOkAt)} · metrics ${formatFreshness(paths.lastMetricsOkAt)}`;
    }
  } else if (disabled) {
    health = "unknown";
    healthDetail = "Path health pending";
  } else if (leader) {
    health = "ok";
    healthDetail = "Cluster leader present";
  } else if (clusterRaw.role != null) {
    health = "ok";
    healthDetail = `Role ${String(clusterRaw.role)}`;
  }

  const committed = num(metrics?.committed);
  const transmitted = num(metrics?.transmitted);
  // One commit can fan out to multiple deliveries. A negative difference
  // is possible, so use queue depth to assess backlog.
  const delta =
    committed !== null && transmitted !== null ? committed - transmitted : null;

  const inst = metrics?.instrumentation as { queues?: { depth?: number } } | undefined;
  const gauges = metrics?.gauges as { processRssBytes?: number } | undefined;
  const queueDepth =
    monitor?.counters?.instrumentation?.queues?.depth ??
    inst?.queues?.depth ??
    null;
  const rssBytes =
    monitor?.counters?.gauges?.processRssBytes ?? gauges?.processRssBytes ?? null;

  const topicCount = monitor?.sowTopicCount ?? null;
  const partitionHint =
    clusterRaw.partitions != null
      ? String(clusterRaw.partitions)
      : topicCount != null
        ? `${topicCount} active topic${topicCount === 1 ? "" : "s"}`
        : "—";

  const uptimeSec = input.uptimeSec;
  const uptimeLabel =
    uptimeSec !== undefined && uptimeSec >= 0
      ? formatDuration(uptimeSec)
      : "—";

  return {
    mode,
    health,
    healthDetail,
    endpoint: wsUrl,
    uptimeLabel,
    committed,
    transmitted,
    delta,
    rssBytes: rssBytes ?? null,
    queueDepth: queueDepth ?? null,
    topicCount,
    partitionHint,
    leader,
    leaderWsBind,
    drops: slowDropTotal(monitor),
  };
}

function formatDuration(sec: number): string {
  if (sec < 60) {
    return `${Math.round(sec)}s`;
  }
  if (sec < 3600) {
    return `${Math.floor(sec / 60)}m ${Math.round(sec % 60)}s`;
  }
  const h = Math.floor(sec / 3600);
  const m = Math.floor((sec % 3600) / 60);
  return `${h}h ${m}m`;
}

export function escapeHtml(s: string): string {
  return s
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;");
}

function fmtNum(n: number | null): string {
  if (n === null) {
    return "—";
  }
  return n.toLocaleString("en-US");
}

function rssBar(rssBytes: number | null): string {
  if (rssBytes === null || rssBytes <= 0) {
    return '<div class="bar-track"><div class="bar-fill" style="width:0%"></div></div>';
  }
  const mib = rssBytes / 2 ** 20;
  const pct = Math.min(100, (mib / 512) * 100);
  return `<div class="bar-track" title="${mib.toFixed(1)} MiB"><div class="bar-fill rss" style="width:${pct.toFixed(1)}%"></div></div>`;
}

export function renderClusterTopologyHtml(vm: ClusterTopologyVm): string {
  const modeLabel = vm.mode === "standalone" ? "Standalone" : "Clustered";
  const modeClass = vm.mode === "standalone" ? "badge-mode standalone" : "badge-mode clustered";
  const healthClass =
    vm.health === "ok" ? "health-ok" : vm.health === "degraded" ? "health-warn" : "health-muted";
  const healthLabel =
    vm.health === "degraded" ? "DEGRADED" : vm.health === "ok" ? "OK" : "UNKNOWN";

  const deltaClass =
    vm.delta !== null && vm.delta > 0 ? "delta-warn" : vm.delta !== null && vm.delta < 0 ? "delta-ok" : "";

  return `<div class="topology-grid">
  <div class="topology-row">
    <span class="topology-k">Mode</span>
    <span class="topology-v"><span class="${modeClass}">${escapeHtml(modeLabel)}</span></span>
  </div>
  <div class="topology-row">
    <span class="topology-k">Endpoint</span>
    <span class="topology-v mono ellipsis" title="${escapeHtml(vm.endpoint)}">${escapeHtml(vm.endpoint)}</span>
  </div>
  <div class="topology-row">
    <span class="topology-k">Health</span>
    <span class="topology-v ${healthClass}">${healthLabel}</span>
  </div>
  <div class="topology-row">
    <span class="topology-k">Path status</span>
    <span class="topology-v muted">${escapeHtml(vm.healthDetail)}</span>
  </div>
  <div class="topology-row">
    <span class="topology-k">Uptime</span>
    <span class="topology-v num">${escapeHtml(vm.uptimeLabel)}</span>
  </div>
  <div class="topology-row">
    <span class="topology-k">Committed / Tx</span>
    <span class="topology-v num">${fmtNum(vm.committed)} / ${fmtNum(vm.transmitted)}</span>
  </div>
  <div class="topology-row">
    <span class="topology-k">Delta</span>
    <span class="topology-v num ${deltaClass}">${vm.delta !== null ? fmtNum(vm.delta) : "—"}</span>
  </div>
  <div class="topology-row">
    <span class="topology-k">Memory (RSS)</span>
    <span class="topology-v">${rssBar(vm.rssBytes)}</span>
  </div>
  <div class="topology-row">
    <span class="topology-k">Queue depth</span>
    <span class="topology-v num">${vm.queueDepth !== null ? fmtNum(vm.queueDepth) : "—"}</span>
  </div>
  <div class="topology-row">
    <span class="topology-k">Partitions / topics</span>
    <span class="topology-v">${escapeHtml(vm.partitionHint)}${
    vm.leader
      ? ` · leader ${escapeHtml(vm.leader)}${vm.leaderWsBind ? ` @ ${escapeHtml(vm.leaderWsBind)}` : ""}`
      : ""
  }</span>
  </div>
  <div class="topology-row">
    <span class="topology-k">Slow drops</span>
    <span class="topology-v num ${vm.drops > 0 ? "warn" : ""}">${fmtNum(vm.drops)}</span>
  </div>
</div>`;
}