export type MonitorSnapshot = {
  activeSubscribers?: number;
  sowTopicCount?: number;
  sowRowCount?: number;
  latencyUs?: {
    ingressP50?: number;
    ingressP99?: number;
    deliveryP50?: number;
    deliveryP99?: number;
  };
  sowTopics?: Array<{
    topic: string;
    sowRecords: number;
    subscriptions: number;
  }>;
  counters?: {
    slowClients?: {
      droppedNewest?: number;
      droppedOldest?: number;
      disconnects?: number;
    };
    instrumentation?: {
      queues?: { depth?: number; ingressDelayNs?: number; deliveryDelayNs?: number };
    };
    gauges?: { processRssBytes?: number };
  };
};

export function parseMonitorSnapshot(raw: Record<string, unknown>): MonitorSnapshot {
  const latency = raw.latencyUs ?? raw.latency_us;
  const sow = raw.sowTopics ?? raw.sow_topics;
  return {
    activeSubscribers: num(raw.activeSubscribers ?? raw.active_subscribers),
    sowTopicCount: num(raw.sowTopicCount ?? raw.sow_topic_count),
    sowRowCount: num(raw.sowRowCount ?? raw.sow_row_count),
    latencyUs: latency as MonitorSnapshot["latencyUs"],
    sowTopics: Array.isArray(sow)
      ? sow.map((t) => {
          const row = t as Record<string, unknown>;
          return {
            topic: String(row.topic ?? ""),
            sowRecords: num(row.sowRecords ?? row.sow_records) ?? 0,
            subscriptions: num(row.subscriptions) ?? 0,
          };
        })
      : [],
    counters: raw.counters as MonitorSnapshot["counters"],
  };
}

function num(v: unknown): number | undefined {
  if (v === null || v === undefined) {
    return undefined;
  }
  const n = Number(v);
  return Number.isFinite(n) ? n : undefined;
}

export function slowDropTotal(mon: MonitorSnapshot | null): number {
  const sc = mon?.counters?.slowClients;
  if (!sc) {
    return 0;
  }
  return (sc.droppedNewest ?? 0) + (sc.droppedOldest ?? 0);
}

export function formatUs(us: number | undefined): string {
  if (us === undefined || !Number.isFinite(us)) {
    return "—";
  }
  if (us >= 1000) {
    return `${(us / 1000).toFixed(2)} ms`;
  }
  return `${Math.round(us)} µs`;
}