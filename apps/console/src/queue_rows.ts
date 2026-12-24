export type QueueMonitorRow = {
  key: string;
  name: string;
  depth: string;
  inflight: string;
  leased: string;
  state: string;
};

function str(v: unknown): string {
  if (v === null || v === undefined) {
    return "—";
  }
  return String(v);
}

/** Flatten admin `/admin/v1/queues` JSON into table rows. */
export function queueMonitorRows(body: Record<string, unknown>): QueueMonitorRow[] {
  const rows: QueueMonitorRow[] = [];
  const dlq = body.dlqLen;
  if (dlq !== undefined) {
    rows.push({
      key: "__dlq__",
      name: "dead_letter_queue",
      depth: str(dlq),
      inflight: "—",
      leased: "—",
      state: Number(dlq) > 0 ? "degraded" : "healthy",
    });
  }
  const stats = body.stats;
  if (stats && typeof stats === "object" && !Array.isArray(stats)) {
    for (const [name, raw] of Object.entries(stats as Record<string, unknown>)) {
      const s = raw && typeof raw === "object" ? (raw as Record<string, unknown>) : {};
      const depth = s.depth ?? s.len ?? s.queueDepth ?? "—";
      rows.push({
        key: name,
        name,
        depth: str(depth),
        inflight: str(s.inflight ?? s.inFlight),
        leased: str(s.leased ?? s.leases),
        state: Number(depth) > 0 ? "active" : "idle",
      });
    }
  }
  return rows.sort((a, b) => a.name.localeCompare(b.name));
}