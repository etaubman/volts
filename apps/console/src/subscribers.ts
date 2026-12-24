import { escapeHtml } from "./cluster_health.js";

export type SubscriberRow = {
  key: string;
  topic: string;
  sid: string;
  filter: string;
  queueDepth: number;
  queueCapacity: number;
  policy: string;
  disconnected: boolean;
  dropped: number;
  heldBytes: number;
};

export function subscriberRowsFromAdminStats(body: Record<string, unknown>): SubscriberRow[] {
  const topics = body.topics;
  if (!Array.isArray(topics)) {
    return [];
  }
  const out: SubscriberRow[] = [];
  for (const t of topics) {
    const topicRow = t as Record<string, unknown>;
    const topic = String(topicRow.topic ?? "");
    const subs = topicRow.subscriptions;
    if (!Array.isArray(subs)) {
      continue;
    }
    for (const s of subs) {
      const sub = s as Record<string, unknown>;
      const slow = (sub.slowClient ?? {}) as Record<string, unknown>;
      const sid = String(sub.sid ?? "—");
      out.push({
        key: `${topic}:${sid}`,
        topic,
        sid,
        filter: String(sub.filter ?? ""),
        queueDepth: num(sub.queueDepth) ?? 0,
        queueCapacity: num(sub.queueCapacity) ?? 0,
        policy: String(slow.policy ?? "—"),
        disconnected: Boolean(slow.disconnected),
        dropped: num(sub.dropped) ?? 0,
        heldBytes: num(slow.heldBytes) ?? 0,
      });
    }
  }
  return out.sort((a, b) => a.topic.localeCompare(b.topic) || a.sid.localeCompare(b.sid));
}

function num(v: unknown): number | undefined {
  if (v === null || v === undefined) {
    return undefined;
  }
  const n = Number(v);
  return Number.isFinite(n) ? n : undefined;
}

/**
 * Derive a display warning from the latest admin sample. Prior drops remain
 * visible after the queue drains. The 75% threshold is local to the console
 * and has no effect on the broker's configured overflow policy.
 */
export function subscriberStateKind(row: SubscriberRow): "healthy" | "degraded" | "slow" {
  if (row.disconnected || row.dropped > 0) {
    return "slow";
  }
  if (row.queueCapacity > 0 && row.queueDepth / row.queueCapacity >= 0.75) {
    return "degraded";
  }
  return "healthy";
}

export function subscriberStatePill(row: SubscriberRow): string {
  const kind = subscriberStateKind(row);
  const label = kind === "healthy" ? "healthy" : kind === "degraded" ? "degraded" : "slow-consumer";
  return `<span class="status-pill status-pill--${kind}">${escapeHtml(label)}</span>`;
}

export function subscriberRowCells(row: SubscriberRow): string[] {
  return [
    escapeHtml(row.topic),
    `<span class="num">${escapeHtml(row.sid)}</span>`,
    `<span class="num">${escapeHtml(String(row.queueDepth))}</span><span class="muted">/${escapeHtml(String(row.queueCapacity))}</span>`,
    escapeHtml(row.policy),
    `<span class="num">${escapeHtml(String(row.heldBytes))}</span>`,
    `<span class="num">${escapeHtml(String(row.dropped))}</span>`,
    subscriberStatePill(row),
  ];
}

export function subscriberWirePayload(row: SubscriberRow): Record<string, unknown> {
  return {
    op: "SUBSCRIBER_STATS",
    topic: row.topic,
    key: row.key,
    data: {
      sid: row.sid,
      filter: row.filter,
      queue_depth: String(row.queueDepth),
      queue_capacity: String(row.queueCapacity),
      policy: row.policy,
      held_bytes: String(row.heldBytes),
      dropped: String(row.dropped),
      disconnected: String(row.disconnected),
      state: subscriberStateKind(row),
    },
  };
}