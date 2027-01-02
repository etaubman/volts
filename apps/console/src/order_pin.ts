import type { WireMessage, WireRow } from "@volts/client";
import { escapeHtml } from "./cluster_health.js";

const maxBytes = 1024 * 1024;
const bytes = (value: unknown) => new TextEncoder().encode(JSON.stringify(value)).length;

export interface Observation {
  topic: string;
  key: string;
  sid: string;
  epoch: number;
  position: string;
  version?: string;
  data: Record<string, unknown>;
}

interface Change {
  field: string;
  before?: unknown;
  after?: unknown;
}

export interface Comparison {
  topic: string;
  key: string;
  before: { position: string; epoch: number; version?: string };
  after: { position: string; epoch: number; version?: string };
  reason?: string;
  changes: Change[];
}

export function observeOrder(msg: WireMessage, topic: string): Observation | undefined {
  if (!["UPSERT", "ROWS"].includes(msg.op) || !msg.key || !msg.sid ||
      msg.epoch === undefined || !msg.data || msg.partial || msg.delta) return;
  return {
    topic, key: msg.key, sid: msg.sid, epoch: msg.epoch,
    position: msg.offset ?? "unknown", version: msg.version?.toString(), data: msg.data,
  };
}

// Only complete materialized images enter this comparison. A key's absence
// alone cannot distinguish deletion, filter exit and unobserved history.
export class OrderPin {
  private removal?: { position: string; reason: string };
  comparison?: Comparison;

  constructor(readonly image: Observation) {
    if (bytes(image) > maxBytes) throw new Error("Order exceeds the 1 MiB pin limit");
  }

  observe(msg: WireMessage): void {
    if (msg.sid !== this.image.sid || msg.epoch !== this.image.epoch || msg.key !== this.image.key) return;
    if (msg.op === "UPSERT") this.removal = undefined;
    if (msg.op === "REMOVE") {
      this.removal = {
        position: msg.offset ?? "unknown",
        reason: msg.reason === "FILTER_EXIT" ? "Filter exit" :
          msg.reason === "DELETE" ? "Deleted" : "Removed · reason unavailable",
      };
    }
  }

  compare(row: WireRow | undefined, position: string): Comparison {
    this.comparison = undefined;
    const { topic, key, epoch, data, version } = this.image;
    if (row && row.key !== key) throw new Error("Order key changed");
    if (bytes(this.image) + (row ? bytes(row) : 0) > maxBytes) {
      throw new Error("Combined images exceed 1 MiB");
    }
    const changes: Change[] = [];
    if (row) {
      const fields = new Set([...Object.keys(data), ...Object.keys(row.data)]);
      for (const field of fields) {
        const before = Object.hasOwn(data, field) ? data[field] : undefined;
        const after = Object.hasOwn(row.data, field) ? row.data[field] : undefined;
        if (JSON.stringify(before) !== JSON.stringify(after)) changes.push({ field, before, after });
      }
    }
    return this.comparison = {
      topic, key, before: { epoch, position: this.image.position, version },
      after: { epoch, position: row ? position : this.removal?.position ?? position, version: row?.version },
      reason: row ? undefined : this.removal?.reason ?? "Absent · removal history unavailable",
      changes,
    };
  }
}

export function renderComparison(diff: Comparison): string {
  const label = (image: Comparison["before"]) =>
    `Position ${escapeHtml(image.position)}<br>Epoch ${image.epoch} · v${escapeHtml(image.version ?? "—")}`;
  const value = (item: unknown) => item === undefined ? "<em>absent</em>" : escapeHtml(JSON.stringify(item));
  const rows = diff.changes.map(change =>
    `<tr><th colspan="2">${escapeHtml(change.field)}</th></tr><tr><td>${value(change.before)}</td><td>${value(change.after)}</td></tr>`,
  ).join("");
  return `<h3>${escapeHtml(diff.topic)} · ${escapeHtml(diff.key)}</h3>
    <p>Separate observations · intermediate events may be missing.</p>
    <table class="order-diff"><thead><tr><th>Pinned<br>${label(diff.before)}</th>
    <th>Latest observed<br>${label(diff.after)}</th></tr></thead>
    <tbody>${rows || `<tr><td colspan="2">${escapeHtml(diff.reason ?? "No changed fields")}</td></tr>`}</tbody></table>`;
}
