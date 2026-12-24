import { escapeHtml } from "./cluster_health.js";

export type SummarizableWire = {
  op?: string;
  code?: string;
  retryable?: boolean;
  message?: string;
  details?: unknown;
  data?: Record<string, string>;
  rid?: string;
  sid?: string;
  dseq?: string | unknown;
  key?: string;
  [key: string]: unknown;
};

function formatErrorDetails(details: unknown): string {
  if (details === null || details === undefined) {
    return "";
  }
  if (typeof details === "string") {
    return details;
  }
  try {
    const s = JSON.stringify(details);
    return s.length > 64 ? `${s.slice(0, 61)}…` : s;
  } catch {
    return String(details);
  }
}

/** Human-readable one-line summary for live stream tape cells. */
export function summarizeWireMessage(msg: SummarizableWire): string {
  const op = String(msg.op ?? "");
  if (op === "ERROR") {
    const code = String(msg.code ?? "ERROR");
    const retry =
      msg.retryable === true ? "retryable" : msg.retryable === false ? "fatal" : "";
    const msgText = msg.message != null ? String(msg.message).trim() : "";
    const detail = formatErrorDetails(msg.details);
    const parts: string[] = [code];
    if (retry) {
      parts.push(retry);
    }
    if (msgText) {
      parts.push(msgText);
    } else if (detail) {
      parts.push(detail);
    }
    return parts.join(" · ");
  }
  if (msg.data && Object.keys(msg.data).length > 0) {
    const parts = Object.entries(msg.data)
      .slice(0, 3)
      .map(([k, v]) => `${k}=${v}`);
    return parts.join(" ");
  }
  return "";
}

/**
 * Prefer a business key for data and use protocol identifiers for control
 * frames. The two tape views use the same fallback order for inspector
 * lookup. These labels can repeat and carry no deduplication guarantee.
 */
export function tapeFrameIdentity(msg: SummarizableWire, fallbackT: number): string {
  const key = msg.key != null ? String(msg.key).trim() : "";
  if (key) {
    return key;
  }
  if (msg.rid != null && String(msg.rid)) {
    return String(msg.rid);
  }
  if (msg.sid != null && String(msg.sid)) {
    return String(msg.sid);
  }
  if (msg.dseq != null && String(msg.dseq)) {
    return `dseq:${msg.dseq}`;
  }
  if (msg.code != null && String(msg.code)) {
    return String(msg.code);
  }
  return `t:${fallbackT}`;
}

export function tapeRowKey(t: number, op: string, identity: string): string {
  return `${t}:${identity}:${op}`;
}

export function tapePayloadCellHtml(op: string, summary: string): string {
  if (op !== "ERROR") {
    const text = summary || "—";
    return escapeHtml(text.length > 72 ? `${text.slice(0, 69)}…` : text);
  }
  const code = summary.split(" · ")[0] ?? "ERROR";
  const rest = summary.includes(" · ") ? summary.slice(summary.indexOf(" · ") + 3) : "";
  const badge = `<span class="badge-err" title="${escapeHtml(summary)}">${escapeHtml(code)}</span>`;
  if (!rest) {
    return badge;
  }
  const clipped = rest.length > 48 ? `${rest.slice(0, 45)}…` : rest;
  return `${badge}<span class="tape-err-detail">${escapeHtml(clipped)}</span>`;
}