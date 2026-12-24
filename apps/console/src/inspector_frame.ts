import { escapeHtml } from "./cluster_health.js";
import { formatInspectableJson, highlightJson } from "./json_highlight.js";

export type FrameMeta = {
  op?: string;
  topic?: string;
  key?: string;
  offset?: string;
  dseq?: string;
  version?: string;
  code?: string;
  rid?: string;
  sid?: string;
  retryable?: string;
};

/**
 * Keep offsets, sequence numbers and versions as decimal strings. They
 * describe different positions and can exceed JavaScript's safe integer range.
 * Synthetic rows from the admin panels may carry only an operation and key.
 */
export function frameMetaFromWire(msg: Record<string, unknown>): FrameMeta {
  return {
    op: msg.op != null ? String(msg.op) : undefined,
    topic: msg.topic != null ? String(msg.topic) : undefined,
    key: msg.key != null ? String(msg.key) : undefined,
    offset: msg.offset != null ? String(msg.offset) : undefined,
    dseq: msg.dseq != null ? String(msg.dseq) : undefined,
    version: msg.version != null ? String(msg.version) : undefined,
    code: msg.code != null ? String(msg.code) : undefined,
    rid: msg.rid != null ? String(msg.rid) : undefined,
    sid: msg.sid != null ? String(msg.sid) : undefined,
    retryable:
      msg.retryable === true ? "yes" : msg.retryable === false ? "no" : undefined,
  };
}

export function renderFrameChips(meta: FrameMeta): string {
  const chips: string[] = [];
  const add = (label: string, value: string | undefined) => {
    if (!value) {
      return;
    }
    chips.push(
      `<span class="meta-chip"><span class="meta-k">${escapeHtml(label)}</span>${escapeHtml(value)}</span>`,
    );
  };
  add("op", meta.op);
  add("topic", meta.topic);
  add("key", meta.key);
  add("offset", meta.offset);
  add("dseq", meta.dseq);
  add("version", meta.version);
  add("code", meta.code);
  add("rid", meta.rid);
  add("sid", meta.sid);
  add("retryable", meta.retryable);
  return chips.length ? `<div class="inspector-meta">${chips.join("")}</div>` : "";
}

function renderErrorBanner(msg: Record<string, unknown>): string {
  if (String(msg.op ?? "") !== "ERROR") {
    return "";
  }
  const code = msg.code != null ? String(msg.code) : "ERROR";
  const retry =
    msg.retryable === true ? "Retryable" : msg.retryable === false ? "Non-retryable" : "";
  const message =
    msg.message != null
      ? String(msg.message)
      : msg.details != null
        ? JSON.stringify(msg.details)
        : "";
  const parts = [escapeHtml(code)];
  if (retry) {
    parts.push(`<span class="badge-err badge-err--inline">${escapeHtml(retry)}</span>`);
  }
  const detail = message ? `<p class="inspector-err-msg">${escapeHtml(message)}</p>` : "";
  return `<div class="inspector-err-banner" role="alert">${parts.join(" ")}${detail}</div>`;
}

export function renderInspectorBody(msg: unknown, theme: "light" | "dark"): string {
  const json = formatInspectableJson(msg);
  const wire = msg as Record<string, unknown>;
  const chips = renderFrameChips(frameMetaFromWire(wire));
  const banner = renderErrorBanner(wire);
  const highlighted = highlightJson(json, theme);
  return `${banner}${chips}<pre class="json-block"><code>${highlighted}</code></pre>`;
}