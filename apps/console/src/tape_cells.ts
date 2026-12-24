import { escapeHtml } from "./cluster_health.js";
import { tapePayloadCellHtml } from "./tape_summary.js";

export type TapePaintRow = {
  t: number;
  op: string;
  topic: string;
  key: string;
  summary: string;
  raw: { offset?: unknown; dseq?: unknown };
};

/**
 * Show a subscription sequence when the frame lacks a partition offset.
 * This column mixes two numbering systems. Read the raw offset field when
 * saving a replay position.
 */
export function tapeOffset(raw: TapePaintRow["raw"]): string {
  const v = raw.offset ?? raw.dseq;
  if (v === undefined || v === null || v === "") {
    return "—";
  }
  return String(v);
}

/** Inter-arrival gap from the previous frame in the painted slice (ms). */
export function tapeInterArrivalMs(current: TapePaintRow, previous: TapePaintRow | undefined): string {
  if (!previous) {
    return "—";
  }
  const delta = Math.max(0, current.t - previous.t);
  return String(delta);
}

export function liveTapeCells(
  row: TapePaintRow,
  previous: TapePaintRow | undefined,
): string[] {
  const cls = `badge-op ${escapeHtml(row.op)}`;
  return [
    formatTapeTime(row.t),
    `<span class="${cls}">${escapeHtml(row.op)}</span>`,
    escapeHtml(row.topic),
    escapeHtml(row.key),
    escapeHtml(tapeOffset(row.raw)),
    `<span class="num">${escapeHtml(tapeInterArrivalMs(row, previous))}</span>`,
    tapePayloadCellHtml(row.op, row.summary),
  ];
}

function formatTapeTime(t: number): string {
  const d = new Date(t);
  return d.toISOString().slice(11, 23);
}