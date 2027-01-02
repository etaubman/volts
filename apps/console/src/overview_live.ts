import { escapeHtml } from "./cluster_health.js";
import { tapePayloadCellHtml, tapeFrameIdentity, tapeRowKey } from "./tape_summary.js";
import {
  inlineBarHtml,
  inlineSparkSvg,
  statusDotHtml,
  topicStatusKind,
} from "./inline_spark.js";
import type { SortDir } from "./table_patch.js";
import { sortRows } from "./table_patch.js";

export type OverviewTopicRow = {
  topic: string;
  msgps: number;
  sow: number;
  subs: number;
  drops: number;
};

export type OverviewTapeRow = {
  rowKey: string;
  op: string;
  topic: string;
  key: string;
  offset: string;
  preview: string;
};

/**
 * Combine the broker's counts with traffic seen by this console. A newly
 * observed topic can appear on the socket before the next monitor response.
 * Zero counts for such a topic are placeholders until discovery catches up.
 */
export function mergeOverviewTopics(
  monitorTopics: { topic: string; sowRecords: number; subscriptions: number }[],
  topicMsgCounts: Map<string, number>,
  dropsByTopic: Map<string, number>,
): OverviewTopicRow[] {
  const merged = new Map<string, OverviewTopicRow>();
  for (const t of monitorTopics) {
    merged.set(t.topic, {
      topic: t.topic,
      msgps: topicMsgCounts.get(t.topic) ?? 0,
      sow: t.sowRecords,
      subs: t.subscriptions,
      drops: dropsByTopic.get(t.topic) ?? 0,
    });
  }
  for (const [topic, count] of topicMsgCounts) {
    if (!merged.has(topic)) {
      merged.set(topic, {
        topic,
        msgps: count,
        sow: 0,
        subs: 0,
        drops: dropsByTopic.get(topic) ?? 0,
      });
    }
  }
  return [...merged.values()];
}

export function sortOverviewTopics(
  rows: OverviewTopicRow[],
  sortKey: keyof OverviewTopicRow,
  dir: SortDir,
): OverviewTopicRow[] {
  return sortRows(rows, (r) => r[sortKey], dir);
}

export type OverviewTopicPaintOpts = {
  sparkSamples: number[];
  maxMsgps: number;
  maxDrops: number;
};

export function overviewTopicCells(r: OverviewTopicRow, opts?: OverviewTopicPaintOpts): string[] {
  const kind = topicStatusKind(r.drops, r.msgps);
  const topic = escapeHtml(r.topic);
  const spark = inlineSparkSvg(opts?.sparkSamples ?? []);
  const maxDrop = Math.max(opts?.maxDrops ?? r.drops, 1);
  return [
    statusDotHtml(kind),
    `<span class="topic-cell-name ellipsis" title="${topic}">${topic}</span>`,
    `<span class="cell-metric"><span class="num">${escapeHtml(String(r.msgps))}</span>${spark}</span>`,
    escapeHtml(String(r.sow)),
    escapeHtml(String(r.subs)),
    `<span class="cell-metric"><span class="num">${escapeHtml(String(r.drops))}</span>${inlineBarHtml(r.drops, maxDrop)}</span>`,
  ];
}

export function topicSummaryWireMessage(r: OverviewTopicRow): Record<string, unknown> {
  return {
    op: "TOPIC_SUMMARY",
    topic: r.topic,
    key: `topic:${r.topic}`,
    data: {
      msg_per_sec: r.msgps,
      sow_keys: r.sow,
      subscribers: r.subs,
      drops: r.drops,
    },
  };
}

export function overviewEmptyRowHtml(
  colspan: number,
  title: string,
  includeDemoBurst: boolean,
): string {
  const burst = includeDemoBurst
    ? `<button type="button" class="btn-sm primary" data-console-action="demo-burst">Send demo burst</button>`
    : "";
  return `<tr class="empty-row"><td colspan="${colspan}"><div class="empty-state-block"><p class="empty-state-title">${escapeHtml(title)}</p><p class="empty-state-hint muted">Publish sample traffic to verify end-to-end streaming.</p><div class="empty-state-actions">${burst}<button type="button" class="btn-sm" data-console-action="go-demo">Demo &amp; Load</button></div></div></td></tr>`;
}

export function buildOverviewTapeRows(
  tape: {
    ordinal?: number;
    t: number;
    op: string;
    topic: string;
    key: string;
    summary: string;
    raw: Record<string, unknown> & { offset?: unknown; dseq?: unknown };
  }[],
  limit = 40,
): OverviewTapeRow[] {
  const slice = tape.slice(-limit);
  return slice.map((r) => {
    const identity = tapeFrameIdentity(
      { ...r.raw, key: r.key || (r.raw.key != null ? String(r.raw.key) : undefined) },
      r.t,
    );
    const rowKey = r.ordinal === undefined ? tapeRowKey(r.t, r.op, identity) : String(r.ordinal);
    // Keep this display fallback aligned with the live tape's tapeOffset.
    const offset = r.raw.offset ?? r.raw.dseq ?? "—";
    const displayKey = r.key || identity;
    const preview = r.summary || "—";
    return {
      rowKey,
      op: r.op,
      topic: r.topic,
      key: displayKey,
      offset: String(offset),
      preview,
    };
  });
}

export function overviewTapeCells(r: OverviewTapeRow): string[] {
  const cls = `badge-op ${escapeHtml(r.op)}`;
  const keyCell = r.key ? escapeHtml(r.key) : '<span class="muted">—</span>';
  const offsetCell =
    r.offset === "—" || !r.offset ? '<span class="muted">—</span>' : escapeHtml(r.offset);
  return [
    `<span class="${cls}">${escapeHtml(r.op)}</span>`,
    escapeHtml(r.topic),
    keyCell,
    `<span class="num">${offsetCell}</span>`,
    tapePayloadCellHtml(r.op, r.preview === "—" ? "" : r.preview),
  ];
}