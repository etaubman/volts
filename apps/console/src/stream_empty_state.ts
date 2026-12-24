import { escapeHtml } from "./cluster_health.js";

export type WsLinkState = "connecting" | "connected" | "disconnected" | "error";

export type StreamEmptyKind = "no_events" | "filtered" | "disconnected" | "unavailable";

export function classifyStreamEmpty(args: {
  wsState: WsLinkState;
  hasMessagesOnTopic: boolean;
  filterActive: boolean;
  sowRowCount: number;
  tableFilteredEmpty: boolean;
}): StreamEmptyKind {
  if (args.wsState === "disconnected" || args.wsState === "error") {
    return "disconnected";
  }
  if (args.wsState === "connecting") {
    return "unavailable";
  }
  if (args.filterActive && args.tableFilteredEmpty && args.sowRowCount > 0) {
    return "filtered";
  }
  if (args.filterActive && args.tableFilteredEmpty) {
    return "filtered";
  }
  return "no_events";
}

export function streamEmptyRowHtml(
  colspan: number,
  kind: StreamEmptyKind,
  topic: string,
  filterExpr: string,
): string {
  const topicLabel = escapeHtml(topic);
  let title: string;
  let hint: string;
  let actions = "";

  switch (kind) {
    case "no_events":
      title = `No events yet on ${topicLabel}`;
      hint = "Connected — waiting for live messages on this topic.";
      actions = `<button type="button" class="btn-sm primary" data-console-action="demo-burst">Send demo burst</button>`;
      break;
    case "filtered":
      title = "No rows match the active filter";
      hint = `Filter: ${escapeHtml(filterExpr || "(empty)")}`;
      actions = `<button type="button" class="btn-sm" data-console-action="reset-sow-filter">Reset filter</button>`;
      break;
    case "disconnected":
      title = "Disconnected from broker";
      hint = "Reconnect or pick a reachable endpoint to resume the live stream.";
      actions = `<button type="button" class="btn-sm" data-console-action="reconnect-ws">Reconnect</button>`;
      break;
    case "unavailable":
      title = "Stream unavailable";
      hint = "Connecting or broker paths are unreachable — check endpoint and proxy.";
      break;
  }

  return `<tr class="empty-row"><td colspan="${colspan}"><div class="empty-state-block"><p class="empty-state-title">${title}</p><p class="empty-state-hint muted">${hint}</p>${
    actions ? `<div class="empty-state-actions">${actions}</div>` : ""
  }</div></td></tr>`;
}