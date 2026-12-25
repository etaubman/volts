import type { WireRow } from "@volts/client";

export type SowGridRow = {
  key: string;
  className?: string;
  cellsHtml: string[];
};

export function normalizeSowGridQuery(query: string): string {
  return query.trim().toLowerCase();
}

export function sowRowMatchesSearch(r: WireRow, normalizedQuery: string): boolean {
  if (!normalizedQuery) {
    return true;
  }
  const hay = `${r.key} ${r.data.region ?? ""} ${r.data.status ?? ""} ${r.data.desk ?? ""} ${r.data.filled ?? ""}`;
  return hay.toLowerCase().includes(normalizedQuery);
}

/**
 * Walk insertion order until `maxVisible` matches or the map ends. Unfiltered
 * cardinality uses {@link Map.size} without scanning values.
 */
export function collectVisibleSowRows(
  rows: Map<string, WireRow>,
  normalizedQuery: string,
  maxVisible: number,
  cellHtmlFor: (r: WireRow) => string[],
  selectedKey: string | null,
  cache: Map<string, string[]>,
): { visible: SowGridRow[]; exhaustedEarly: boolean } {
  const visible: SowGridRow[] = [];
  let exhaustedEarly = false;
  for (const r of rows.values()) {
    if (!sowRowMatchesSearch(r, normalizedQuery)) {
      continue;
    }
    if (visible.length >= maxVisible) {
      exhaustedEarly = true;
      break;
    }
    let cells = cache.get(r.key);
    if (!cells) {
      cells = cellHtmlFor(r);
      cache.set(r.key, cells);
    }
    visible.push({
      key: r.key,
      className: r.key === selectedKey ? "selected" : "",
      cellsHtml: cells,
    });
  }
  return { visible, exhaustedEarly };
}