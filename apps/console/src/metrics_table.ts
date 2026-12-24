export type MetricCategory =
  | "Throughput"
  | "Latency"
  | "Memory"
  | "Subscriptions"
  | "Durability"
  | "Other";

export interface MetricRow {
  name: string;
  value: string;
  unit: string;
  category: MetricCategory;
}

const CATEGORIES: MetricCategory[] = [
  "Throughput",
  "Latency",
  "Memory",
  "Subscriptions",
  "Durability",
  "Other",
];

function categorize(name: string): MetricCategory {
  const n = name.toLowerCase();
  if (
    n.includes("received") ||
    n.includes("committed") ||
    n.includes("transmitted") ||
    n.includes("enqueued") ||
    n.includes("eligible") ||
    n.includes("sdk_applied") ||
    n.includes("rendered") ||
    n.includes("deduplicated")
  ) {
    return "Throughput";
  }
  if (n.includes("latency") || n.includes("timing")) {
    return "Latency";
  }
  if (n.includes("alloc") || n.includes("memory") || n.includes("bytes")) {
    return "Memory";
  }
  if (n.includes("subscription") || n.includes("delivery") || n.includes("queue")) {
    return "Subscriptions";
  }
  if (
    n.includes("generation") ||
    n.includes("retention") ||
    n.includes("recovery") ||
    n.includes("rejected")
  ) {
    return "Durability";
  }
  return "Other";
}

function flattenMetrics(
  obj: Record<string, unknown>,
  prefix = "",
  out: MetricRow[] = [],
): MetricRow[] {
  for (const [key, val] of Object.entries(obj)) {
    const name = prefix ? `${prefix}.${key}` : key;
    if (val !== null && typeof val === "object" && !Array.isArray(val)) {
      flattenMetrics(val as Record<string, unknown>, name, out);
      continue;
    }
    const value =
      val === null || val === undefined
        ? "—"
        : Array.isArray(val)
          ? JSON.stringify(val)
          : String(val);
    const unit = typeof val === "number" ? "counter" : "gauge";
    out.push({
      name,
      value,
      unit,
      category: categorize(name),
    });
  }
  return out;
}

/**
 * Flatten nested metrics into searchable paths. Preserve arrays such as
 * replica lists in a single cell so changing membership leaves paths stable.
 * Category and unit labels are display heuristics. Use the broker schema
 * when deciding whether a value is cumulative or can decrease.
 */
export function metricRowsFromSnapshot(snapshot: Record<string, unknown>): MetricRow[] {
  return flattenMetrics(snapshot).sort((a, b) => a.name.localeCompare(b.name));
}

export function categoryChipLabels(): readonly MetricCategory[] {
  return CATEGORIES;
}

export function filterMetricRows(
  rows: MetricRow[],
  query: string,
  categories: Set<MetricCategory>,
): MetricRow[] {
  const q = query.trim().toLowerCase();
  return rows.filter((r) => {
    if (categories.size > 0 && !categories.has(r.category)) {
      return false;
    }
    if (!q) {
      return true;
    }
    return (
      r.name.toLowerCase().includes(q) ||
      r.value.toLowerCase().includes(q) ||
      r.category.toLowerCase().includes(q)
    );
  });
}