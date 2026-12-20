import { describe, expect, it } from "vitest";
import { filterMetricRows, metricRowsFromSnapshot } from "./metrics_table.js";

describe("metricRowsFromSnapshot", () => {
  it("flattens nested instrumentation and categorizes", () => {
    const rows = metricRowsFromSnapshot({
      committed: 10,
      instrumentation: { queues: { depth: 2 } },
    });
    expect(rows.some((r) => r.name === "committed" && r.category === "Throughput")).toBe(
      true,
    );
    expect(
      rows.some((r) => r.name === "instrumentation.queues.depth" && r.category === "Subscriptions"),
    ).toBe(true);
  });

  it("filters by query and category", () => {
    const rows = metricRowsFromSnapshot({ committed: 1, rejected: 0 });
    const filtered = filterMetricRows(rows, "commit", new Set(["Throughput"]));
    expect(filtered).toHaveLength(1);
    expect(filtered[0].name).toBe("committed");
  });
});