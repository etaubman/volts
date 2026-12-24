import { describe, expect, it } from "vitest";
import {
  buildOverviewTapeRows,
  mergeOverviewTopics,
  overviewTapeCells,
  overviewTopicCells,
  sortOverviewTopics,
} from "./overview_live.js";

describe("overview live tables", () => {
  it("merges monitor topics with msg/s counters", () => {
    const rows = mergeOverviewTopics(
      [{ topic: "orders", sowRecords: 12, subscriptions: 2 }],
      new Map([["orders", 50], ["fills", 3]]),
      new Map(),
    );
    expect(rows).toHaveLength(2);
    const orders = rows.find((r) => r.topic === "orders");
    expect(orders?.msgps).toBe(50);
    expect(orders?.sow).toBe(12);
  });

  it("sorts topics by msgps descending", () => {
    const rows = mergeOverviewTopics(
      [],
      new Map([
        ["b", 1],
        ["a", 9],
      ]),
      new Map(),
    );
    const sorted = sortOverviewTopics(rows, "msgps", "desc");
    expect(sorted[0]?.topic).toBe("a");
  });

  it("builds tape rows with stable keys and escaped cells", () => {
    const built = buildOverviewTapeRows(
      [
        {
          t: 1,
          op: "UPSERT",
          topic: "orders",
          key: '<x>',
          summary: "a=b",
          raw: { offset: 7 },
        },
      ],
      10,
    );
    expect(built[0]?.rowKey).toBe("1:<x>:UPSERT");
    const cells = overviewTapeCells(built[0]!);
    expect(cells.join("")).toContain("&lt;x&gt;");
    const topicCells = overviewTopicCells({ topic: "t", msgps: 1, sow: 2, subs: 0, drops: 0 }, {
      sparkSamples: [1, 2],
      maxMsgps: 5,
      maxDrops: 1,
    }).join("");
    expect(topicCells).toContain("status-dot");
    expect(topicCells).toContain("inline-spark");
    expect(topicCells).not.toContain("<x>");
  });
});