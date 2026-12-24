import { describe, expect, it } from "vitest";
import { queueMonitorRows } from "./queue_rows.js";

describe("queueMonitorRows", () => {
  it("includes DLQ and partition stats", () => {
    const rows = queueMonitorRows({
      dlqLen: 2,
      stats: { work: { depth: 5, inflight: 1 } },
    });
    expect(rows.some((r) => r.name === "dead_letter_queue")).toBe(true);
    expect(rows.find((r) => r.name === "work")?.depth).toBe("5");
  });
});