import { describe, expect, it } from "vitest";
import { formatUs, parseMonitorSnapshot, slowDropTotal } from "./telemetry.js";

describe("telemetry", () => {
  it("parses camelCase monitor snapshot", () => {
    const mon = parseMonitorSnapshot({
      activeSubscribers: 2,
      latencyUs: { ingressP99: 1500 },
      sowTopics: [{ topic: "orders", sowRecords: 10, subscriptions: 1 }],
      counters: { slowClients: { droppedNewest: 1, droppedOldest: 2 } },
    });
    expect(mon.activeSubscribers).toBe(2);
    expect(mon.sowTopics?.[0]?.topic).toBe("orders");
    expect(slowDropTotal(mon)).toBe(3);
  });

  it("parses snake_case fields", () => {
    const mon = parseMonitorSnapshot({
      active_subscribers: 5,
      sow_topics: [{ topic: "trades", sow_records: 0, subscriptions: 0 }],
    });
    expect(mon.activeSubscribers).toBe(5);
  });

  it("formatUs", () => {
    expect(formatUs(500)).toBe("500 µs");
    expect(formatUs(2500)).toBe("2.50 ms");
  });
});