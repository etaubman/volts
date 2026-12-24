import { describe, expect, it } from "vitest";
import { subscriberRowsFromAdminStats } from "./subscribers.js";

describe("subscriberRowsFromAdminStats", () => {
  it("flattens topic subscription rows", () => {
    const rows = subscriberRowsFromAdminStats({
      topics: [
        {
          topic: "orders",
          subscriptions: [
            {
              sid: "s1",
              queueDepth: 2,
              queueCapacity: 64,
              slowClient: { policy: "drop_newest", disconnected: false, heldBytes: 100 },
              dropped: 0,
            },
          ],
        },
      ],
    });
    expect(rows).toHaveLength(1);
    expect(rows[0]?.topic).toBe("orders");
    expect(rows[0]?.queueDepth).toBe(2);
  });
});