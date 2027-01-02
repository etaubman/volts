import { expect, it } from "vitest";
import { OrderPin, observeOrder, renderComparison } from "./order_pin.js";

const image = {
  topic: "orders", sid: "a", epoch: 4, position: "9007199254740993", key: "abc",
  data: { price: "1.000", venue: null, desk: "unchanged", nested: { qty: 1 } },
};

it("compares exact observations and distinguishes null from absence", () => {
  const pin = new OrderPin(image);
  const diff = pin.compare({
    key: "abc", version: "3", data: { price: "1.010", desk: "unchanged", client: "<img>" },
  }, "9007199254740994");
  expect(diff.before.position).toBe(image.position);
  expect(diff.after.position).toBe("9007199254740994");
  expect(diff.changes).toContainEqual({ field: "venue", before: null, after: undefined });
  expect(JSON.stringify(diff)).not.toContain("unchanged");
  expect(renderComparison(diff)).toContain("absent");
  expect(renderComparison(diff)).not.toContain("<img>");
  expect(() => pin.compare({ key: "other", version: "1", data: {} }, "1")).toThrow();
});

it("distinguishes exits, deletes and missing history across epochs", () => {
  const pin = new OrderPin(image);
  const event = { op: "REMOVE", sid: "a", key: "abc", epoch: 4, offset: "101" };
  pin.observe({ ...event, epoch: 3, reason: "DELETE" });
  expect(pin.compare(undefined, "120").reason).toContain("unavailable");
  pin.observe({ ...event, reason: "FILTER_EXIT" });
  expect(pin.compare(undefined, "120")).toMatchObject({ reason: "Filter exit", after: { position: "101" } });
  pin.observe({ ...event, reason: "DELETE" });
  expect(pin.compare(undefined, "121").reason).toBe("Deleted");
  pin.observe({ ...event, op: "UPSERT" });
  expect(pin.compare(undefined, "122").reason).toContain("unavailable");
});

it("requires full rows and caps retained UTF-8 bytes across both images", () => {
  const msg = { key: "abc", sid: "a", epoch: 4, data: { text: "€".repeat(200000) } };
  expect(observeOrder({ ...msg, op: "DELTA" }, "orders")).toBeUndefined();
  expect(observeOrder({ ...msg, op: "UPSERT", partial: true }, "orders")).toBeUndefined();
  const pin = new OrderPin(observeOrder({ ...msg, op: "UPSERT" }, "orders")!);
  expect(() => pin.compare({ ...msg, version: "2" }, "10")).toThrow(/1 MiB/);
  expect(pin.comparison).toBeUndefined();
  expect(() => new OrderPin({ ...image, data: { text: "€".repeat(400000) } })).toThrow();
});
