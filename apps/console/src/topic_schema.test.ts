import { expect, it } from "vitest";
import { describeSchema } from "./topic_schema.js";

const reply = { op: "TOPIC_DESCRIPTION", topic: "orders", generation: "g1",
  schemaId: "orders.v1", schemaVersion: "1.0.0", schemaHash: "a".repeat(64),
  cut: { offset: "9007199254740993" } };

it("reports observed position, schema identity and fingerprint equivalence", () => {
  const same = describeSchema("orders", reply, reply.schemaHash);
  expect(same).toContain("9007199254740993");
  expect(same).toContain("orders.v1");
  expect(same).toContain("matches");
  expect(describeSchema("orders", reply, "b".repeat(64))).toContain("differs");
});

it("separates untyped topics from errors and incomplete descriptions", () => {
  expect(describeSchema("orders", { ...reply, schemaId: null, schemaVersion: null, schemaHash: null })).toContain("No declared");
  expect(describeSchema("orders", { ...reply, schemaHash: null })).toContain("Incomplete");
  expect(describeSchema("orders", { ...reply, cut: {} })).toContain("Missing");
  expect(describeSchema("other", reply)).toContain("Unexpected");
  expect(describeSchema("orders", { op: "ERROR", code: "DENIED" })).toContain("DENIED");
});
