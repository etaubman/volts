import assert from "node:assert/strict";
import { test } from "node:test";
import { AuthoritativeStore } from "./reducer.js";

test("deduplicates identical offsets", () => {
  const store = new AuthoritativeStore();
  store.ingest({ op: "UPSERT", sid: "s1", offset: "5", key: "K1", version: "5", data: {} });
  store.ingest({ op: "UPSERT", sid: "s1", offset: "5", key: "K1", version: "5", data: {} });
  assert.equal(store.getStats().duplicateFrames, 1);
  assert.equal(store.getStats().sdkApplied, 1n);
});