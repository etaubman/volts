import test from "node:test";
import assert from "node:assert/strict";
import { SnapshotEpoch } from "./snapshot_epoch.js";

test("snapshot epoch exposes rows atomically at SNAPSHOT_END", () => {
  const epoch = new SnapshotEpoch();
  epoch.apply({
    op: "SNAPSHOT_BEGIN",
    epoch: 2,
    cut: { "0": "100" },
  } as never);
  epoch.apply({
    op: "ROWS",
    epoch: 2,
    rows: [{ key: "A", version: "1", data: {} }],
  } as never);
  assert.equal(epoch.isComplete(), false);
  epoch.apply({
    op: "SNAPSHOT_END",
    epoch: 2,
    count: "1",
  } as never);
  assert.equal(epoch.isComplete(), true);
  assert.equal(epoch.rows.size, 1);
  epoch.apply({
    op: "UPSERT",
    key: "B",
    version: "2",
    data: { orderId: "B" },
  } as never);
  assert.equal(epoch.rows.size, 2);
});