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

test("SNAPSHOT_END swaps staging maps without copying row references", () => {
  const epoch = new SnapshotEpoch();
  epoch.apply({ op: "SNAPSHOT_BEGIN", epoch: 1 } as never);
  const row = { key: "A", version: "1", data: { qty: "1" } };
  epoch.apply({ op: "ROWS", epoch: 1, rows: [row] } as never);
  epoch.apply({ op: "SNAPSHOT_END", epoch: 1 } as never);
  const before = epoch.rows;
  row.data.qty = "2";
  assert.equal(epoch.rows.get("A")?.data.qty, "2");
  epoch.apply({ op: "SNAPSHOT_BEGIN", epoch: 2 } as never);
  epoch.apply({ op: "ROWS", epoch: 2, rows: [{ key: "B", version: "3", data: {} }] } as never);
  epoch.apply({ op: "SNAPSHOT_END", epoch: 2 } as never);
  assert.equal(before.size, 1);
  assert.equal(before.get("A")?.data.qty, "2");
  assert.equal(epoch.rows.get("B")?.version, "3");
});

test("abandoned staging never alters the published view", () => {
  const epoch = new SnapshotEpoch();
  epoch.apply({ op: "SNAPSHOT_BEGIN", epoch: 1 } as never);
  epoch.apply({ op: "ROWS", epoch: 1, rows: [{ key: "A", version: "1", data: {} }] } as never);
  epoch.apply({ op: "SNAPSHOT_END", epoch: 1 } as never);
  epoch.apply({ op: "SNAPSHOT_BEGIN", epoch: 2 } as never);
  epoch.apply({ op: "ROWS", epoch: 2, rows: [{ key: "B", version: "2", data: {} }] } as never);
  epoch.apply({ op: "SNAPSHOT_BEGIN", epoch: 3 } as never);
  assert.equal(epoch.isComplete(), false);
  assert.equal(epoch.rows.get("A")?.key, "A");
  epoch.apply({ op: "ROWS", epoch: 3, rows: [{ key: "C", version: "3", data: {} }] } as never);
  epoch.apply({ op: "SNAPSHOT_END", epoch: 3 } as never);
  assert.equal(epoch.rows.get("C")?.key, "C");
  assert.equal(epoch.rows.has("B"), false);
});