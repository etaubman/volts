import test from "node:test";
import assert from "node:assert/strict";
import { VersionedSnapshotEpoch } from "./versioned_reducer.js";

test("version gap pauses until FETCH_KEY", () => {
  const epoch = new VersionedSnapshotEpoch();
  epoch.apply({ op: "SNAPSHOT_BEGIN", epoch: 1, cut: { "0": "0" } });
  epoch.apply({
    op: "ROWS",
    epoch: 1,
    rows: [{ key: "K", version: "41", data: { filled: "1" } }],
  });
  epoch.apply({ op: "SNAPSHOT_END", epoch: 1, cut: { "0": "0" }, count: "1" });

  epoch.apply({
    op: "UPSERT",
    sid: "s",
    epoch: 1,
    key: "K",
    version: "43",
    data: { filled: "43" },
  });
  assert.equal(epoch.isPaused("K"), true);
  assert.equal(epoch.pendingCount("K"), 1);

  epoch.apply({
    op: "FETCH_KEY",
    key: "K",
    version: "42",
    data: { filled: "42" },
  });
  assert.equal(epoch.isPaused("K"), false);
  assert.equal(epoch.rows.get("K")?.version, "43");
  assert.equal(epoch.pendingCount("K"), 0);
});