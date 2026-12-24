import assert from "node:assert/strict";
import test from "node:test";
import {
  asBigInt, AuthoritativeStore, evaluateHealth, InspectorRing, parseFrame,
  SnapshotEpoch, VersionedSnapshotEpoch, type LinkHealth,
} from "./index.js";

test("wire parsing preserves large integers and rejects malformed operations", () => {
  const value = parseFrame('{"op":"PROGRESS","offset":"18446744073709551615"}');
  assert.equal(asBigInt(value.offset), (1n << 64n) - 1n);
  assert.equal(asBigInt(value.dseq), undefined);
  assert.throws(() => asBigInt("1.5"), SyntaxError);
  assert.throws(() => parseFrame("{"), SyntaxError);
  for (const raw of ["null", "[]", "{}", '{"op":""}', '{"op":false}']) {
    assert.throws(() => parseFrame(raw), /INVALID_FRAME/);
  }
});

test("frozen inspector rows survive live evictions and filtered rows consume no space", () => {
  const ring = new InspectorRing(2);
  const row = (key: string) => ({ key, data: {}, version: key });
  assert.equal(ring.viewport, null);
  ring.push(row("1"), true);
  ring.push(row("2"), true);
  ring.push(row("hidden"), false);
  ring.freeze(1);
  ring.push(row("3"), true);
  assert.deepEqual(ring.live, [row("2"), row("3")]);
  assert.deepEqual(ring.viewport, [row("1")]);
  ring.freeze(99);
  assert.deepEqual(ring.viewport, ring.live);
  ring.freeze(0);
  assert.deepEqual(ring.viewport, []);
});

test("invalid inspector capacities are rejected before eviction, zero stores nothing", () => {
  for (const capacity of [-1, 1.5, NaN, Infinity]) {
    assert.throws(() => new InspectorRing(capacity), RangeError);
  }
  const ring = new InspectorRing(0);
  ring.push({ key: "A", version: "1", data: {} }, true);
  assert.deepEqual(ring.live, []);
});

test("progress and link deadlines are independent and do not reopen terminal feeds", () => {
  const health: LinkHealth = {
    feedState: "live", lastProgressMs: 20, lastHeartbeatMs: 10, generation: "g1",
  };
  assert.deepEqual(evaluateHealth(3519, health), health);
  assert.equal(evaluateHealth(3520, health).feedState, "stale");
  assert.equal(evaluateHealth(6509, health).feedState, "stale");
  assert.equal(evaluateHealth(6510, { ...health, lastProgressMs: 6510 }).feedState, "gap");
  assert.equal(evaluateHealth(6510, health).feedState, "gap");
  assert.equal(health.feedState, "live");
  for (const feedState of ["closed", "denied", "gap"] as const) {
    assert.equal(evaluateHealth(6510, { ...health, feedState }).feedState, feedState);
  }
});

test("offset deduplication is subscription-local and replay cannot roll back a newer row", () => {
  const store = new AuthoritativeStore();
  store.ingest({ op: "SNAPSHOT_BEGIN", epoch: 1 });
  store.ingest({ op: "SNAPSHOT_END", epoch: 1 });
  const first = { op: "UPSERT", key: "A", offset: "3", version: "3" };
  store.ingest(first);
  store.ingest({ ...first, offset: "4", version: "4" });
  store.ingest(first);
  store.ingest({ op: "PROGRESS", sid: "other", through: { "0": "3" } });
  assert.equal(store.subscription("default").rows.get("A")?.version, "4");
  const stats = store.getStats();
  assert.equal(stats.committedRevision, 3n);
  assert.equal(stats.appliedOffsets.size, 3);
  assert.equal(stats.sdkApplied, 3n);
  assert.equal(stats.duplicateFrames, 1);
});

test("identical offsets in different partitions or fresh epochs remain independent", () => {
  const store = new AuthoritativeStore();
  const frame = { op: "UPSERT", sid: "book", offset: "5", key: "A", version: "5" };
  for (const epoch of [1, 2]) {
    store.ingest({ op: "SNAPSHOT_BEGIN", sid: "book", epoch });
    store.ingest({ op: "SNAPSHOT_END", sid: "book", epoch });
    store.ingest({ ...frame, epoch: epoch - 1, p: 0, key: "stale" });
    store.ingest({ ...frame, epoch, p: 0 });
    store.ingest({ ...frame, epoch, p: 1, key: "B" });
    assert.deepEqual([...store.subscription("book").rows.keys()], ["A", "B"]);
  }
  assert.equal(store.getStats().sdkApplied, 4n);
  assert.equal(store.getStats().duplicateFrames, 0);
});

test("a replay boundary cannot suppress the last data frame at its advertised offset", () => {
  const store = new AuthoritativeStore();
  store.ingest({ op: "SNAPSHOT_BEGIN", epoch: 1 });
  store.ingest({ op: "SNAPSHOT_END", epoch: 1 });
  store.ingest({ op: "REPLAY_BEGIN", epoch: 1, through: { "0": "7" } });
  store.ingest({ op: "UPSERT", epoch: 1, key: "K", offset: "7", version: "7" });
  assert.equal(store.subscription("default").rows.get("K")?.version, "7");
  assert.equal(store.getStats().duplicateFrames, 0);
});

test("new snapshot replaces the old view atomically and carries its own cut", () => {
  const book = new SnapshotEpoch();
  book.apply({ op: "SNAPSHOT_BEGIN", epoch: 1, cut: { "0": "5" } });
  const cut = book.snapshotCut();
  cut["0"] = "0";
  assert.equal(book.snapshotCut()["0"], "5");
  book.apply({ op: "ROWS", epoch: 1 });
  book.apply({ op: "SNAPSHOT_END", epoch: 1 });
  book.apply({ op: "UPSERT" });
  book.apply({ op: "UPSERT", key: "A" });
  assert.deepEqual(book.rows.get("A"), { key: "A", version: "", data: {} });
  book.apply({ op: "REMOVE" });
  book.apply({ op: "SNAPSHOT_BEGIN", epoch: 2 });
  book.apply({ op: "ROWS", epoch: 2, rows: [
    { key: "", version: "1", data: {} },
    { key: "B", version: "7", data: {} },
  ] });
  assert.deepEqual([...book.rows.keys()], ["A"]);
  assert.deepEqual(book.snapshotCut(), {});
  book.apply({ op: "SNAPSHOT_END", epoch: 2, count: "1" });
  assert.deepEqual([...book.rows.keys()], ["B"]);
  book.apply({ op: "REMOVE", key: "B" });
  assert.equal(book.rows.size, 0);
});

for (const Epoch of [SnapshotEpoch, VersionedSnapshotEpoch]) {
  test(Epoch.name + " fences stale deliveries and ignores duplicate snapshot completion", () => {
    const book = new Epoch();
    book.apply({ op: "SNAPSHOT_BEGIN", epoch: 3, dseq: "1" });
    book.apply({ op: "ROWS", epoch: 2, dseq: "90", rows: [{ key: "stale", version: "6", data: {} }] });
    book.apply({ op: "SNAPSHOT_END", epoch: 2, dseq: "91" });
    assert.equal(book.isComplete(), false);
    book.apply({ op: "SNAPSHOT_END", epoch: 3, dseq: "2" });
    book.apply({ op: "UPSERT", epoch: 3, key: "A", version: "7", dseq: "3" });
    book.apply({ op: "SNAPSHOT_END", epoch: 3 });
    book.apply({ op: "REMOVE", epoch: 2, key: "A", dseq: "92", offset: "8" });
    book.apply({ op: "UPSERT", epoch: 2, key: "B", dseq: "93", version: "9" });
    assert.deepEqual([...book.rows.keys()], ["A"]);
    if (book instanceof VersionedSnapshotEpoch) {
      assert.equal(book.needsResync(), false);
    }
  });
}
