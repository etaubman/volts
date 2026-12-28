import test from "node:test";
import assert from "node:assert/strict";
import { VersionedSnapshotEpoch, type RepairRequest } from "./versioned_reducer.js";
import type { WireMessage } from "./types.js";

function opened(
  rows: { key: string; version: string; data: Record<string, string> }[] = [],
  opts: ConstructorParameters<typeof VersionedSnapshotEpoch>[0] = {},
): { epoch: VersionedSnapshotEpoch; repairs: RepairRequest[]; next: () => string } {
  const repairs: RepairRequest[] = [];
  const epoch = new VersionedSnapshotEpoch({ ...opts, onRepair: (r) => repairs.push(r) });
  let dseq = 1;
  epoch.apply({ op: "SNAPSHOT_BEGIN", epoch: 1, dseq: String(dseq), cut: { "0": "0" } });
  epoch.apply({ op: "ROWS", epoch: 1, dseq: String(++dseq), rows });
  epoch.apply({ op: "SNAPSHOT_END", epoch: 1, dseq: String(++dseq), count: String(rows.length) });
  return { epoch, repairs, next: () => String(++dseq) };
}

function upsert(key: string, version: number, data: Record<string, string>, dseq?: string): WireMessage {
  return { op: "UPSERT", sid: "s", key, version: String(version), dseq, data };
}

function delta(key: string, version: number, prev: number, data: Record<string, string>, dseq?: string): WireMessage {
  return { op: "UPSERT", sid: "s", key, version: String(version), prev: String(prev), delta: true, dseq, data };
}

test("interleaved keys converge through 10,000 updates with no pauses", () => {
  const { epoch, repairs, next } = opened();
  const last: Record<string, number> = {};
  for (let v = 1; v <= 10_000; v += 1) {
    const key = v % 2 === 1 ? "A" : "B";
    const prev = last[key];
    const frame =
      prev === undefined
        ? upsert(key, v, { n: String(v), side: key }, next())
        : delta(key, v, prev, { n: String(v) }, next());
    epoch.apply(frame);
    last[key] = v;
  }
  assert.equal(epoch.rows.get("A")?.version, "9999");
  assert.equal(epoch.rows.get("B")?.version, "10000");
  assert.deepEqual(epoch.rows.get("A")?.data, { n: "9999", side: "A" });
  assert.deepEqual(epoch.rows.get("B")?.data, { n: "10000", side: "B" });
  assert.equal(epoch.pendingCount("A"), 0);
  assert.equal(epoch.pendingCount("B"), 0);
  assert.equal(epoch.isPaused("A") || epoch.isPaused("B"), false);
  assert.deepEqual(repairs, []);
  const s = epoch.stats();
  assert.equal(s.applied, 10_000);
  assert.equal(s.pendingFrames + s.pendingBytes + s.gaps + s.stale, 0);
});

test("filtered and conflated full upserts skip versions without pausing", () => {
  const { epoch, repairs, next } = opened([{ key: "K", version: "41", data: { px: "1" } }]);
  epoch.apply(upsert("K", 97, { px: "2" }, next()));
  epoch.apply(upsert("K", 4_000, { px: "3" }, next()));
  assert.equal(epoch.rows.get("K")?.version, "4000");
  assert.equal(epoch.isPaused("K"), false);
  assert.deepEqual(repairs, []);
});

test("a delta whose predecessor is missing pauses the key and asks for one repair", () => {
  const { epoch, repairs } = opened([{ key: "K", version: "41", data: { filled: "1", px: "9" } }]);
  // No dseq on these frames: the prev check alone catches the lost delta at 42.
  epoch.apply(delta("K", 43, 42, { filled: "43" }));
  epoch.apply(delta("K", 44, 43, { filled: "44" }));
  assert.equal(epoch.isPaused("K"), true);
  assert.equal(epoch.pendingCount("K"), 2);
  assert.equal(epoch.rows.get("K")?.version, "41");
  assert.deepEqual(repairs, [{ kind: "key", key: "K", have: "41" }]);

  epoch.apply({ op: "FETCH_KEY", key: "K", version: "42", data: { filled: "42", px: "9" } });
  assert.equal(epoch.isPaused("K"), false);
  assert.equal(epoch.pendingCount("K"), 0);
  assert.equal(epoch.rows.get("K")?.version, "44");
  assert.deepEqual(epoch.rows.get("K")?.data, { filled: "44", px: "9" });
  assert.equal(epoch.stats().pendingBytes, 0);
  assert.equal(repairs.length, 1, "exactly one repair");
});

test("a repair that still leaves a hole escalates to one resync", () => {
  const { epoch, repairs } = opened([{ key: "K", version: "10", data: {} }]);
  epoch.apply(delta("K", 30, 20, { a: "1" }));
  epoch.apply({ op: "FETCH_KEY", key: "K", version: "15", data: {} });
  assert.deepEqual(
    repairs.map((r) => r.kind),
    ["key", "resync"],
  );
  assert.equal(epoch.needsResync(), true);
  assert.equal(epoch.isPaused("K"), true);
});

test("stale and duplicate frames are rejected", () => {
  const { epoch, next } = opened([{ key: "K", version: "50", data: { v: "50" } }]);
  epoch.apply(upsert("K", 49, { v: "49" }, next()));
  epoch.apply(upsert("K", 50, { v: "50-again" }, next()));
  epoch.apply({ op: "REMOVE", sid: "s", key: "K", offset: "45", dseq: next() });
  assert.deepEqual(epoch.rows.get("K")?.data, { v: "50" });
  const d = next();
  epoch.apply(upsert("K", 60, { v: "60" }, d));
  epoch.apply(upsert("K", 70, { v: "70" }, d));
  assert.equal(epoch.rows.get("K")?.version, "60");
  const s = epoch.stats();
  assert.equal(s.stale, 3);
  assert.equal(s.duplicates, 1);
  // A repair older than the row does not roll it back.
  epoch.apply({ op: "FETCH_KEY", key: "K", version: "55", data: { v: "55" } });
  assert.equal(epoch.rows.get("K")?.version, "60");
});

test("a removed key rejects stale upserts", () => {
  const { epoch, next } = opened([{ key: "K", version: "5", data: {} }]);
  epoch.apply({ op: "REMOVE", sid: "s", key: "K", offset: "9", dseq: next() });
  epoch.apply(upsert("K", 7, { late: "1" }, next()));
  assert.equal(epoch.rows.has("K"), false);
  assert.equal(epoch.stats().stale, 1);
});

test("a dseq gap asks for exactly one resync", () => {
  const { epoch, repairs, next } = opened([{ key: "A", version: "1", data: {} }]);
  epoch.apply(upsert("A", 2, {}, next()));
  next(); // lost frame
  epoch.apply(delta("A", 5, 4, {}, next()));
  epoch.apply(upsert("B", 6, {}, next()));
  next();
  epoch.apply(upsert("B", 8, {}, next()));
  assert.deepEqual(repairs.map((r) => r.kind), ["resync"]);
  assert.equal(epoch.stats().gaps, 2);
  assert.equal(epoch.needsResync(), true);
  assert.equal(epoch.isPaused("A"), true, "the hole in A's deltas still pauses it");
  // The resync's new snapshot clears every pause and pending frame.
  epoch.apply({ op: "SNAPSHOT_BEGIN", epoch: 2, dseq: "1", cut: {} });
  epoch.apply({ op: "ROWS", epoch: 2, dseq: "2", rows: [{ key: "A", version: "5", data: {} }] });
  epoch.apply({ op: "SNAPSHOT_END", epoch: 2, dseq: "3", count: "1" });
  assert.equal(epoch.needsResync(), false);
  assert.equal(epoch.isPaused("A"), false);
  assert.equal(epoch.stats().pendingFrames, 0);
});

test("pending frames are byte-bounded and overflow asks for a resync", () => {
  const { epoch, repairs } = opened([{ key: "K", version: "1", data: {} }], { maxPendingBytes: 2_048 });
  const pad = "x".repeat(200);
  let prev = 2;
  for (let v = 3; v < 40; v += 1) {
    epoch.apply(delta("K", v, prev, { pad }));
    prev = v;
    assert.ok(epoch.stats().pendingBytes <= 2_048);
  }
  assert.deepEqual(repairs.map((r) => r.kind), ["key", "resync"]);
  const s = epoch.stats();
  assert.equal(s.overflows, 1);
  assert.equal(epoch.needsResync(), true);
});

test("non-data progress advances delivery sequence, bad keys cannot change the view", () => {
  const { epoch, next } = opened();
  epoch.apply({ op: "PROGRESS", dseq: next(), through: { "0": "88" } });
  epoch.apply({ op: "UPSERT", dseq: next() });
  epoch.apply({ op: "FETCH_KEY", version: "3" });
  epoch.apply({ op: "UPSERT", key: "A", version: 88, dseq: next() });
  epoch.apply({ op: "UPSERT", key: "A", delta: true, prev: 88n, version: 89, dseq: next() });
  assert.deepEqual([...epoch.rows.values()], [{ key: "A", version: "89", data: {} }]);
  assert.equal(epoch.stats().gaps, 0);
});

test("a repair tombstone discards older held deltas, then a new image restores the key", () => {
  const { epoch, repairs } = opened();
  epoch.apply(delta("A", 8, 7, { qty: "9" }));
  assert.deepEqual(repairs, [{ kind: "key", key: "A", have: undefined }]);
  epoch.apply({ op: "FETCH_KEY", key: "A", version: 9, removed: true });
  assert.equal(epoch.isPaused("A"), false);
  assert.equal(epoch.rows.size, 0);
  assert.equal(epoch.stats().stale, 1);
  epoch.apply({ op: "FETCH_KEY", key: "A", version: 10 });
  assert.deepEqual(epoch.rows.get("A"), { key: "A", version: "10", data: {} });
  assert.equal(epoch.pendingCount("A"), 0);
});

test("a failed key repair never applies queued successors across a hole", () => {
  const { epoch, repairs } = opened();
  epoch.apply(delta("A", 5, 4, { qty: "1" }));
  epoch.apply(upsert("A", 6, { qty: "2" }));
  epoch.apply({ op: "FETCH_KEY", key: "A", version: "3" });
  assert.deepEqual(repairs.map((req) => req.kind), ["key", "resync"]);
  assert.equal(epoch.rows.get("A")?.version, "3");
  assert.equal(epoch.needsResync(), true);
});

test("snapshot and live rows without versions are readable but cannot anchor a delta", () => {
  const { epoch, repairs } = opened([{ key: "A", version: "", data: {} }]);
  epoch.apply({ op: "UPSERT", key: "A", data: { qty: "1" } });
  assert.equal(epoch.rows.get("A")?.version, "");
  epoch.apply({ op: "UPSERT", delta: true, key: "A", data: { qty: "2" } });
  assert.equal(epoch.isPaused("A"), true);
  assert.deepEqual(repairs, [{ kind: "key", key: "A", have: undefined }]);
});

test("the pending byte limit counts the UTF-8 wire size", () => {
  const held = delta("A", 8, 7, { source: "東京" });
  const bytes = new TextEncoder().encode(JSON.stringify(held)).length;
  const exact = opened([], { maxPendingBytes: bytes });
  exact.epoch.apply({ ...held, prev: 7n });
  assert.equal(exact.epoch.stats().pendingBytes, bytes);
  const short = opened([], { maxPendingBytes: bytes - 1 });
  short.epoch.apply(held);
  assert.deepEqual(short.repairs.map((r) => r.kind), ["resync"]);
  assert.equal(short.epoch.stats().pendingBytes, 0);
});

test("snapshot versions stage with duplicate keys and publish without rescanning live", () => {
  const epoch = new VersionedSnapshotEpoch();
  let dseq = 0;
  epoch.apply({ op: "SNAPSHOT_BEGIN", epoch: 1, dseq: String(++dseq), cut: {} });
  epoch.apply({
    op: "ROWS",
    epoch: 1,
    dseq: String(++dseq),
    rows: [
      { key: "A", version: "1", data: {} },
      { key: "A", version: "2", data: {} },
    ],
  });
  epoch.apply({ op: "SNAPSHOT_END", epoch: 1, dseq: String(++dseq), count: "1" });
  assert.equal(epoch.rows.get("A")?.version, "2");
  epoch.apply({ op: "UPSERT", key: "A", version: "3", dseq: String(++dseq), data: {} });
  assert.equal(epoch.rows.get("A")?.version, "3");
});
