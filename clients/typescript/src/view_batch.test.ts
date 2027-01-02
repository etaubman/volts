import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { QueryStore, type Client, type WireMessage } from "./index.js";
import {
  replayViewBatchCase,
  viewBatchNegotiated,
  ViewBatchReducer,
  type ViewBatchBase,
} from "./view_batch.js";

const fixtures = JSON.parse(
  readFileSync(
    join(dirname(fileURLToPath(import.meta.url)), "../../../fixtures/dx/view-batch.json"),
    "utf8",
  ),
) as {
  base: ViewBatchBase;
  cases: Array<{
    id: string;
    frames: Array<Record<string, unknown>>;
    expected: "commit" | "invalidate";
    expectedVisibleKeys: string[];
  }>;
};

test("echoed capability without a positive extensions entry is not negotiation", () => {
  assert.equal(viewBatchNegotiated({ capabilities: ["dx_view_batch_v1"] }), false);
  assert.equal(viewBatchNegotiated({ extensions: {} }), false);
  assert.equal(viewBatchNegotiated({ extensions: { dx_view_batch_v1: { version: 2 } } }), false);
  assert.equal(viewBatchNegotiated({ extensions: { dx_view_batch_v1: { version: 1 } } }), true);
});

test("unnegotiated QUERY_DIFF_BATCH is refused and keeps the last complete window", () => {
  const result = replayViewBatchCase(fixtures.base, fixtures.cases[0]!.frames, false);
  assert.equal(result.outcome, "invalidate");
  assert.deepEqual(result.keys, ["A", "B"]);
  assert.equal(result.checkpoint, "100");
});

test("frozen batch fixtures commit or invalidate without a partial window", () => {
  for (const item of fixtures.cases) {
    const timeout = item.id === "incomplete-timeout";
    const result = replayViewBatchCase(fixtures.base, item.frames, true, timeout);
    assert.equal(result.outcome, item.expected, item.id);
    assert.deepEqual(result.keys, item.expectedVisibleKeys, item.id);
    if (item.expected === "commit") assert.equal(result.checkpoint, "103", item.id);
    else assert.equal(result.checkpoint, "100", item.id);
  }
});

test("a two-part group stays private until the last part", () => {
  const item = fixtures.cases.find((entry) => entry.id === "valid-two-parts")!;
  const reducer = new ViewBatchReducer(fixtures.base, true);
  assert.equal(reducer.apply(item.frames[0]!), "staged");
  assert.deepEqual(reducer.visibleKeys(), ["A", "B"]);
  assert.equal(reducer.checkpoint, "100");
  assert.equal(reducer.apply(item.frames[1]!), "commit");
  assert.deepEqual(reducer.visibleKeys(), ["B", "C"]);
});

test("QueryStore still treats ROWS as snapshot-only and rejects unnegotiated batches", async () => {
  let route: ((msg: WireMessage) => void) | undefined;
  const send = (raw: object) => route?.({ sid: "screen", epoch: 5, ...raw } as WireMessage);
  const client = {
    session: {
      onData(cb: typeof route) {
        route = cb;
        return () => {
          route = undefined;
        };
      },
      onDisconnect() {
        return () => {};
      },
      async unsubscribe() {},
    },
    supports: () => true,
    request: async (_: string, msg: WireMessage) => {
      const accepted = { op: "ACCEPTED", epoch: 5, sid: "screen", queryRevision: 1 };
      send(accepted);
      return accepted;
    },
  };
  const store = await new QueryStore(client as unknown as Client, "orders", "screen", (row) => row).start(
    "SUBSCRIBE_QUERY",
    {},
  );
  const cut = { offset: "2", topic: "orders", partition: "0", generation: "g" };
  send({ op: "SNAPSHOT_BEGIN", queryRevision: 1, dseq: "1", cut });
  send({ op: "ROWS", queryRevision: 1, dseq: "2", cut, rows: [{ key: "A", version: "1", data: { qty: 1 } }] });
  send({ op: "SNAPSHOT_END", queryRevision: 1, dseq: "3", cut, count: 1 });
  assert.equal(store.read().state, "live");
  send({
    op: "QUERY_DIFF_BATCH",
    queryRevision: 1,
    dseq: "4",
    cut,
    group: "4",
    part: 0,
    parts: 1,
    count: 1,
    removes: [],
    upserts: [],
    moves: [],
  });
  assert.equal(store.read().state, "stale");
  assert.equal(store.read().rows.length, 0);
});

test("QueryStore refuses QUERY_DIFF_BATCH when the capability is not positively negotiated", async () => {
  let route: ((msg: WireMessage) => void) | undefined;
  const send = (raw: object) => route?.({ sid: "screen", epoch: 5, ...raw } as WireMessage);
  const client = {
    session: {
      onData(cb: typeof route) {
        route = cb;
        return () => {
          route = undefined;
        };
      },
      onDisconnect() {
        return () => {};
      },
      async unsubscribe() {},
    },
    supports: (name: string) => name !== "dx_view_batch_v1",
    request: async () => {
      const accepted = { op: "ACCEPTED", epoch: 5, sid: "screen", queryRevision: 1 };
      send(accepted);
      return accepted;
    },
  };
  const store = await new QueryStore(client as unknown as Client, "orders", "screen", (row) => row).start(
    "SUBSCRIBE_QUERY",
    {},
  );
  const cut = { offset: "2", topic: "orders", partition: "0", generation: "g" };
  send({ op: "SNAPSHOT_BEGIN", queryRevision: 1, dseq: "1", cut });
  send({ op: "ROWS", queryRevision: 1, dseq: "2", cut, rows: [{ key: "A", version: "1", data: { qty: 1 } }] });
  send({ op: "SNAPSHOT_END", queryRevision: 1, dseq: "3", cut, count: 1 });
  send({
    op: "QUERY_DIFF_BATCH",
    queryRevision: 1,
    fromRevision: 1,
    toRevision: 1,
    dseq: "4",
    baseOffset: "2",
    cut: { ...cut, offset: "3" },
    sourceCut: [{ ...cut, offset: "3" }],
    group: "4",
    part: 0,
    parts: 1,
    count: 1,
    removes: [],
    upserts: [{ key: "A", rank: 0, version: "3", data: { qty: 2 } }],
    moves: [],
  });
  assert.equal(store.read().state, "stale");
  assert.equal(store.read().rows.length, 0);
});
