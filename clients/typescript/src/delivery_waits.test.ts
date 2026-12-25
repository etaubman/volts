import assert from "node:assert/strict";
import test from "node:test";
import { DeliveryWaitIndex } from "./delivery_waits.js";
import type { WireMessage } from "./types.js";

test("structured dispatch resolves matching waits without scanning unrelated buckets", () => {
  const index = new DeliveryWaitIndex();
  const hits: string[] = [];
  const register = (spec: { sid?: string; op?: string }) => {
    index.register(spec, {
      resolve: () => { hits.push(JSON.stringify(spec)); },
      reject: () => {},
      cleanup: () => {},
    });
  };
  for (let i = 0; i < 32; i += 1) {
    register({ sid: `s${i}`, op: "UPSERT" });
  }
  register({ op: "SNAPSHOT_END" });
  hits.length = 0;
  index.dispatch({ op: "UPSERT", sid: "s5" } as WireMessage);
  assert.deepEqual(hits, ['{"sid":"s5","op":"UPSERT"}']);
});

test("wildcard epoch and overlapping waits all resolve independently", () => {
  const index = new DeliveryWaitIndex();
  let wild = 0;
  let exact = 0;
  index.register({ sid: "book", op: "ROWS" }, {
    resolve: () => { wild += 1; },
    reject: () => {},
    cleanup: () => {},
  });
  index.register({ sid: "book", epoch: 2, op: "ROWS" }, {
    resolve: () => { exact += 1; },
    reject: () => {},
    cleanup: () => {},
  });
  index.dispatch({ op: "ROWS", sid: "book", epoch: 2 } as WireMessage);
  assert.equal(wild, 1);
  assert.equal(exact, 1);
});