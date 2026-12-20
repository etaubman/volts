import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import test from "node:test";

import { decodeBinaryFrame, decodeGoldenWelcomePayload, HEADER_LEN } from "./binary.js";

const root = join(dirname(fileURLToPath(import.meta.url)), "../../..");

test("golden binary frame splits and large integers", () => {
  const goldenPath = join(root, "fixtures/binary/golden-welcome.bin");
  const golden = new Uint8Array(readFileSync(goldenPath));
  assert.ok(golden.length >= HEADER_LEN);

  for (let split = 0; split <= golden.length; split += 1) {
    const part = golden.slice(0, split);
    const r = decodeBinaryFrame(part);
    if (split < golden.length) {
      assert.equal(r.kind, "need");
    } else {
      assert.equal(r.kind, "complete");
      if (r.kind === "complete") {
        assert.equal(r.header.correlation, 42n);
        assert.equal(r.header.ingestNs, 9007199254740993n);
        const body = decodeGoldenWelcomePayload(r.payload);
        assert.equal(body.op, "WELCOME");
        assert.equal(body.sessionId, "bin-fixture");
      }
    }
  }

  const concat = new Uint8Array(golden.length * 2);
  concat.set(golden, 0);
  concat.set(golden, golden.length);
  const first = decodeBinaryFrame(concat);
  assert.equal(first.kind, "complete");
  if (first.kind === "complete") {
    const rest = concat.slice(first.consumed);
    const second = decodeBinaryFrame(rest);
    assert.equal(second.kind, "complete");
  }
});