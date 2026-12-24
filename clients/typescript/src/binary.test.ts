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

test("malformed headers and extension lengths cannot read into the next frame", () => {
  const bytes = new Uint8Array(80);
  const view = new DataView(bytes.buffer);
  bytes[4] = 1;
  view.setUint32(0, HEADER_LEN - 1);
  assert.deepEqual(decodeBinaryFrame(bytes), { kind: "error", code: "INVALID_LENGTH" });
  for (let size = HEADER_LEN; size < HEADER_LEN + 4; size++) {
    view.setUint32(0, size);
    assert.deepEqual(decodeBinaryFrame(bytes), { kind: "error", code: "TOO_SHORT" });
  }
  view.setUint32(0, HEADER_LEN + 4);
  view.setUint32(HEADER_LEN, 0xffffffff);
  assert.deepEqual(decodeBinaryFrame(bytes), { kind: "error", code: "INVALID_LENGTH" });
  bytes[4] = 2;
  assert.deepEqual(decodeBinaryFrame(bytes), { kind: "error", code: "UNSUPPORTED_VERSION" });
});

test("nonzero byte offsets, extensions, unsigned fields and exact short-read sizes", () => {
  const bytes = new Uint8Array(80).subarray(7);
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.length);
  view.setUint32(0, 53);
  bytes[4] = 1;
  bytes[5] = 2;
  view.setUint16(6, 0xabcd);
  view.setUint32(8, 0x80000000);
  view.setUint32(12, 0xffffffff);
  view.setBigUint64(16, (1n << 64n) - 1n);
  view.setBigUint64(24, 1n << 63n);
  view.setBigUint64(32, 42n);
  view.setUint32(40, 6);
  bytes.set([0, 1, 0, 2, 12, 34], 44);
  bytes.set([7, 8, 9], 50);
  assert.deepEqual(decodeBinaryFrame(bytes.subarray(0, 30)), { kind: "need", bytes: 10 });
  assert.deepEqual(decodeBinaryFrame(bytes.subarray(0, 50)), { kind: "need", bytes: 3 });
  const frame = decodeBinaryFrame(bytes);
  assert.equal(frame.kind, "complete");
  assert.equal(frame.consumed, 53);
  assert.deepEqual(frame.payload, new Uint8Array([7, 8, 9]));
  assert.deepEqual(frame.header, {
    totalLen: 53, major: 1, command: 2, flags: 0xabcd,
    topicHandle: 0x80000000, subHandle: 0xffffffff, sourceOffset: (1n << 64n) - 1n,
    ingestNs: 1n << 63n, correlation: 42n,
  });
  assert.throws(() => decodeGoldenWelcomePayload(frame.payload), SyntaxError);
});
