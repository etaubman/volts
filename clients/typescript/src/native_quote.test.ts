import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { decodeBinaryFrame } from "./binary.js";
import { decodeBidAskQuote, decodeProtobufQuote, decodeSbeQuote, quoteJson } from "./native_quote.js";

const load = (path: string) => new Uint8Array(readFileSync(new URL("../../../spec/sbe/v1/" + path, import.meta.url)));

test("native quote fixtures preserve exact signed and unsigned integers", () => {
  const decoded = decodeBinaryFrame(load("vectors/delivery.bin"));
  assert.equal(decoded.kind, "complete");
  assert.equal(decoded.header.sourceOffset, 9007199254740993n);
  const sbe = decodeSbeQuote(decoded.payload);
  assert.equal(sbe.size, 9007199254740993n);
  assert.equal(sbe.eventTime, 1710000000123456789n);
  assert.deepEqual(sbe, decodeProtobufQuote(load("quote.pb")));
  assert.deepEqual(quoteJson(sbe), JSON.parse(new TextDecoder().decode(load("quote.json"))));
  const bytes = load("quote.sbe");
  const view = new DataView(bytes.buffer);
  view.setBigInt64(24, -1n, true);
  view.setBigUint64(32, (1n << 64n) - 1n, true);
  view.setBigInt64(40, -(1n << 63n), true);
  assert.deepEqual(quoteJson(decodeSbeQuote(bytes)), {
    price: "-0.0001", eventTime: "-9223372036854775808", size: "18446744073709551615",
    symbol: "ACME", status: "OPEN",
  });
});

test("native quote reference rejects malformed fields, padding and trailing bytes", () => {
  for (const [path, decode, indexes] of [
    ["quote.sbe", decodeSbeQuote, [0, 2, 4, 6, 23, 48]],
    ["quote.pb", decodeProtobufQuote, [0, 1, 6, 15, 24, 33, 34]],
  ] as const) {
    const bytes = load(path);
    for (let n = 0; n < bytes.length; n++) assert.throws(() => decode(bytes.subarray(0, n)));
    const padded = Uint8Array.from([0, ...bytes, 0]);
    assert.throws(() => decode(padded.subarray(1)));
    assert.deepEqual(decode(padded.subarray(1, -1)), decode(bytes));
    for (const i of indexes) {
      const bad = bytes.slice();
      bad[i] = 255;
      assert.throws(() => decode(bad));
    }
  }
});

test("volts.sbe.v1 supplied bid/ask fixture keeps exact prices and timestamp", () => {
  const decoded = decodeBinaryFrame(load("provisional/upsert.bin"));
  assert.equal(decoded.kind, "complete");
  assert.equal(decoded.header.ingestNs, 9007199254740994n);
  const row = decodeBidAskQuote(decoded.payload);
  assert.equal(row.eventTime, 9007199254740993n);
  const source = JSON.parse(new TextDecoder().decode(load("provisional/vectors.json")));
  assert.deepEqual({ ...row, eventTime: row.eventTime.toString() }, source.logical);
  for (const vector of source.vectors) {
    if (["bad-schema", "bad-version", "bad-block", "short-body", "padding",
         "reserved-price", "reserved-time"].includes(vector.id)) {
      const frame = decodeBinaryFrame(Buffer.from(vector.hex, "hex"));
      assert.equal(frame.kind, "complete");
      assert.throws(() => decodeBidAskQuote(frame.payload));
    }
  }
});
