import assert from "node:assert/strict";
import { test } from "node:test";
import { AppliedOffsetSet } from "./offset_dedupe.js";

function offsetKey(
  sid: string,
  epoch: number,
  partition: number,
  hasOffset: boolean,
  offset: string,
): string {
  return JSON.stringify([sid, epoch, partition, hasOffset, offset]);
}

test("tracks monotone partitions with compact ranges", () => {
  const ledger = new AppliedOffsetSet();
  for (let i = 1; i <= 10_000; i++) {
    const key = offsetKey("s1", 1, 0, true, String(i));
    assert.equal(ledger.has(key), false);
    ledger.add(key);
    assert.equal(ledger.has(key), true);
  }
  assert.equal(ledger.size, 10_000);
});

test("matches reference behavior for gaps and bigint offsets", () => {
  const reference = new Set<string>();
  const ledger = new AppliedOffsetSet();
  const offsets = ["1", "2", "4", "9007199254740992", "9007199254740993", "7"];
  for (const offset of offsets) {
    const key = offsetKey("book", 2, 0, true, offset);
    reference.add(key);
    ledger.add(key);
    assert.equal(ledger.has(key), true);
    assert.equal(ledger.size, reference.size);
  }
  assert.equal(ledger.has(offsetKey("book", 2, 0, true, "3")), false);
  ledger.add(offsetKey("book", 2, 0, true, "3"));
  assert.equal(ledger.size, reference.size + 1);
});