import assert from "node:assert/strict";
import { test } from "node:test";
import { allWindowStats, windowStats, type TradeEvent } from "./analytics.js";

const fixture: TradeEvent[] = [
  { sourceSeq: 1n, symbol: "A", eventType: "TRADE", relSecs: -10, price: 90n, quantity: 5n },
  { sourceSeq: 2n, symbol: "A", eventType: "TRADE", relSecs: -9, price: 100n, quantity: 10n },
  { sourceSeq: 3n, symbol: "B", eventType: "TRADE", relSecs: -5, price: 500n, quantity: 20n },
  { sourceSeq: 4n, symbol: "A", eventType: "QUOTE", relSecs: -3, price: 200n, quantity: 10n },
  { sourceSeq: 5n, symbol: "A", eventType: "TRADE", relSecs: 0, price: 103n, quantity: 20n },
];

test("section 12 window fixture", () => {
  const w10 = windowStats(fixture, "A", 10);
  assert.equal(w10.volume, 30n);
  assert.equal(w10.high, 103n);
  assert.equal(w10.low, 100n);
  assert.equal(w10.vwapMilli, 1_020_000n);
});

test("one-pass aggregation matches per-symbol scans", () => {
  const symbols = new Set(fixture.map((e) => e.symbol));
  const expected = new Map<string, ReturnType<typeof windowStats>>();
  for (const sym of symbols) {
    expected.set(sym, windowStats(fixture, sym, 10));
  }
  const got = allWindowStats(fixture, 10);
  assert.equal(got.size, expected.size);
  for (const [sym, stats] of expected) {
    assert.deepEqual(got.get(sym), stats, sym);
  }
  assert.deepEqual([...got.keys()], ["A", "B"]);
});

test("ignore invalid and repeated trades without losing precision", () => {
  const first = { ...fixture[1], sourceSeq: 2n ** 58n, quantity: 3n };
  const result = windowStats([
    { ...first, quantity: 0n },
    first,
    { ...first, price: 1_000n },
    { ...first, sourceSeq: first.sourceSeq + 1n, price: 80n, quantity: 1n },
    { ...first, sourceSeq: first.sourceSeq + 2n, relSecs: 1 },
    { ...first, sourceSeq: first.sourceSeq + 3n, quantity: -1n },
  ], "A", 10);
  assert.deepEqual(result, { high: 100n, low: 80n, volume: 4n, vwapMilli: 950_000n });
  assert.deepEqual(windowStats(fixture, "X", 10), {
    high: undefined, low: undefined, volume: 0n, vwapMilli: undefined,
  });
});
