import assert from "node:assert/strict";
import { test } from "node:test";
import { windowStats, type TradeEvent } from "./analytics.js";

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