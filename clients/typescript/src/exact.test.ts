import test from "node:test";
import assert from "node:assert/strict";
import { fixedDecimal, int, u64, type UInt64 } from "./index.js";

test("branded offsets round trip as canonical text above the safe-number limit", () => {
  const offset: UInt64 = u64("18446744073709551615");
  assert.equal(JSON.stringify({offset}), '{"offset":"18446744073709551615"}');
  assert.equal(BigInt(u64("9007199254740993")), 9007199254740993n);
  for (const value of [0, 1n, null, "01", "-1", "18446744073709551616", "1.0"]) {
    assert.throws(() => u64(value));
  }
  // @ts-expect-error Imprecise JS numbers must also fail for untyped callers.
  assert.throws(() => int(9007199254740992));
});

test("fixed decimals retain scale and reject rounding or implicit conversion", () => {
  assert.equal(fixedDecimal("9007199254740993.00", 18, 2), "9007199254740993.00");
  assert.equal(fixedDecimal("-0.09", 2, 2), "-0.09");
  assert.equal(fixedDecimal("0", 1, 0), "0");
  for (const value of ["100.00", "-0.00", "1.0", "01.20", "0.009", "1e-2", "+0.01"]) {
    assert.throws(() => fixedDecimal(value, 4, 2));
  }
  assert.throws(() => fixedDecimal("0", 39, 0));
  assert.throws(() => fixedDecimal("0.00", 1, 2));
});
