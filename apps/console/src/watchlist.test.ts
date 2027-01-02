import { expect, it } from "vitest";
import { scope } from "./watchlist.js";

it("preserves the entire base predicate and symbol case", () => {
  const base = "/desk = 'Rates' OR /region = 'APAC'";
  expect(scope(base, "BRK.B, Eur/USD").where).toBe("(" + base + ") AND /symbol IN ('BRK.B', 'Eur/USD')");
  expect(scope("", "A").where).toBe("/symbol IN ('A')");
  expect(scope(base, "").where).toBe(base);
});

it("rejects injection, duplicates and oversized lists before subscribing", () => {
  expect(() => scope("", "A,A")).toThrow("Duplicate");
  expect(() => scope("", "A') OR true")).toThrow();
  expect(() => scope("€".repeat(1400), "A")).toThrow("4096");
  const list = Array.from({ length: 256 }, (_, i) => "S" + i).join(",");
  expect(scope("", list).where).toContain("S255");
  expect(() => scope("", list + ",B")).toThrow("256");
});
