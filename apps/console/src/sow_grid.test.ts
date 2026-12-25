import { describe, expect, it } from "vitest";
import { collectVisibleSowRows, normalizeSowGridQuery } from "./sow_grid.js";
import type { WireRow } from "@volts/client";

describe("collectVisibleSowRows", () => {
  it("stops after max visible matches", () => {
    const rows = new Map<string, WireRow>();
    for (let i = 0; i < 2000; i++) {
      const key = `k-${i}`;
      rows.set(key, { key, version: String(i), data: { region: "EU", status: "open" } });
    }
    const cache = new Map<string, string[]>();
    const { visible, exhaustedEarly } = collectVisibleSowRows(
      rows,
      normalizeSowGridQuery(""),
      800,
      (r) => [r.key],
      null,
      cache,
    );
    expect(visible).toHaveLength(800);
    expect(exhaustedEarly).toBe(true);
    expect(cache.size).toBe(800);
  });
});