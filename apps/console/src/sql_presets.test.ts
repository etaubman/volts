import { describe, expect, it } from "vitest";
import { SQL_PRESETS } from "./sql_presets.js";

describe("SQL presets", () => {
  it("exposes read-only SELECT templates for quick chips", () => {
    expect(SQL_PRESETS.length).toBeGreaterThanOrEqual(4);
    for (const p of SQL_PRESETS) {
      expect(p.label.length).toBeGreaterThan(0);
      expect(p.sql.trim().toUpperCase().startsWith("SELECT")).toBe(true);
    }
  });
});