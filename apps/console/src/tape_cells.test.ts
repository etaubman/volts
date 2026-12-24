import { describe, expect, it } from "vitest";
import { tapeInterArrivalMs, tapeOffset } from "./tape_cells.js";

describe("tape_cells", () => {
  it("formats offset from dseq or offset field", () => {
    expect(tapeOffset({})).toBe("—");
    expect(tapeOffset({ dseq: "42" })).toBe("42");
    expect(tapeOffset({ offset: "9" })).toBe("9");
  });

  it("computes inter-arrival gap in milliseconds", () => {
    const a = { t: 1000, op: "UPSERT", topic: "t", key: "k", summary: "", raw: {} };
    const b = { t: 1042, op: "UPSERT", topic: "t", key: "k2", summary: "", raw: {} };
    expect(tapeInterArrivalMs(a, undefined)).toBe("—");
    expect(tapeInterArrivalMs(b, a)).toBe("42");
  });
});