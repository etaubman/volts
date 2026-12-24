import { describe, expect, it } from "vitest";
import {
  summarizeWireMessage,
  tapeFrameIdentity,
  tapePayloadCellHtml,
  tapeRowKey,
} from "./tape_summary.js";

describe("tape_summary", () => {
  it("formats ERROR frames with code and retry hint", () => {
    const s = summarizeWireMessage({
      op: "ERROR",
      code: "BAD_SCHEMA",
      retryable: false,
      message: "field /qty required",
    });
    expect(s).toContain("BAD_SCHEMA");
    expect(s).toContain("fatal");
    expect(s).toContain("field /qty required");
  });

  it("falls back to data fields for upserts", () => {
    expect(
      summarizeWireMessage({
        op: "UPSERT",
        data: { region: "EMEA", status: "WORKING" },
      }),
    ).toBe("region=EMEA status=WORKING");
  });

  it("builds stable row keys when key is empty", () => {
    expect(tapeFrameIdentity({ op: "ERROR", code: "BUSY", rid: "r-9" }, 1)).toBe("r-9");
    expect(tapeRowKey(100, "ERROR", "r-9")).toBe("100:r-9:ERROR");
  });

  it("renders semantic error badge in payload column", () => {
    const html = tapePayloadCellHtml("ERROR", "SLOW_CLIENT · retryable · queue full");
    expect(html).toContain("badge-err");
    expect(html).toContain("SLOW_CLIENT");
    expect(html).not.toContain("<script");
  });
});