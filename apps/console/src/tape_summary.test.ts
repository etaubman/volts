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
it("bounds error details and handles frames without a request id", () => {
  expect(tapeFrameIdentity({ sid: "worker" }, 4)).toBe("worker");
  expect(tapeFrameIdentity({ dseq: 0 }, 4)).toBe("dseq:0");
  expect(tapeFrameIdentity({ code: "ERR" }, 4)).toBe("ERR");
  expect(tapeFrameIdentity({}, 4)).toBe("t:4");
  const detail = { message: "x".repeat(90) };
  const summary = summarizeWireMessage({ op: "ERROR", retryable: true, details: detail });
  expect(summary).toBe("ERROR · retryable · " + JSON.stringify(detail).slice(0, 61) + "…");
  expect(summarizeWireMessage({ op: "ERROR", details: "details" })).toBe("ERROR · details");
  expect(tapePayloadCellHtml("ERROR", "<script>")).not.toContain("<script>");
});
