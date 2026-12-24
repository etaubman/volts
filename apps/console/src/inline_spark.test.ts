import { describe, expect, it } from "vitest";
import { inlineBarHtml, inlineSparkSvg, statusDotHtml, topicStatusKind } from "./inline_spark.js";

describe("inline spark helpers", () => {
  it("renders spark polyline for two or more samples", () => {
    const svg = inlineSparkSvg([1, 4, 2, 8]);
    expect(svg).toContain("<polyline");
    expect(svg).toContain("inline-spark");
  });

  it("classifies topic status", () => {
    expect(topicStatusKind(1, 0)).toBe("warn");
    expect(topicStatusKind(0, 3)).toBe("ok");
    expect(topicStatusKind(0, 0)).toBe("idle");
  });

  it("escapes bar title and emits width", () => {
    const bar = inlineBarHtml(2, 10, 'a"b');
    expect(bar).toContain('title="a&quot;b"');
    expect(bar).toContain("width:20.0%");
  });

  it("status dot uses kind suffix", () => {
    expect(statusDotHtml("ok")).toContain("status-dot--ok");
  });
});