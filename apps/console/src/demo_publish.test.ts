import { describe, expect, it } from "vitest";
import { buildDemoPublishFrame, buildWorkbenchPublishFrame } from "./demo_publish.js";

describe("demo publish frames", () => {
  it("emits PUBLISH ops compatible with volts-broker session protocol", () => {
    const frame = buildDemoPublishFrame("orders", 3, 1_700_000_000_000);
    expect(frame.op).toBe("PUBLISH");
    expect(frame.topic).toBe("orders");
    expect(frame.delete).toBe(false);
    expect(frame.data.status).toBe("WORKING");
    expect(frame.rid).toContain("demo-burst");
  });

  it("never uses UPSERT (invalid client op)", () => {
    const frame = buildDemoPublishFrame("fills", 0);
    expect(frame.op).not.toBe("UPSERT");
    expect(Object.keys(frame)).not.toContain("UPSERT" as never);
  });

  it("builds workbench publish with stable desk fields", () => {
    const frame = buildWorkbenchPublishFrame("orders", 99);
    expect(frame.op).toBe("PUBLISH");
    expect(frame.key).toBe("test-99");
    expect(frame.data.desk).toBe("desk-ui");
  });
});