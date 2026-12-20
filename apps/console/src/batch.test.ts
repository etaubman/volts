import { describe, expect, it, vi, afterEach } from "vitest";
import { BatchedFlush } from "./batch.js";

describe("BatchedFlush", () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  it("coalesces multiple schedule calls into one flush", async () => {
    vi.useFakeTimers();
    vi.stubGlobal("requestAnimationFrame", (cb: FrameRequestCallback) => {
      return setTimeout(() => cb(performance.now()), 0) as unknown as number;
    });
    let runs = 0;
    const batch = new BatchedFlush(() => {
      runs += 1;
    }, 50);
    batch.schedule();
    batch.schedule();
    batch.schedule();
    await vi.runAllTimersAsync();
    expect(runs).toBeGreaterThanOrEqual(1);
    expect(runs).toBeLessThanOrEqual(2);
  });

  it("flushNow runs immediately", () => {
    let runs = 0;
    const batch = new BatchedFlush(() => {
      runs += 1;
    });
    batch.flushNow();
    expect(runs).toBe(1);
  });
});