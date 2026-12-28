import { describe, expect, it } from "vitest";
import { RingBuffer } from "./ring_buffer.js";
import { collectNewestTapeMatches } from "./tape_collect.js";

describe("collectNewestTapeMatches", () => {
  it("walks newest-first without copying the full buffer", () => {
    const rb = new RingBuffer<{ t: number; op: string; topic: string; key: string; summary: string }>(
      5,
    );
    for (let i = 0; i < 8; i++) {
      rb.push({ t: i, op: "PUBLISH", topic: "orders", key: `k${i}`, summary: String(i % 2) });
    }
    const hits = collectNewestTapeMatches(rb, 2, (r) => r.summary === "1");
    expect(hits.map((r) => r.t)).toEqual([5, 7]);
  });
});