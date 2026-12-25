import { describe, expect, it } from "vitest";
import { RingBuffer } from "./ring_buffer.js";

describe("RingBuffer", () => {
  it("drops oldest when over capacity", () => {
    const rb = new RingBuffer<number>(3);
    rb.push(1);
    rb.push(2);
    rb.push(3);
    rb.push(4);
    expect(rb.toArray()).toEqual([2, 3, 4]);
  });

  it("clears", () => {
    const rb = new RingBuffer<string>(10);
    rb.push("a");
    rb.clear();
    expect(rb.length).toBe(0);
  });

  it("exposes newest chronological slice", () => {
    const rb = new RingBuffer<number>(4);
    for (let i = 1; i <= 6; i++) {
      rb.push(i);
    }
    expect(rb.newestChronological(3)).toEqual([4, 5, 6]);
  });
});