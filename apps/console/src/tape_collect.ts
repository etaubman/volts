import type { RingBuffer } from "./ring_buffer.js";

export type TapeLike = {
  t: number;
  op: string;
  topic: string;
  key: string;
  summary: string;
};

/** Collect up to `limit` filter matches from the newest retained frames outward. */
export function collectNewestTapeMatches<T extends TapeLike>(
  source: RingBuffer<T> | T[],
  limit: number,
  accept: (row: T) => boolean,
): T[] {
  const out: T[] = [];
  const visit = (row: T) => {
    if (!accept(row)) {
      return;
    }
    out.push(row);
  };
  if (Array.isArray(source)) {
    for (let i = source.length - 1; i >= 0 && out.length < limit; i--) {
      visit(source[i]!);
    }
  } else {
    source.forEachNewestFirst((row) => {
      if (out.length >= limit) {
        return;
      }
      visit(row);
    });
  }
  return out.reverse();
}