import type { WireRow } from "./types.js";

/** Bounded history of matching rows, oldest first. Rows are stored by reference. */
export class InspectorRing {
  private inner: WireRow[] = [];
  private frozen: WireRow[] | null = null;

  constructor(private readonly capacity: number) {
    if (!Number.isSafeInteger(capacity) || capacity < 0) {
      throw new RangeError("Inspector capacity must be a nonnegative integer");
    }
  }

  push(row: WireRow, matches: boolean): void {
    if (!matches) {
      return;
    }
    this.inner.push(row);
    while (this.inner.length > this.capacity) {
      this.inner.shift();
    }
  }

  /** Capture a shallow copy of the first count rows while live ingestion continues. */
  freeze(count: number): void {
    this.frozen = this.inner.slice(0, count);
  }

  get live(): readonly WireRow[] {
    return this.inner;
  }

  get viewport(): readonly WireRow[] | null {
    return this.frozen;
  }
}
