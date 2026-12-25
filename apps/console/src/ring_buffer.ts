/** Fixed-capacity FIFO that drops its oldest entries on overflow. */
export class RingBuffer<T> {
  private readonly cap: number;
  private buf: Array<T | undefined>;
  private head = 0;
  private len = 0;

  constructor(capacity: number) {
    this.cap = Math.max(1, capacity);
    this.buf = new Array<T | undefined>(this.cap);
  }

  get length(): number {
    return this.len;
  }

  push(item: T): void {
    if (this.len < this.cap) {
      const idx = (this.head + this.len) % this.cap;
      this.buf[idx] = item;
      this.len += 1;
      return;
    }
    this.buf[this.head] = item;
    this.head = (this.head + 1) % this.cap;
  }

  private atLogical(index: number): T {
    return this.buf[(this.head + index) % this.cap] as T;
  }

  toArray(): T[] {
    const out: T[] = [];
    for (let i = 0; i < this.len; i++) {
      out.push(this.atLogical(i));
    }
    return out;
  }

  /** Visit entries from newest to oldest without materializing the full history. */
  forEachNewestFirst(fn: (item: T, logicalIndex: number) => void): void {
    for (let i = this.len - 1; i >= 0; i--) {
      fn(this.atLogical(i), i);
    }
  }

  /** Chronological order for the newest `limit` entries. */
  newestChronological(limit: number): T[] {
    const take = Math.min(limit, this.len);
    const out: T[] = new Array(take);
    for (let i = 0; i < take; i++) {
      out[take - 1 - i] = this.atLogical(this.len - 1 - i);
    }
    return out;
  }

  clear(): void {
    this.head = 0;
    this.len = 0;
    this.buf = new Array<T | undefined>(this.cap);
  }

  /**
   * Copy membership and order so eviction can continue during display pause.
   * The items are shared with the live buffer. Treat them as immutable.
   */
  snapshot(): T[] {
    return this.toArray();
  }
}