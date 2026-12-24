/** Fixed-capacity FIFO that drops its oldest entries on overflow. */
export class RingBuffer<T> {
  private readonly cap: number;
  private items: T[] = [];

  constructor(capacity: number) {
    this.cap = Math.max(1, capacity);
  }

  get length(): number {
    return this.items.length;
  }

  push(item: T): void {
    this.items.push(item);
    if (this.items.length > this.cap) {
      this.items.splice(0, this.items.length - this.cap);
    }
  }

  toArray(): T[] {
    return this.items.slice();
  }

  clear(): void {
    this.items = [];
  }

  /**
   * Copy membership and order so eviction can continue during display pause.
   * The items are shared with the live buffer. Treat them as immutable.
   */
  snapshot(): T[] {
    return this.toArray();
  }
}