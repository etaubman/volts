/**
 * Coalesce paint requests while frames continue to update the underlying model.
 * The callback reads the latest state when it runs. The default interval
 * targets ten scheduled paints per second, subject to browser scheduling.
 */
export class BatchedFlush {
  private pending = false;
  private lastFlush = 0;
  private readonly minIntervalMs: number;
  private readonly run: () => void;

  constructor(run: () => void, minIntervalMs = 100) {
    this.run = run;
    this.minIntervalMs = minIntervalMs;
  }

  schedule(): void {
    if (this.pending) {
      return;
    }
    this.pending = true;
    requestAnimationFrame(() => {
      const now = performance.now();
      const wait = this.minIntervalMs - (now - this.lastFlush);
      if (wait > 0) {
        setTimeout(() => this.flush(), wait);
      } else {
        this.flush();
      }
    });
  }

  /** Paint immediately. A previously scheduled frame or timer may still run. */
  flushNow(): void {
    this.pending = false;
    this.lastFlush = performance.now();
    this.run();
  }

  private flush(): void {
    this.pending = false;
    this.lastFlush = performance.now();
    this.run();
  }
}