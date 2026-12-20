/** Coalesce DOM-bound work to at most ~10 Hz with rAF scheduling. */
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