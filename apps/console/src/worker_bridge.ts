import type { WireMessage } from "@volts/client";

export const WORKER_BATCH_MAX_FRAMES = 128;
export const WORKER_BATCH_MAX_BYTES = 256 * 1024;
export const WORKER_BATCH_MAX_AGE_MS = 50;

export type WorkerStatsMessage = {
  type: "stats";
  batchId: number;
  revision: string;
  applied: string;
  duplicates: number;
};

function roughWireBytes(msg: WireMessage): number {
  return JSON.stringify(msg).length;
}

export class ConsoleWorkerBridge {
  private batch: WireMessage[] = [];
  private batchBytes = 0;
  private batchStarted = 0;
  private batchTimer: ReturnType<typeof setTimeout> | null = null;
  private batchId = 0;
  private inflightBatchId = 0;
  private latestStats: WorkerStatsMessage | null = null;

  constructor(
    private readonly worker: Worker,
    private readonly onStatsCommitted?: (stats: WorkerStatsMessage) => void,
  ) {
    this.worker.onmessage = (ev) => {
      const data = ev.data as WorkerStatsMessage | { type: string };
      if (data?.type === "stats") {
        const stats = data as WorkerStatsMessage;
        if (stats.batchId < this.inflightBatchId) {
          return;
        }
        this.latestStats = stats;
      }
    };
  }

  enqueue(msg: WireMessage, atBoundary = false): void {
    if (atBoundary) {
      this.flush();
    }
    this.batch.push(msg);
    this.batchBytes += roughWireBytes(msg);
    if (this.batchStarted === 0) {
      this.batchStarted = performance.now();
    }
    if (this.shouldFlush()) {
      this.flush();
      return;
    }
    this.scheduleFlush();
  }

  reset(): void {
    this.flush();
    this.batchId += 1;
    this.inflightBatchId = this.batchId;
    this.latestStats = null;
    this.worker.postMessage({ type: "reset", batchId: this.batchId });
  }

  commitStatsOnPaint(): void {
    const stats = this.latestStats;
    if (!stats) {
      return;
    }
    this.latestStats = null;
    this.onStatsCommitted?.(stats);
  }

  private shouldFlush(): boolean {
    if (this.batch.length >= WORKER_BATCH_MAX_FRAMES) {
      return true;
    }
    if (this.batchBytes >= WORKER_BATCH_MAX_BYTES) {
      return true;
    }
    return performance.now() - this.batchStarted >= WORKER_BATCH_MAX_AGE_MS;
  }

  private scheduleFlush(): void {
    if (this.batchTimer) {
      return;
    }
    const wait = Math.max(0, WORKER_BATCH_MAX_AGE_MS - (performance.now() - this.batchStarted));
    this.batchTimer = setTimeout(() => {
      this.batchTimer = null;
      this.flush();
    }, wait);
  }

  flush(): void {
    if (this.batchTimer) {
      clearTimeout(this.batchTimer);
      this.batchTimer = null;
    }
    if (!this.batch.length) {
      return;
    }
    const payloads = this.batch;
    this.batch = [];
    this.batchBytes = 0;
    this.batchStarted = 0;
    const id = ++this.batchId;
    this.inflightBatchId = id;
    this.worker.postMessage({ type: "wire_batch", batchId: id, payloads });
  }
}