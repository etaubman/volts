import type { WireMessage, WireRow } from "./types.js";

/**
 * Assemble one subscription's snapshot without exposing partial batches.
 * Route frames by sid before calling apply. During a replacement snapshot,
 * rows still refers to the last published view and isComplete returns false.
 */
export class SnapshotEpoch {
  private epoch = 0;
  private cut: Record<string, string> = {};
  private staging = new Map<string, WireRow>();
  private live = new Map<string, WireRow>();
  private complete = false;

  acceptsEpoch(msg: WireMessage): boolean {
    return msg.op === "SNAPSHOT_BEGIN" || msg.epoch === undefined || Number(msg.epoch) === this.epoch;
  }

  apply(msg: WireMessage): void {
    // Fence stale deliveries before a versioned reducer can consume their dseq.
    if (!this.acceptsEpoch(msg)) {
      return;
    }
    if (this.complete && (msg.op === "ROWS" || msg.op === "SNAPSHOT_END")) {
      return;
    }
    this.applyCurrent(msg);
  }

  protected applyCurrent(msg: WireMessage): void {
    const op = msg.op;
    if (op === "SNAPSHOT_BEGIN") {
      this.epoch = Number(msg.epoch ?? 0);
      this.cut = (msg.cut as Record<string, string>) ?? {};
      this.staging.clear();
      this.complete = false;
      return;
    }
    if (op === "ROWS" && Number(msg.epoch) === this.epoch) {
      const rows = msg.rows ?? [];
      for (const row of rows) {
        if (row.key) {
          this.staging.set(row.key, row);
        }
      }
      return;
    }
    if (op === "SNAPSHOT_END" && Number(msg.epoch) === this.epoch) {
      const published = this.staging;
      this.staging = new Map();
      this.live = published;
      this.complete = true;
      return;
    }
    if (op === "UPSERT" && this.complete) {
      const key = String(msg.key ?? "");
      if (!key) {
        return;
      }
      this.live.set(key, {
        key,
        version: String(msg.version ?? ""),
        data: (msg.data as Record<string, string>) ?? {},
      });
      return;
    }
    if (op === "REMOVE" && this.complete) {
      const key = String(msg.key ?? "");
      this.live.delete(key);
    }
  }

  /** Borrow the live map. A completed replacement snapshot swaps in a new map. */
  get rows(): Map<string, WireRow> {
    return this.live;
  }

  isComplete(): boolean {
    return this.complete;
  }

  /** Copy the partition positions announced at the latest SNAPSHOT_BEGIN. */
  snapshotCut(): Record<string, string> {
    return { ...this.cut };
  }

  /** Active snapshot epoch for staging checks in subclasses. */
  protected snapshotEpoch(): number {
    return this.epoch;
  }
}
