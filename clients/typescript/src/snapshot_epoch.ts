import type { WireMessage, WireRow } from "./types.js";

/** Tracks SDK snapshot epochs and atomically exposes the completed row set. */
export class SnapshotEpoch {
  private epoch = 0;
  private cut: Record<string, string> = {};
  private staging = new Map<string, WireRow>();
  private live = new Map<string, WireRow>();
  private complete = false;

  apply(msg: WireMessage): void {
    const op = String(msg.op ?? "");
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
      this.live = new Map(this.staging);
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

  get rows(): Map<string, WireRow> {
    return this.live;
  }

  isComplete(): boolean {
    return this.complete;
  }

  snapshotCut(): Record<string, string> {
    return { ...this.cut };
  }
}