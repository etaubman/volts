import type { WireMessage, WireRow } from "./types.js";
import { SnapshotEpoch } from "./snapshot_epoch.js";

/** Applies UPSERT/REMOVE with per-key version reconciliation and repair pauses. */
export class VersionedSnapshotEpoch extends SnapshotEpoch {
  private readonly paused = new Set<string>();
  private readonly pending = new Map<string, WireMessage[]>();

  apply(msg: WireMessage): void {
    const op = String(msg.op ?? "");

    if (op === "FETCH_KEY") {
      const key = String(msg.key ?? "");
      super.apply({
        op: "UPSERT",
        key,
        version: String(msg.version ?? ""),
        data: (msg.data as Record<string, string>) ?? {},
      });
      this.paused.delete(key);
      const queue = this.pending.get(key) ?? [];
      this.pending.delete(key);
      for (const m of queue) {
        this.apply(m);
      }
      return;
    }

    if (op === "UPSERT" || op === "REMOVE") {
      const key = String(msg.key ?? "");
      const version = String(msg.version ?? "");
      const current = this.rows.get(key);
      if (current?.version && version) {
        const cur = BigInt(current.version);
        const next = BigInt(version);
        if (next > cur + 1n) {
          this.paused.add(key);
          const q = this.pending.get(key) ?? [];
          q.push(msg);
          this.pending.set(key, q);
          return;
        }
      }
    }

    super.apply(msg);
  }

  isPaused(key: string): boolean {
    return this.paused.has(key);
  }

  pendingCount(key: string): number {
    return this.pending.get(key)?.length ?? 0;
  }
}