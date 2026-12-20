import type { WireMessage } from "./types.js";
import { SnapshotEpoch } from "./snapshot_epoch.js";

export interface ReducerStats {
  committedRevision: bigint;
  appliedOffsets: Set<string>;
  duplicateFrames: number;
  sdkApplied: bigint;
}

export class AuthoritativeStore {
  private readonly snapshots = new Map<string, SnapshotEpoch>();
  private readonly stats: ReducerStats = {
    committedRevision: 0n,
    appliedOffsets: new Set(),
    duplicateFrames: 0,
    sdkApplied: 0n,
  };

  subscription(sid: string): SnapshotEpoch {
    let s = this.snapshots.get(sid);
    if (!s) {
      s = new SnapshotEpoch();
      this.snapshots.set(sid, s);
    }
    return s;
  }

  ingest(msg: WireMessage): void {
    const sid = String(msg.sid ?? "default");
    const epoch = this.subscription(sid);
    epoch.apply(msg);
    const through = msg.through as Record<string, string> | undefined;
    const offset =
      (typeof msg.offset === "string" ? msg.offset : undefined) ?? through?.["0"];
    if (offset) {
      const key = `${sid}:${offset}`;
      if (this.stats.appliedOffsets.has(key)) {
        this.stats.duplicateFrames += 1;
        return;
      }
      this.stats.appliedOffsets.add(key);
      this.stats.sdkApplied += 1n;
      this.stats.committedRevision += 1n;
    }
  }

  getStats(): Readonly<ReducerStats> {
    return this.stats;
  }
}