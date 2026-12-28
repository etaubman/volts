import type { WireMessage } from "./types.js";
import { SnapshotEpoch } from "./snapshot_epoch.js";
import { AppliedOffsetSet } from "./offset_dedupe.js";

export interface ReducerStats {
  committedRevision: bigint;
  appliedOffsets: AppliedOffsetSet;
  duplicateFrames: number;
  sdkApplied: bigint;
}

/**
 * Route frames to per-subscription views and count distinct positions.
 * Duplicate tracking spans the lifetime of the store. Create a fresh store
 * when beginning a new history that may reuse offsets.
 */
export class AuthoritativeStore {
  private readonly snapshots = new Map<string, SnapshotEpoch>();
  private readonly stats: ReducerStats = {
    committedRevision: 0n,
    appliedOffsets: new AppliedOffsetSet(),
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
    if (!epoch.acceptsEpoch(msg)) return;
    const through = msg.through as Record<string, string> | undefined;
    const offset =
      (typeof msg.offset === "string" ? msg.offset : undefined) ?? through?.["0"];
    // A replay boundary can advertise the final offset before its row arrives.
    const key = offset && JSON.stringify([sid, msg.epoch, msg.p ?? 0, msg.offset !== undefined, offset]);
    if (key && this.stats.appliedOffsets.has(key)) {
      this.stats.duplicateFrames += 1;
      return;
    }
    epoch.apply(msg);
    if (key) {
      this.stats.appliedOffsets.add(key);
      this.stats.sdkApplied += 1n;
      this.stats.committedRevision += 1n;
    }
  }

  /** Borrow live counters. Treat the nested set as read-only too. */
  getStats(): Readonly<ReducerStats> {
    return this.stats;
  }
}
