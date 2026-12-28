import type { WireMessage, WireRow } from "./types.js";
import { SnapshotEpoch } from "./snapshot_epoch.js";

/**
 * What the reducer needs from the server to converge again. `key`: re-read one row
 * (answer with a FETCH_KEY frame). `resync`: resubscribe for a fresh snapshot.
 */
export type RepairRequest =
  | { kind: "key"; key: string; have: string | undefined }
  | { kind: "resync"; reason: string };

export interface VersionedReducerOptions {
  /** Bound on frames held for paused keys; crossing it drops them and asks for a resync. */
  maxPendingBytes?: number;
  onRepair?: (req: RepairRequest) => void;
}

export interface VersionedReducerStats {
  applied: number;
  /** Frames at or below the key's current version (replays, reordering). */
  stale: number;
  /** Frames whose `dseq` was already delivered. */
  duplicates: number;
  /** Holes in the delivered stream. */
  gaps: number;
  keyRepairs: number;
  resyncs: number;
  overflows: number;
  pendingFrames: number;
  pendingBytes: number;
}

export const DEFAULT_MAX_PENDING_BYTES = 4 * 1024 * 1024;

interface Held {
  msg: WireMessage;
  bytes: number;
}

/**
 * Applies UPSERT/REMOVE in version order per key.
 *
 * Versions are topic commit offsets, so a key's versions are not consecutive (other keys
 * commit in between, filters skip rows, conflation skips updates); a full UPSERT newer
 * than the current row is always safe to apply. Loss is detected two ways: `dseq`
 * numbers every frame delivered to the subscription with no holes (the server assigns it
 * at delivery, after filtering and conflation), so a jump means a lost frame and asks
 * for a resync; a delta names the version it applies to in `prev`, so a mismatch pauses
 * that key, holds its frames (byte-bounded), and asks for one key repair.
 */
export class VersionedSnapshotEpoch extends SnapshotEpoch {
  private versions = new Map<string, bigint>();
  private stagedVersions = new Map<string, bigint>();
  private readonly paused = new Set<string>();
  private readonly repaired = new Set<string>();
  private readonly pending = new Map<string, Held[]>();
  private readonly maxPendingBytes: number;
  private readonly onRepair?: (req: RepairRequest) => void;
  private lastDseq: bigint | undefined;
  private resyncRequested = false;
  private readonly counts = {
    applied: 0,
    stale: 0,
    duplicates: 0,
    gaps: 0,
    keyRepairs: 0,
    resyncs: 0,
    overflows: 0,
  };
  private pendingFrames = 0;
  private pendingBytes = 0;

  constructor(opts: VersionedReducerOptions = {}) {
    super();
    this.maxPendingBytes = opts.maxPendingBytes ?? DEFAULT_MAX_PENDING_BYTES;
    this.onRepair = opts.onRepair;
  }

  protected override applyCurrent(msg: WireMessage): void {
    const op = msg.op;
    if (op === "FETCH_KEY") {
      this.applyRepair(msg);
      return;
    }
    if (op === "SNAPSHOT_BEGIN") {
      this.reset();
      this.lastDseq = parseVersion(msg.dseq);
      super.applyCurrent(msg);
      return;
    }
    if (!this.acceptDseq(msg)) {
      return;
    }
    if (op === "ROWS") {
      if (Number(msg.epoch) === this.snapshotEpoch()) {
        for (const row of msg.rows ?? []) {
          if (!row.key) {
            continue;
          }
          const v = parseVersion(row.version);
          if (v !== undefined) {
            this.stagedVersions.set(row.key, v);
          } else {
            this.stagedVersions.delete(row.key);
          }
        }
      }
      super.applyCurrent(msg);
      return;
    }
    if (op === "SNAPSHOT_END") {
      super.applyCurrent(msg);
      if (this.isComplete()) {
        const published = this.stagedVersions;
        this.stagedVersions = new Map();
        this.versions = published;
      }
      return;
    }
    if ((op === "UPSERT" || op === "REMOVE") && this.isComplete()) {
      this.applyLive(msg);
      return;
    }
    super.applyCurrent(msg);
  }

  /** A paused key needs a fresh image before later deltas can be trusted. */
  isPaused(key: string): boolean {
    return this.paused.has(key);
  }

  pendingCount(key: string): number {
    return this.pending.get(key)?.length ?? 0;
  }

  /** True once a resync was requested and no new snapshot has started since. */
  needsResync(): boolean {
    return this.resyncRequested;
  }

  stats(): VersionedReducerStats {
    return {
      ...this.counts,
      pendingFrames: this.pendingFrames,
      pendingBytes: this.pendingBytes,
    };
  }

  private reset(): void {
    this.versions.clear();
    this.stagedVersions = new Map();
    this.paused.clear();
    this.repaired.clear();
    this.pending.clear();
    this.pendingFrames = 0;
    this.pendingBytes = 0;
    this.resyncRequested = false;
  }

  private acceptDseq(msg: WireMessage): boolean {
    const dseq = parseVersion(msg.dseq);
    if (dseq === undefined) {
      return true;
    }
    if (this.lastDseq !== undefined) {
      if (dseq <= this.lastDseq) {
        this.counts.duplicates += 1;
        return false;
      }
      if (dseq !== this.lastDseq + 1n) {
        this.counts.gaps += 1;
        this.requestResync(`dseq gap: ${this.lastDseq} -> ${dseq}`);
      }
    }
    this.lastDseq = dseq;
    return true;
  }

  private applyLive(msg: WireMessage): void {
    const key = String(msg.key ?? "");
    if (!key) {
      return;
    }
    if (this.paused.has(key)) {
      this.hold(key, msg);
      return;
    }
    this.applyToKey(key, msg);
  }

  /** Apply one frame to an unpaused key; returns false if it paused the key. */
  private applyToKey(key: string, msg: WireMessage): boolean {
    const op = msg.op;
    const version = parseVersion(msg.version ?? msg.offset);
    const current = this.versions.get(key);
    if (version !== undefined && current !== undefined && version <= current) {
      this.counts.stale += 1;
      return true;
    }
    if (op === "REMOVE") {
      // Keep the removal version even after deleting the row. A replay of
      // an older image must never bring the removed key back into the view.
      this.rows.delete(key);
      if (version !== undefined) {
        this.versions.set(key, version);
      }
      this.counts.applied += 1;
      return true;
    }
    const data = (msg.data as Record<string, string>) ?? {};
    if (msg.delta === true) {
      const prev = parseVersion(msg.prev);
      const row = this.rows.get(key);
      if (prev === undefined || prev !== current || !row) {
        this.paused.add(key);
        this.hold(key, msg);
        this.requestKeyRepair(key, current);
        return false;
      }
      this.setRow(key, version, { ...row.data, ...data });
      return true;
    }
    this.setRow(key, version, data);
    return true;
  }

  private setRow(key: string, version: bigint | undefined, data: Record<string, string>): void {
    const row: WireRow = { key, version: version?.toString() ?? "", data };
    this.rows.set(key, row);
    if (version !== undefined) {
      this.versions.set(key, version);
    }
    this.counts.applied += 1;
  }

  private applyRepair(msg: WireMessage): void {
    const key = String(msg.key ?? "");
    if (!key) {
      return;
    }
    const version = parseVersion(msg.version);
    const current = this.versions.get(key);
    if (version !== undefined && (current === undefined || version > current)) {
      if (msg.removed === true) {
        this.rows.delete(key);
        this.versions.set(key, version);
      } else {
        this.setRow(key, version, (msg.data as Record<string, string>) ?? {});
      }
    }
    this.paused.delete(key);
    // Replay the held changes against the repaired image in delivery order.
    // The usual version check skips any already covered by the repair.
    const queue = this.release(key);
    for (let i = 0; i < queue.length; i += 1) {
      if (!this.applyToKey(key, queue[i].msg)) {
        // Still no predecessor after the one repair: hold the rest and resync.
        for (const held of queue.slice(i + 1)) {
          this.hold(key, held.msg);
        }
        return;
      }
    }
    this.repaired.delete(key);
  }

  private hold(key: string, msg: WireMessage): void {
    if (this.resyncRequested) {
      // The resync's snapshot supersedes anything held.
      return;
    }
    const bytes = approxBytes(msg);
    if (this.pendingBytes + bytes > this.maxPendingBytes) {
      this.counts.overflows += 1;
      for (const k of [...this.pending.keys()]) {
        this.release(k);
      }
      this.requestResync(`pending repair frames exceed ${this.maxPendingBytes} bytes`);
      return;
    }
    const q = this.pending.get(key) ?? [];
    q.push({ msg, bytes });
    this.pending.set(key, q);
    this.pendingFrames += 1;
    this.pendingBytes += bytes;
  }

  private release(key: string): Held[] {
    const q = this.pending.get(key) ?? [];
    this.pending.delete(key);
    for (const held of q) {
      this.pendingFrames -= 1;
      this.pendingBytes -= held.bytes;
    }
    return q;
  }

  private requestKeyRepair(key: string, have: bigint | undefined): void {
    if (this.resyncRequested) {
      return;
    }
    if (this.repaired.has(key)) {
      this.requestResync(`key ${key} still missing its predecessor after repair`);
      return;
    }
    this.repaired.add(key);
    this.counts.keyRepairs += 1;
    this.onRepair?.({ kind: "key", key, have: have?.toString() });
  }

  private requestResync(reason: string): void {
    if (this.resyncRequested) {
      return;
    }
    this.resyncRequested = true;
    this.counts.resyncs += 1;
    this.onRepair?.({ kind: "resync", reason });
  }
}

function parseVersion(v: unknown): bigint | undefined {
  if (typeof v === "bigint") {
    return v;
  }
  if (typeof v === "number" && Number.isInteger(v)) {
    return BigInt(v);
  }
  if (typeof v === "string" && /^\d+$/.test(v)) {
    return BigInt(v);
  }
  return undefined;
}

const encoder = new TextEncoder();

function approxBytes(msg: WireMessage): number {
  const json = JSON.stringify(msg, (_, v) => typeof v === "bigint" ? v.toString() : v);
  return encoder.encode(json).byteLength;
}
