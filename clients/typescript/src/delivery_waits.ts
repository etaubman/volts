import type { WireMessage } from "./types.js";

export interface DeliveryMatch {
  sid?: string;
  epoch?: number;
  op?: string;
}

export interface DeliveryWaiter {
  resolve: (msg: WireMessage) => void;
  reject: (error: Error) => void;
  cleanup: () => void;
}

function bucketKey(sid: string | null, epoch: string | null, op: string | null): string {
  return `${sid ?? ""}\x1e${epoch ?? ""}\x1e${op ?? ""}`;
}

function matchingBucketKeys(frame: WireMessage): string[] {
  const sid = frame.sid != null ? String(frame.sid) : undefined;
  const epoch = frame.epoch !== undefined ? String(frame.epoch) : undefined;
  const op = frame.op;
  const sids: (string | null)[] = sid !== undefined ? [sid, null] : [null];
  const epochs: (string | null)[] = epoch !== undefined ? [epoch, null] : [null];
  const ops: (string | null)[] = [op, null];
  const keys: string[] = [];
  for (const s of sids) {
    for (const e of epochs) {
      for (const o of ops) {
        keys.push(bucketKey(s, e, o));
      }
    }
  }
  return keys;
}

/** Resolve structured delivery waits from exact and wildcard index buckets. */
export class DeliveryWaitIndex {
  private readonly buckets = new Map<string, Set<DeliveryWaiter>>();

  register(spec: DeliveryMatch, waiter: DeliveryWaiter): void {
    const key = bucketKey(
      spec.sid ?? null,
      spec.epoch !== undefined ? String(spec.epoch) : null,
      spec.op ?? null,
    );
    const entry = this.buckets.get(key) ?? new Set();
    entry.add(waiter);
    this.buckets.set(key, entry);
    const prior = waiter.cleanup;
    waiter.cleanup = () => {
      prior();
      const bucket = this.buckets.get(key);
      bucket?.delete(waiter);
      if (bucket?.size === 0) {
        this.buckets.delete(key);
      }
    };
  }

  dispatch(frame: WireMessage): void {
    const seen = new Set<DeliveryWaiter>();
    for (const key of matchingBucketKeys(frame)) {
      const bucket = this.buckets.get(key);
      if (!bucket) {
        continue;
      }
      for (const waiter of bucket) {
        if (seen.has(waiter)) {
          continue;
        }
        seen.add(waiter);
        try {
          if (matches(frame, key)) {
            waiter.resolve(frame);
          }
        } catch (error) {
          waiter.reject(error as Error);
        }
      }
    }
  }

  fail(error: Error): void {
    for (const bucket of this.buckets.values()) {
      for (const waiter of bucket) {
        waiter.reject(error);
      }
    }
    this.buckets.clear();
  }
}

function matches(frame: WireMessage, bucket: string): boolean {
  const [sid, epoch, op] = bucket.split("\x1e");
  if (sid && String(frame.sid ?? "") !== sid) {
    return false;
  }
  if (epoch && String(frame.epoch ?? "") !== epoch) {
    return false;
  }
  if (op && frame.op !== op) {
    return false;
  }
  return true;
}