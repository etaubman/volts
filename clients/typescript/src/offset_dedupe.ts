type PartitionId = string;

type PartitionLedger = {
  ranges: Array<{ lo: bigint; hi: bigint }>;
  sparse: Set<bigint>;
  exact: Set<string>;
};

function partitionId(sid: string, epoch: unknown, partition: number, hasOffset: boolean): PartitionId {
  return `${sid}\u0001${String(epoch ?? "")}\u0001${partition}\u0001${hasOffset ? 1 : 0}`;
}

function parseOffsetKey(key: string):
  | { sid: string; epoch: unknown; partition: number; hasOffset: boolean; offset: string }
  | null {
  try {
    const parsed = JSON.parse(key) as unknown;
    if (!Array.isArray(parsed) || parsed.length !== 5) {
      return null;
    }
    const [sid, epoch, partition, hasOffset, offset] = parsed;
    if (typeof sid !== "string" || typeof hasOffset !== "boolean" || typeof offset !== "string") {
      return null;
    }
    const p = typeof partition === "number" ? partition : Number(partition);
    if (!Number.isFinite(p)) {
      return null;
    }
    return { sid, epoch, partition: p, hasOffset, offset };
  } catch {
    return null;
  }
}

function parseCanonicalOffset(offset: string): bigint | null {
  if (!/^\d+$/.test(offset)) {
    return null;
  }
  try {
    return BigInt(offset);
  } catch {
    return null;
  }
}

function inRanges(ranges: PartitionLedger["ranges"], value: bigint): boolean {
  for (const { lo, hi } of ranges) {
    if (value >= lo && value <= hi) {
      return true;
    }
  }
  return false;
}

function coalesceRanges(ranges: PartitionLedger["ranges"]): PartitionLedger["ranges"] {
  if (!ranges.length) {
    return ranges;
  }
  const sorted = [...ranges].sort((a, b) => (a.lo < b.lo ? -1 : a.lo > b.lo ? 1 : 0));
  const out: PartitionLedger["ranges"] = [{ ...sorted[0]! }];
  for (let i = 1; i < sorted.length; i++) {
    const cur = sorted[i]!;
    const last = out[out.length - 1]!;
    if (cur.lo <= last.hi + 1n) {
      if (cur.hi > last.hi) {
        last.hi = cur.hi;
      }
    } else {
      out.push({ ...cur });
    }
  }
  return out;
}

function absorbSparse(ledger: PartitionLedger): void {
  if (!ledger.sparse.size) {
    return;
  }
  for (const value of [...ledger.sparse]) {
    if (inRanges(ledger.ranges, value)) {
      ledger.sparse.delete(value);
    }
  }
}

/** Exact offset ledger with Set-compatible methods for reducer duplicate tracking. */
export class AppliedOffsetSet implements Set<string> {
  readonly [Symbol.toStringTag] = "Set";
  private count = 0;
  private readonly byPartition = new Map<PartitionId, PartitionLedger>();

  get size(): number {
    return this.count;
  }

  has(key: string): boolean {
    const parsed = parseOffsetKey(key);
    if (!parsed) {
      return false;
    }
    const ledger = this.byPartition.get(
      partitionId(parsed.sid, parsed.epoch, parsed.partition, parsed.hasOffset),
    );
    if (!ledger) {
      return false;
    }
    if (ledger.exact.has(key)) {
      return true;
    }
    const asBig = parseCanonicalOffset(parsed.offset);
    if (asBig === null) {
      return ledger.exact.has(parsed.offset);
    }
    if (inRanges(ledger.ranges, asBig) || ledger.sparse.has(asBig)) {
      return true;
    }
    return false;
  }

  add(key: string): this {
    if (this.has(key)) {
      return this;
    }
    const parsed = parseOffsetKey(key);
    if (!parsed) {
      return this;
    }
      const id = partitionId(parsed.sid, parsed.epoch, parsed.partition, parsed.hasOffset);
    let ledger = this.byPartition.get(id);
    if (!ledger) {
      ledger = { ranges: [], sparse: new Set(), exact: new Set() };
      this.byPartition.set(id, ledger);
    }
    const asBig = parseCanonicalOffset(parsed.offset);
    if (asBig === null) {
      ledger.exact.add(key);
      this.count += 1;
      return this;
    }

    let extended = false;
    for (const range of ledger.ranges) {
      if (asBig + 1n === range.lo) {
        range.lo = asBig;
        extended = true;
        break;
      }
      if (asBig - 1n === range.hi) {
        range.hi = asBig;
        extended = true;
        break;
      }
    }
    if (!extended) {
      ledger.sparse.add(asBig);
      ledger.ranges.push({ lo: asBig, hi: asBig });
      ledger.ranges = coalesceRanges(ledger.ranges);
    } else {
      ledger.ranges = coalesceRanges(ledger.ranges);
    }
    absorbSparse(ledger);
    this.count += 1;
    return this;
  }

  delete(_key: string): boolean {
    throw new Error("AppliedOffsetSet does not support delete");
  }

  clear(): void {
    this.byPartition.clear();
    this.count = 0;
  }

  forEach(): void {
    throw new Error("AppliedOffsetSet does not enumerate entries");
  }

  keys(): SetIterator<string> {
    throw new Error("AppliedOffsetSet does not enumerate entries");
  }

  values(): SetIterator<string> {
    throw new Error("AppliedOffsetSet does not enumerate entries");
  }

  entries(): SetIterator<[string, string]> {
    throw new Error("AppliedOffsetSet does not enumerate entries");
  }

  [Symbol.iterator](): SetIterator<string> {
    throw new Error("AppliedOffsetSet does not enumerate entries");
  }
}