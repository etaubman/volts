/** P10 fixture consumer for QUERY_DIFF_BATCH. QueryStore still treats ROWS as snapshot-only. */

export interface ViewBatchCut {
  topic: string;
  partition: "0";
  generation: string;
  offset: string;
}

export interface ViewBatchRow {
  key: string;
  version: string;
  data: Record<string, unknown>;
  rank: number;
}

export interface ViewBatchBase {
  sid: string;
  epoch: number;
  dseq: string;
  queryRevision: number;
  cut: ViewBatchCut;
  rows: Array<{ key: string; version: string; data: Record<string, unknown> }>;
}

export interface ViewBatchWelcome {
  capabilities?: unknown;
  extensions?: {
    dx_view_batch_v1?: { version?: unknown };
  };
}

export type ViewBatchOutcome = "staged" | "commit" | "invalidate";

const MAX_PARTS = 16;
const MAX_CHANGED_KEYS = 256;
const REASONS = new Set(["DELETE", "FILTER_EXIT", "WINDOW_EXIT"]);

function object(value: unknown): Record<string, unknown> {
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    throw new Error("Expected object");
  }
  return value as Record<string, unknown>;
}

function id(value: unknown): string {
  if (typeof value !== "string" || !value) throw new Error("Expected nonempty identifier");
  return value;
}

function u64(value: unknown): string {
  if (typeof value !== "string" || !/^(0|[1-9][0-9]{0,19})$/.test(value) || BigInt(value) > 18446744073709551615n) {
    throw new Error("Invalid uint64");
  }
  return value;
}

function natural(value: unknown, max: number): number {
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0 || value > max) {
    throw new Error("Invalid integer");
  }
  return value;
}

/** Rank bounds apply to the committed window, not each intermediate staging image. */
function stagingRank(value: unknown, finalCount: number): number {
  return natural(value, Math.max(finalCount - 1, 0));
}

function cutOf(raw: unknown, topic: string): ViewBatchCut {
  const cut = object(raw);
  if (cut.topic !== topic || cut.partition !== "0") throw new Error("Wrong cut");
  return {
    topic,
    partition: "0",
    generation: id(cut.generation),
    offset: u64(cut.offset),
  };
}

/** Echoed capability names are not proof. Only WELCOME.extensions.dx_view_batch_v1.version === 1 counts. */
export function viewBatchNegotiated(welcome: ViewBatchWelcome): boolean {
  return welcome.extensions?.dx_view_batch_v1?.version === 1;
}

interface Staging {
  group: string;
  parts: number;
  nextPart: number;
  count: number;
  identity: string;
  rows: Map<string, ViewBatchRow>;
  touched: Set<string>;
  changed: number;
  cut: ViewBatchCut;
  dseq: bigint;
}

export class ViewBatchReducer {
  state: "live" | "stale" = "live";
  rows: ViewBatchRow[];
  cut: ViewBatchCut;
  dseq: bigint;
  revision: number;
  checkpoint?: string;
  private staging?: Staging;
  private readonly negotiated: boolean;
  private readonly sid: string;
  private readonly epoch: number;
  private readonly topic: string;

  constructor(base: ViewBatchBase, negotiated: boolean) {
    this.negotiated = negotiated;
    this.sid = base.sid;
    this.epoch = base.epoch;
    this.topic = base.cut.topic;
    this.cut = { ...base.cut };
    this.dseq = BigInt(u64(base.dseq));
    this.revision = base.queryRevision;
    this.rows = base.rows.map((row, rank) => ({ ...row, rank, data: { ...row.data } }));
    this.checkpoint = base.cut.offset;
  }

  visibleKeys(): string[] {
    return this.rows.map((row) => row.key);
  }

  apply(frame: Record<string, unknown>): ViewBatchOutcome {
    if (this.state === "stale") return "invalidate";
    if (frame.sid !== undefined && frame.sid !== this.sid) return "staged";
    try {
      if (frame.op !== "QUERY_DIFF_BATCH") throw new Error("Unexpected delivery");
      if (!this.negotiated) throw new Error("Unnegotiated batch");
      return this.consume(frame);
    } catch {
      this.invalidate();
      return "invalidate";
    }
  }

  timeout(): ViewBatchOutcome {
    if (this.staging) {
      this.invalidate();
      return "invalidate";
    }
    return "staged";
  }

  disconnect(): void {
    this.staging = undefined;
    this.invalidate();
  }

  private consume(frame: Record<string, unknown>): ViewBatchOutcome {
    const dseq = BigInt(u64(frame.dseq));
    if (dseq !== this.dseq + 1n) throw new Error("Delivery gap");
    if (natural(frame.epoch, 4294967295) !== this.epoch) throw new Error("Unknown epoch");
    if (natural(frame.queryRevision, 4294967295) !== this.revision) throw new Error("Unexpected revision");
    if (frame.fromRevision !== this.revision || frame.toRevision !== this.revision) {
      throw new Error("Revision change uses legacy edit framing");
    }
    if (u64(frame.baseOffset) !== this.cut.offset) throw new Error("Base offset mismatch");
    const cut = cutOf(frame.cut, this.topic);
    if (cut.generation !== this.cut.generation || BigInt(cut.offset) < BigInt(this.cut.offset)) {
      throw new Error("Mixed generation or cut");
    }
    if (!Array.isArray(frame.sourceCut) || !frame.sourceCut.length) throw new Error("Invalid source cut");
    const source = cutOf(frame.sourceCut[0], this.topic);
    if (source.generation !== cut.generation || source.offset !== cut.offset) {
      throw new Error("Source cut mismatch");
    }
    const group = id(frame.group);
    const part = natural(frame.part, MAX_PARTS - 1);
    const parts = natural(frame.parts, MAX_PARTS);
    if (parts < 1 || part >= parts) throw new Error("Malformed chunk order");
    const count = natural(frame.count, 4096);
    const identity = JSON.stringify({
      sid: this.sid,
      epoch: this.epoch,
      queryRevision: this.revision,
      fromRevision: frame.fromRevision,
      toRevision: frame.toRevision,
      baseOffset: frame.baseOffset,
      cut,
      sourceCut: frame.sourceCut,
      group,
      parts,
      count,
    });

    if (!this.staging) {
      if (part !== 0) throw new Error("Malformed chunk order");
      if (group !== String(dseq)) throw new Error("Group is not the first dseq");
      this.staging = {
        group,
        parts,
        nextPart: 0,
        count,
        identity,
        rows: new Map(this.rows.map((row) => [row.key, { ...row, data: { ...row.data } }])),
        touched: new Set(),
        changed: 0,
        cut,
        dseq,
      };
    } else if (
      this.staging.group !== group ||
      this.staging.parts !== parts ||
      this.staging.count !== count ||
      this.staging.identity !== identity ||
      part !== this.staging.nextPart
    ) {
      throw new Error("Conflicting group metadata");
    }

    const staging = this.staging;
    const touch = (key: string) => {
      if (staging.touched.has(key)) throw new Error("Duplicate touched key");
      staging.touched.add(key);
      staging.changed += 1;
      if (staging.changed > MAX_CHANGED_KEYS) throw new Error("Changed-key cap");
    };

    if (!Array.isArray(frame.removes) || !Array.isArray(frame.upserts) || !Array.isArray(frame.moves)) {
      throw new Error("Malformed batch arrays");
    }
    for (const raw of frame.removes) {
      const item = object(raw);
      const key = id(item.key);
      touch(key);
      if (!REASONS.has(String(item.reason))) throw new Error("Unknown removal reason");
      u64(item.version);
      if (!staging.rows.delete(key)) throw new Error("Missing removal");
    }
    for (const raw of frame.upserts) {
      const item = object(raw);
      const key = id(item.key);
      touch(key);
      const version = u64(item.version);
      if (BigInt(version) > BigInt(cut.offset)) throw new Error("Row newer than cut");
      staging.rows.set(key, {
        key,
        version,
        data: object(item.data),
        rank: stagingRank(item.rank, staging.count),
      });
    }
    for (const raw of frame.moves) {
      if (!Array.isArray(raw) || raw.length !== 2) throw new Error("Malformed rank move");
      const key = id(raw[0]);
      touch(key);
      const entry = staging.rows.get(key);
      if (!entry) throw new Error("Missing ranked key");
      staging.rows.set(key, { ...entry, rank: stagingRank(raw[1], staging.count) });
    }

    staging.nextPart += 1;
    this.dseq = dseq;
    if (staging.nextPart < staging.parts) return "staged";

    if (staging.rows.size !== staging.count) throw new Error("Conflicting counts");
    const ordered = [...staging.rows.values()].sort((a, b) => a.rank - b.rank);
    const ranks = new Set<number>();
    ordered.forEach((row, index) => {
      if (row.rank !== index || ranks.has(row.rank)) throw new Error("Invalid row rank");
      ranks.add(row.rank);
    });
    this.rows = ordered.map((row) => ({ ...row, data: { ...row.data } }));
    this.cut = cut;
    this.checkpoint = cut.offset;
    this.staging = undefined;
    return "commit";
  }

  private invalidate(): void {
    this.state = "stale";
    this.staging = undefined;
  }
}

export function replayViewBatchCase(
  base: ViewBatchBase,
  frames: Array<Record<string, unknown>>,
  negotiated: boolean,
  timeout = false,
): { outcome: "commit" | "invalidate"; keys: string[]; checkpoint?: string } {
  const reducer = new ViewBatchReducer(base, negotiated);
  let last: ViewBatchOutcome = "staged";
  for (const frame of frames) {
    last = reducer.apply(frame);
    if (last === "invalidate") break;
  }
  if (timeout) last = reducer.timeout();
  if (last === "commit" && reducer.state === "live") {
    return { outcome: "commit", keys: reducer.visibleKeys(), checkpoint: reducer.checkpoint };
  }
  return { outcome: "invalidate", keys: reducer.visibleKeys(), checkpoint: reducer.checkpoint };
}
