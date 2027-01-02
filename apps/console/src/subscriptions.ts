import { SnapshotEpoch, type VoltsSession, type WireMessage } from "@volts/client";

const previewBytes = 8 * 1024 * 1024;
const previewMs = 30_000;
const encoder = new TextEncoder();

export class GridSubscription {
  readonly grid = new SnapshotEpoch();
  epoch?: number;
  started = false;

  bytes = 0;
  position = "unknown";
  snapshot = "unknown";
  readonly deadline = performance.now() + previewMs;

  constructor(readonly sid: string, readonly where: string, readonly preview: boolean) {}

  ingest(msg: WireMessage): void {
    this.grid.apply(msg);
    if (msg.op === "SNAPSHOT_BEGIN") {
      this.snapshot = this.position = this.grid.snapshotCut()["0"] ?? "unknown";
    }
    this.position = msg.offset ?? msg.through?.["0"] ?? this.position;
  }
}

function sample(left: GridSubscription, right: GridSubscription): string {
  const keys: string[] = [];
  for (const key of left.grid.rows.keys()) {
    if (!right.grid.rows.has(key)) keys.push(key);
    if (keys.length === 3) break;
  }
  return keys.join(", ") || "none";
}

// A frozen reading at preview completion. Live traffic continues independently.
function describePreview(current: GridSubscription | undefined, next: GridSubscription): string {
  const count = next.grid.rows.size;
  const summary = `Preview · ${count} rows · snapshot ${next.snapshot}`;
  if (!current) return summary + " · no live baseline";
  return [
    summary,
    `Current ${current.position} / candidate ${next.position} · independent observations`,
    `Sample in · ${sample(next, current)}`,
    `Sample out · ${sample(current, next)}`,
  ].join("\n");
}

// One owner per socket. The observer runs synchronously before the promise
// returned by send settles, including for a snapshot sent in the same turn.
export class GridSubscriptions {
  active?: GridSubscription;
  pending?: GridSubscription;
  canRefresh = false;
  private timer?: ReturnType<typeof setTimeout>;
  private awaiting?: string;
  private sequence = 0;
  private disposed = false;

  constructor(
    private readonly session: Pick<VoltsSession, "send" | "unsubscribe" | "close">,
    private readonly topic: string,
    private readonly changed: (message: string) => void,
  ) {}

  request(where: string, preview = false, gap = false): void {
    if (this.disposed) return;
    this.cancel();
    this.canRefresh = false;
    const sid = "console-" + ++this.sequence;
    const slot = this.pending = new GridSubscription(sid, where, preview);
    if (preview) this.timer = setTimeout(() => this.expire(slot), previewMs);
    this.changed(gap ? "Refresh gap · previous subscription stopped" : preview ? "Preparing preview…" : "Loading snapshot…");
    // Coalesce rapid edits until the broker assigns an epoch to the last
    // request. Its unsubscribe must precede the next subscribe on this socket.
    if (!this.awaiting) this.submit(slot);
  }

  private submit(slot: GridSubscription): void {
    const { sid, where } = slot;
    this.awaiting = sid;
    void this.session.send({
      op: "SUBSCRIBE", rid: sid, sid, where: where || undefined, topic: this.topic, mode: "snapshot_live",
    }).then(reply => {
      if (this.disposed) return;
      if (reply.op !== "ERROR" &&
          (reply.op !== "ACCEPTED" || reply.sid !== sid || !Number.isSafeInteger(reply.epoch))) {
        this.fail("Invalid subscription reply");
        return;
      } else if (reply.op === "ACCEPTED" && slot.epoch === undefined) {
        // Cancelled before ACCEPTED. Retire the broker generation as soon as known.
        this.retire(sid, reply.epoch!);
      }
      if (this.awaiting === sid) {
        this.awaiting = undefined;
        if (this.pending && this.pending !== slot) this.submit(this.pending);
      }
    }).catch(() => this.fail("Subscription outcome unknown"));
  }

  private expire(slot: GridSubscription): void {
    if (slot !== this.pending) return;
    this.cancel();
    this.changed("Preview expired · run Preview again");
  }

  apply(): boolean {
    const slot = this.pending;
    if (!slot?.grid.isComplete()) return false;
    if (slot.preview && performance.now() >= slot.deadline) {
      this.expire(slot);
      return false;
    }
    clearTimeout(this.timer);
    const old = this.active;
    this.active = slot;
    this.pending = undefined;
    this.changed("");
    if (old) this.retire(old.sid, old.epoch!);
    return true;
  }

  refresh(where: string): void {
    if (!this.active || !this.canRefresh) return;
    this.retire(this.active.sid, this.active.epoch!);
    this.active = undefined;
    this.request(where, false, true);
  }

  cancel(): void {
    clearTimeout(this.timer);
    const slot = this.pending;
    this.pending = undefined;
    if (slot?.epoch !== undefined) this.retire(slot.sid, slot.epoch);
  }

  private retire(sid: string, epoch: number): void {
    void this.session.unsubscribe(sid, epoch).catch(() => this.fail("Could not retire subscription"));
  }

  private fail(reason: string): void {
    if (this.disposed) return;
    this.dispose();
    this.changed(reason + " · reconnecting");
    this.session.close();
  }

  dispose(): void {
    clearTimeout(this.timer);
    this.disposed = true;
    this.pending = this.active = undefined;
  }

  // Only the accepted stream can reach the tape, worker or inspector.
  receive(msg: WireMessage): boolean {
    if (this.disposed) return false;
    const slot = this.pending;
    if (msg.op === "ERROR") {
      if (slot && (msg.rid === slot.sid || msg.sid === slot.sid)) {
        this.awaiting = undefined;
        this.canRefresh = !!this.active && msg.code === "NO_SPACE";
        this.cancel();
      } else if (this.active && msg.sid === this.active.sid) {
        this.active = undefined;
        this.cancel();
      } else if (msg.rid?.startsWith("console-") || msg.sid) return false;
      this.changed("Broker error · " + String(msg.code ?? "Request refused").slice(0, 100));
      return true;
    }
    if (msg.op === "ACCEPTED") {
      if (slot && msg.sid === slot.sid && msg.rid === slot.sid && Number.isSafeInteger(msg.epoch)) {
        slot.epoch = msg.epoch;
        this.awaiting = undefined;
      }
      return false;
    }
    if (!msg.sid) return msg.op === "ACK" || msg.op === "PONG";
    if (slot && msg.sid === slot.sid && slot.epoch !== undefined && msg.epoch === slot.epoch) {
      if (msg.op === "END") {
        clearTimeout(this.timer);
        this.pending = undefined;
        this.changed("Subscription ended · " + String(msg.reason ?? "snapshot incomplete"));
        return false;
      }
      if (slot.preview) {
        if (performance.now() >= slot.deadline) {
          this.expire(slot);
          return false;
        }
        // Charge cumulative input, including overwritten rows and live changes.
        slot.bytes += encoder.encode(JSON.stringify(msg)).length;
        if (slot.bytes > previewBytes) {
          this.cancel();
          this.changed("Preview exceeds 8 MiB · narrow the filter");
          return false;
        }
      }
      if (msg.op === "SNAPSHOT_BEGIN" && !slot.started) slot.started = true;
      else if (msg.op === "SNAPSHOT_BEGIN") return false;
      if (!slot.started) return false;
      const ready = slot.grid.isComplete();
      slot.ingest(msg);
      if (ready || !slot.grid.isComplete()) return false;
      if (msg.count !== undefined && String(msg.count) !== String(slot.grid.rows.size)) {
        this.cancel();
        this.changed("Incomplete snapshot · row count mismatch");
        return false;
      }
      if (!slot.preview) return this.apply();
      this.changed(describePreview(this.active, slot));
      return false;
    }
    const current = this.active;
    if (!current || msg.sid !== current.sid || msg.epoch !== current.epoch) return false;
    if (msg.op === "END") {
      this.active = undefined;
      this.cancel();
      this.changed("Subscription ended · " + String(msg.reason ?? "refresh required"));
      return false;
    }
    if (["ROWS", "SNAPSHOT_BEGIN", "SNAPSHOT_END"].includes(msg.op)) return false;
    current.ingest(msg);
    return true;
  }
}
