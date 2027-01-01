import { SnapshotEpoch, type VoltsSession, type WireMessage } from "@volts/client";

export class GridSubscription {
  readonly grid = new SnapshotEpoch();
  epoch?: number;
  started = false;

  constructor(readonly sid: string, readonly where: string) {}
}

// One owner per socket. The observer runs synchronously before the promise
// returned by send settles, including for a snapshot sent in the same turn.
export class GridSubscriptions {
  active?: GridSubscription;
  pending?: GridSubscription;
  private sequence = 0;
  private disposed = false;

  constructor(
    private readonly session: Pick<VoltsSession, "send" | "unsubscribe" | "close">,
    private readonly topic: string,
    private readonly changed: (message: string) => void,
  ) {}

  request(where: string): void {
    this.cancel();
    const sid = "console-" + ++this.sequence;
    const slot = this.pending = new GridSubscription(sid, where);
    this.changed("Loading snapshot…");
    void this.session.send({
      op: "SUBSCRIBE", rid: sid, sid, where, topic: this.topic, mode: "snapshot_live",
    }).then(reply => {
      if (this.disposed || reply.op === "ERROR") return;
      if (reply.op !== "ACCEPTED" || reply.sid !== sid || !Number.isSafeInteger(reply.epoch)) {
        this.fail("Invalid subscription reply");
      } else if (slot.epoch === undefined) {
        // Cancelled before ACCEPTED. Retire the broker generation as soon as known.
        this.retire(sid, reply.epoch!);
      }
    }).catch(() => this.fail("Subscription outcome unknown"));
  }

  cancel(): void {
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
    this.disposed = true;
    this.pending = this.active = undefined;
  }

  // Only the accepted stream can reach the tape, worker or inspector.
  receive(msg: WireMessage): boolean {
    if (this.disposed) return false;
    const slot = this.pending;
    if (msg.op === "ERROR") {
      if (slot && (msg.rid === slot.sid || msg.sid === slot.sid)) {
        this.cancel();
      } else if (this.active && msg.sid === this.active.sid) {
        this.active = undefined;
      } else if (msg.rid?.startsWith("console-") || msg.sid) return false;
      this.changed("Broker error · " + String(msg.code ?? "Request refused").slice(0, 100));
      return true;
    }
    if (msg.op === "ACCEPTED") {
      if (slot && msg.sid === slot.sid && msg.rid === slot.sid && Number.isSafeInteger(msg.epoch)) {
        slot.epoch = msg.epoch;
      }
      return false;
    }
    if (!msg.sid) return msg.op === "ACK" || msg.op === "PONG";
    if (slot && msg.sid === slot.sid && slot.epoch !== undefined && msg.epoch === slot.epoch) {
      if (msg.op === "END") {
        this.pending = undefined;
        this.changed("Subscription ended · " + String(msg.reason ?? "snapshot incomplete"));
        return false;
      }
      if (msg.op === "SNAPSHOT_BEGIN") slot.started = true;
      if (!slot.started) return false;
      slot.grid.apply(msg);
      if (!slot.grid.isComplete()) return false;
      if (msg.count !== undefined && String(msg.count) !== String(slot.grid.rows.size)) {
        this.cancel();
        this.changed("Incomplete snapshot · row count mismatch");
        return false;
      }
      const old = this.active;
      this.active = slot;
      this.pending = undefined;
      this.changed("");
      if (old) this.retire(old.sid, old.epoch!);
      return true;
    }
    const current = this.active;
    if (!current || msg.sid !== current.sid || msg.epoch !== current.epoch) return false;
    if (msg.op === "END") {
      this.active = undefined;
      this.changed("Subscription ended · " + String(msg.reason ?? "refresh required"));
      return false;
    }
    if (["ROWS", "SNAPSHOT_BEGIN", "SNAPSHOT_END"].includes(msg.op)) return false;
    current.grid.apply(msg);
    return true;
  }
}
