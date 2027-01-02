import { describe, expect, it, vi } from "vitest";
import type { WireMessage } from "@volts/client";
import { GridSubscriptions } from "./subscriptions.js";

function setup() {
  const replies: Array<(frame: WireMessage) => void> = [];
  const send = vi.fn((_request: Record<string, unknown>) =>
    new Promise<WireMessage>(resolve => replies.push(resolve)));
  const unsubscribe = vi.fn(async () => ({ op: "ACK" }));
  const close = vi.fn();
  const notice = vi.fn();
  const owner = new GridSubscriptions({ send, unsubscribe, close }, "orders", notice);
  function start(where: string, epoch = 7, preview = false) {
    owner.request(where, preview);
    const { rid, sid } = send.mock.calls.at(-1)![0] as { rid: string; sid: string };
    const reply = (msg: WireMessage) => {
      const frame = { rid, sid, epoch, ...msg };
      replies.shift()!(frame);
      owner.receive(frame);
    };
    const deliver = (op: string, extra = {}) => owner.receive({ sid, epoch, op, ...extra });
    return { sid, rid, reply, deliver };
  }
  function complete(where: string) {
    const stream = start(where);
    stream.reply({ op: "ACCEPTED" });
    stream.deliver("SNAPSHOT_BEGIN");
    stream.deliver("ROWS", { rows: [{ key: where, data: {} }] });
    stream.deliver("SNAPSHOT_END", { count: "1" });
    return stream;
  }
  return { owner, notice, start, complete, unsubscribe, close, send };
}

describe("grid subscription ownership", () => {
  it("isolates simultaneous streams at the same epoch and retires only the old one", () => {
    const { owner, complete, start, unsubscribe } = setup();
    const old = complete("old");
    const next = start("new");
    expect(next.sid).not.toBe(old.sid);
    expect(next.rid).not.toBe(old.rid);
    next.reply({ op: "ACCEPTED" });
    next.deliver("SNAPSHOT_END");
    next.deliver("SNAPSHOT_BEGIN");
    next.deliver("ROWS", { rows: [{ key: "new", data: {} }] });
    expect(old.deliver("UPSERT", { key: "during" })).toBe(true);
    expect([...owner.active!.grid.rows.keys()]).toEqual(["old", "during"]);
    expect(unsubscribe).not.toHaveBeenCalled();
    next.deliver("SNAPSHOT_END");
    expect(unsubscribe).toHaveBeenCalledWith(old.sid, 7);
    expect(old.deliver("REMOVE", { key: "new" })).toBe(false);
    expect(next.deliver("REMOVE", { key: "new", epoch: 6 })).toBe(false);
    expect([...owner.active!.grid.rows.keys()]).toEqual(["new"]);
    next.deliver("END");
    expect(owner.active).toBeUndefined();
  });

  it.each(["BAD_SCHEMA", "PERMISSION_DENIED"])("preserves the active grid on %s", code => {
    const { owner, complete, start, notice } = setup();
    const old = complete("old");
    const next = start("bad");
    next.reply({ op: "ERROR", code, sid: undefined });
    expect(notice).toHaveBeenLastCalledWith(expect.stringContaining(code));
    expect(owner.pending).toBeUndefined();
    expect(owner.active?.sid).toBe(old.sid);
    expect(next.deliver("SNAPSHOT_BEGIN")).toBe(false);
  });

  it("cleans up late acceptance and rejects truncated snapshots", async () => {
    const { owner, complete, start, unsubscribe } = setup();
    const old = complete("old");
    const late = start("late");
    owner.cancel();
    late.reply({ op: "ACCEPTED" });
    await Promise.resolve();
    expect(unsubscribe).toHaveBeenCalledWith(late.sid, 7);
    const short = start("short");
    short.reply({ op: "ACCEPTED" });
    short.deliver("SNAPSHOT_BEGIN");
    short.deliver("SNAPSHOT_END", { count: "2" });
    expect(unsubscribe).toHaveBeenCalledWith(short.sid, 7);
    expect(owner.active?.sid).toBe(old.sid);
    owner.dispose();
    expect(old.deliver("UPSERT", { key: "obsolete" })).toBe(false);
  });

  it("closes on uncertain ownership", async () => {
    const { start, close } = setup();
    start("bad").reply({ op: "ACK" });
    await Promise.resolve();
    expect(close).toHaveBeenCalledOnce();
  });

  it("coalesces rapid changes while waiting for the previous epoch", async () => {
    const { owner, start, complete, send, unsubscribe } = setup();
    complete("old");
    const late = start("first", 7, true);
    owner.request("second", true);
    owner.request("last", true);
    expect(send).toHaveBeenCalledTimes(2);
    late.reply({ op: "ACCEPTED" });
    await Promise.resolve();
    expect(unsubscribe).toHaveBeenCalledWith(late.sid, 7);
    expect(send).toHaveBeenCalledTimes(3);
    expect(send.mock.calls[2][0].where).toBe("last");
    expect(late.deliver("ROWS")).toBe(false);
    owner.dispose();
  });

  it("expires complete candidates without affecting live rows", () => {
    vi.useFakeTimers();
    try {
      const { owner, start, complete, unsubscribe } = setup();
      const old = complete("old");
      const next = start("preview", 8, true);
      next.reply({ op: "ACCEPTED" });
      next.deliver("SNAPSHOT_BEGIN");
      expect(owner.apply()).toBe(false);
      next.deliver("SNAPSHOT_END");
      vi.advanceTimersByTime(30_001);
      expect(owner.apply()).toBe(false);
      expect(unsubscribe).toHaveBeenCalledWith(next.sid, 8);
      expect(owner.active?.sid).toBe(old.sid);
    } finally {
      vi.useRealTimers();
    }
  });

  it("charges UTF-8 bytes and rejects oversized staging before rendering", () => {
    const { owner, start, complete, unsubscribe, notice } = setup();
    const old = complete("old");
    const next = start("preview", 8, true);
    next.reply({ op: "ACCEPTED" });
    next.deliver("SNAPSHOT_BEGIN");
    next.deliver("ROWS", { rows: [{ key: "x", data: { field: "€".repeat(3_000_000) } }] });
    expect(unsubscribe).toHaveBeenCalledWith(next.sid, 8);
    expect(owner.active?.sid).toBe(old.sid);
    expect(notice).toHaveBeenLastCalledWith(expect.stringContaining("8 MiB"));
    expect(owner.apply()).toBe(false);
  });

  it("opens a gap only on explicit refresh after a capacity refusal", () => {
    const { owner, start, complete, unsubscribe, notice, send } = setup();
    const old = complete("old");
    owner.refresh("ignored");
    start("next", 8, true).reply({ op: "ERROR", code: "NO_SPACE" });
    expect(unsubscribe).not.toHaveBeenCalled();
    expect(owner.canRefresh).toBe(true);
    owner.refresh("next");
    expect(unsubscribe).toHaveBeenCalledWith(old.sid, 7);
    expect(owner.active).toBeUndefined();
    expect(send.mock.calls.at(-1)![0].where).toBe("next");
    expect(notice).toHaveBeenLastCalledWith(expect.stringContaining("gap"));
  });
});
