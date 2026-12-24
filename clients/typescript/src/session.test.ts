import assert from "node:assert/strict";
import test, { type TestContext } from "node:test";
import { VoltsError, VoltsSession } from "./session.js";
import { SUBPROTOCOL } from "./types.js";

class FakeSocket extends EventTarget {
  static readonly OPEN = 1;
  static instance: FakeSocket;
  readyState = 0;
  sent: Record<string, unknown>[] = [];

  constructor(_url: string, protocol: string) {
    super();
    assert.equal(protocol, SUBPROTOCOL);
    FakeSocket.instance = this;
    queueMicrotask(() => {
      this.readyState = FakeSocket.OPEN;
      this.dispatchEvent(new Event("open"));
    });
  }

  send(text: string) {
    const msg = JSON.parse(text);
    this.sent.push(msg);
    if (msg.op === "HELLO") {
      this.receive({ op: "WELCOME", rid: msg.rid, version: 1 });
    }
  }

  receive(msg: Record<string, unknown>) {
    this.dispatchEvent(new MessageEvent("message", { data: JSON.stringify(msg) }));
  }

  close() {
    this.readyState = 3;
    this.dispatchEvent(new Event("close"));
  }
}

async function connect(t: TestContext, timeoutMs = 1000) {
  const original = globalThis.WebSocket;
  globalThis.WebSocket = FakeSocket as unknown as typeof WebSocket;
  const session = new VoltsSession({
    url: "ws://localhost/v1/ws",
    hello: { client: "test", rid: "hello" },
    timeoutMs,
  });
  t.after(() => {
    session.close();
    globalThis.WebSocket = original;
  });
  assert.equal((await session.open()).op, "WELCOME");
  return { session, ws: FakeSocket.instance };
}

test("route replies by ID without losing an early delivery", async (t) => {
  const { session, ws } = await connect(t);
  const observed: string[] = [];
  const stop = session.onData((msg) => observed.push(msg.op));
  const change = session.waitFor((msg) => msg.op === "UPSERT" && msg.sid === "book");
  const first = session.send({ op: "PUBLISH", rid: "first" });
  const second = session.send({ op: "PUBLISH", rid: "second" });
  ws.receive({ op: "UPSERT", sid: "other", key: "B" });
  ws.receive({ op: "UPSERT", sid: "book", key: "A" });
  ws.receive({ op: "ERROR", rid: "second", code: "BAD_SCHEMA" });
  stop();
  ws.receive({ op: "ACK", rid: "first" });
  assert.equal((await change).key, "A");
  assert.equal((await first).op, "ACK");
  assert.equal((await second).code, "BAD_SCHEMA");
  assert.deepEqual(observed, ["UPSERT", "UPSERT", "ERROR"]);
});

test("duplicate IDs cannot replace pending requests and disconnect rejects all waits", async (t) => {
  const { session, ws } = await connect(t);
  const frame = { op: "PUBLISH", rid: "write" };
  const write = session.send(frame);
  await assert.rejects(session.send(frame), /Duplicate pending/);
  const delivery = session.waitFor(() => true);
  ws.close();
  await assert.rejects(write, /closed/);
  await assert.rejects(delivery, /closed/);
  await assert.rejects(session.send(frame), /not open/);
});

test("unanswered requests and delivery waits expire", async (t) => {
  const { session } = await connect(t, 10);
  await assert.rejects(session.send({ op: "PING", rid: "ping" }), /No reply/);
  await assert.rejects(session.waitFor(() => false), /Timed out/);
});

test("malformed frames reject pending work and close the connection", async (t) => {
  const { session, ws } = await connect(t);
  const write = session.send({ op: "PUBLISH", rid: "write" });
  ws.receive({ missing: "op" });
  await assert.rejects(write, /Invalid Volts frame/);
  assert.equal(ws.readyState, 3);
});

test("session helpers send snapshot_live, carry the epoch and surface broker errors", async (t) => {
  const { session, ws } = await connect(t);
  const started = session.subscribe("book", "orders", "/status = 'WORKING'");
  const sub = ws.sent.at(-1)!;
  assert.equal(sub.mode, "snapshot_live");
  assert.equal(sub.where, "/status = 'WORKING'");
  ws.receive({ op: "ACCEPTED", rid: sub.rid, sid: "book", epoch: 4 });
  const accepted = await started;

  const publish = session.publish("orders", "A", { qty: 42 });
  const pub = ws.sent.at(-1)!;
  assert.notEqual(pub.rid, sub.rid);
  ws.receive({ op: "ERROR", rid: pub.rid, code: "BAD_SCHEMA" });
  await assert.rejects(publish, (error) => error instanceof VoltsError && error.frame.code === "BAD_SCHEMA");

  const stopped = session.unsubscribe("book", accepted.epoch!);
  const stop = ws.sent.at(-1)!;
  assert.equal(stop.epoch, 4);
  ws.receive({ op: "ACK", rid: stop.rid });
  assert.equal((await stopped).op, "ACK");
});
