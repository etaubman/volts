import assert from "node:assert/strict";
import test, { type TestContext } from "node:test";
import { VoltsError, VoltsSession } from "./session.js";
import { SUBPROTOCOL, type WireMessage } from "./types.js";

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
      if (this.readyState !== 0) return;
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

function mockSession(t: TestContext, hello = { client: "test", rid: "hello" }, timeoutMs?: number) {
  const original = globalThis.WebSocket;
  globalThis.WebSocket = FakeSocket as unknown as typeof WebSocket;
  const session = new VoltsSession({
    url: "ws://localhost/v1/ws",
    hello,
    timeoutMs,
  });
  t.after(() => {
    session.close();
    globalThis.WebSocket = original;
  });
  return session;
}

async function connect(t: TestContext, timeoutMs = 1000) {
  const session = mockSession(t, undefined, timeoutMs);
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

test("a handshake timeout closes the socket and a fresh connection has independent waits", async (t) => {
  const options = { url: "ws://localhost/v1/ws", hello: { client: "test", rid: "hello" } };
  const session = mockSession(t, options.hello, 10);
  const opened = session.open();
  const previous = FakeSocket.instance;
  previous.send = () => {};
  await assert.rejects(opened, /No reply for hello/);
  assert.equal(previous.readyState, 3);
  await assert.rejects(session.open(), /new VoltsSession/);

  const fresh = new VoltsSession(options);
  t.after(() => fresh.close());
  assert.equal((await fresh.open()).op, "WELCOME");
  const pending = fresh.publish("orders", "A", {});
  const current = FakeSocket.instance;
  const rid = current.sent.at(-1)!.rid;
  previous.receive({ op: "ACK", rid, offset: "old" });
  current.receive({ op: "ACK", rid, offset: "new" });
  assert.equal((await pending).offset, "new");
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

test("authenticated HELLO forwards the caller's capabilities and negotiates only once", async (t) => {
  const hello = { client: "desk", rid: "auth", token: "test-token", capabilities: ["snapshot"] };
  const session = mockSession(t, hello);
  await assert.rejects(session.waitFor(() => true), /not open/);
  await assert.rejects(session.publish("orders", "A", {}), /not open/);
  await session.open();
  const ws = FakeSocket.instance;
  assert.deepEqual(ws.sent, [{ ...hello, op: "HELLO", versions: [1] }]);
  await assert.rejects(session.open(), /new VoltsSession/);
  assert.deepEqual(await session.send({ op: "PONG" }), { op: "UNKNOWN" });
  assert.deepEqual(ws.sent[1], { op: "PONG" });
});

test("an empty HELLO ID fails before sending any frame", async (t) => {
  const session = mockSession(t, { client: "desk", rid: "" });
  await assert.rejects(session.open(), /HELLO requires a request ID/);
  assert.deepEqual(FakeSocket.instance.sent, []);
  assert.equal(FakeSocket.instance.readyState, 3);
});

for (const reply of [{ op: "WELCOME", version: 2 }, { op: "ERROR", code: "UNAUTHORIZED" }]) {
  test("invalid handshake closes the socket on " + reply.op, async (t) => {
    const session = mockSession(t);
    const opened = session.open();
    const ws = FakeSocket.instance;
    ws.send = (text: string) => ws.receive({ ...reply, rid: JSON.parse(text).rid });
    await assert.rejects(opened, (error) => {
      assert.ok(error instanceof VoltsError);
      assert.equal(error.message, "Unexpected reply: " + (reply.code ?? reply.op));
      assert.deepEqual(error.frame, { ...reply, rid: "hello" });
      return true;
    });
    assert.equal(ws.readyState, 3);
  });
}

test("throwing predicates reject only their own wait and identical predicates each resolve", async (t) => {
  const { session, ws } = await connect(t);
  const predicate = () => true;
  const broken = session.waitFor(() => { throw new Error("bad selector"); });
  const a = session.waitFor(predicate);
  const b = session.waitFor(predicate);
  ws.receive({ op: "PONG" });
  await assert.rejects(broken, /bad selector/);
  assert.equal((await a).op, "PONG");
  assert.equal((await b).op, "PONG");
});

test("synchronous send errors release the request ID", async (t) => {
  const { session, ws } = await connect(t);
  const write = { op: "PING", rid: "custom" };
  ws.send = () => { throw new Error("transport failure"); };
  await assert.rejects(session.send(write), /transport failure/);
  ws.send = FakeSocket.prototype.send;
  const retry = session.send(write);
  ws.receive({ op: "PONG", rid: "custom" });
  assert.equal((await retry).op, "PONG");
});

test("a transport error rejects both requests and delivery waits", async (t) => {
  const { session, ws } = await connect(t);
  const reply = session.publish("orders", "A", {});
  const item = session.waitFor(() => true);
  ws.dispatchEvent(new Event("error"));
  await Promise.all([assert.rejects(reply, /WebSocket error/), assert.rejects(item, /WebSocket error/)]);
});

test("structured delivery waits resolve targeted subscriptions in bulk", async (t) => {
  const { session, ws } = await connect(t);
  const structured = Array.from({ length: 6 }, (_, i) =>
    session.waitForDelivery({ sid: `s${i}`, op: "UPSERT" }),
  );
  ws.receive({ op: "UPSERT", sid: "s0", key: "K" });
  assert.equal((await structured[0]).key, "K");
  ws.receive({ op: "UPSERT", sid: "s5", key: "L" });
  assert.equal((await structured[5]).key, "L");
  for (const pending of structured) {
    void pending.catch(() => {});
  }
});

test("structured waits honor epoch wildcards, overlap and timeout cleanup", async (t) => {
  const { session, ws } = await connect(t);
  const anyEpoch = session.waitForDelivery({ sid: "book", op: "SNAPSHOT_END" });
  const exactEpoch = session.waitForDelivery({ sid: "book", epoch: 4, op: "SNAPSHOT_END" });
  ws.receive({ op: "SNAPSHOT_END", sid: "book", epoch: 4 });
  assert.equal((await anyEpoch).epoch, 4);
  assert.equal((await exactEpoch).epoch, 4);
  await assert.rejects(session.waitForDelivery({ op: "PONG" }), /Timed out/);
});

test("explicit close rejects work and prevents new delivery waits", async (t) => {
  const { session } = await connect(t);
  const item = session.waitFor(() => true);
  session.close();
  await assert.rejects(item, /Session closed/);
  await assert.rejects(session.waitFor(() => true), /not open/);
});
