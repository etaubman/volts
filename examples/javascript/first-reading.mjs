// Node.js 24+ with no packages. Use a disposable development broker.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { on, once } from "node:events";

const topic = "sensors";
const key = `JS-${randomUUID()}`;
const sid = `online-${key}`;
const url = process.env.VOLTS_WS_URL ?? "ws://127.0.0.1:9000/v1/ws";
const ws = new WebSocket(url, "flux.json.v1");
const closed = new AbortController();
const signal = AbortSignal.any([closed.signal, AbortSignal.timeout(15_000)]);
ws.onerror = () => closed.abort(new Error("WebSocket failed. Check the broker URL."));
ws.onclose = (event) => closed.abort(new Error(`WebSocket closed ${event.code}`));

// Keep a single inbox. The live change can arrive before the write ACK.
const inbox = on(ws, "message", { signal });
let nextSequence = 1n;
async function request(frame, ...required) {
  ws.send(JSON.stringify(frame));
  const received = {};
  while (required.some((op) => !received[op])) {
    const { value: [event] } = await inbox.next();
    const msg = JSON.parse(event.data);
    if (msg.op === "ERROR" || msg.op === "GAP") throw new Error(JSON.stringify(msg));
    if (msg.sid === sid && msg.dseq != null) {
      assert.equal(BigInt(msg.dseq), nextSequence++, "delivery gap");
    }
    const reply = ["WELCOME", "ACK", "ACCEPTED"].includes(msg.op);
    if (reply ? msg.rid === frame.rid : msg.sid === sid) received[msg.op] = msg;
  }
  return received;
}

async function publish(rid, status, value, ...deliveries) {
  const messages = await request({
    op: "PUBLISH", rid, topic, key,
    data: { sensor: "sensor-a", site: "hall-a", status, value, threshold: 120000 },
  }, "ACK", ...deliveries);
  assert.equal(messages.ACK.level, "APPLIED");
  return messages;
}

try {
  await once(ws, "open", { signal });
  const { WELCOME } = await request({
    op: "HELLO", rid: "hello", versions: [1], client: "javascript-readings",
  }, "WELCOME");
  assert.equal(WELCOME.version, 1);

  const seed = await publish("seed", "ONLINE", 0);
  // The filter selects one key. A general subscriber must collect all ROWS batches.
  const { ACCEPTED, ROWS, SNAPSHOT_END } = await request({
    op: "SUBSCRIBE", rid: "watch", sid, topic, mode: "snapshot_live",
    where: `/key = '${key}' AND /status = 'ONLINE'`,
  }, "ACCEPTED", "SNAPSHOT_BEGIN", "ROWS", "SNAPSHOT_END");
  assert.equal(String(SNAPSHOT_END.count), "1");
  assert.equal(ROWS.rows[0].key, key);
  assert.equal(ROWS.rows[0].version, seed.ACK.offset);
  console.log("Snapshot", key, "online");

  const { UPSERT, ACK } = await publish("partial", "ONLINE", 54000, "UPSERT");
  assert.equal(UPSERT.key, key);
  assert.equal(UPSERT.version, ACK.offset);
  assert.equal(String(UPSERT.data.value), "54000");
  console.log("Live", key, "update", UPSERT.data.value, "ACK", ACK.offset);

  const { REMOVE } = await publish("finish", "OFFLINE", 120000, "REMOVE");
  assert.equal(REMOVE.key, key);
  assert.equal(REMOVE.reason, "FILTER_EXIT");
  console.log("Left the online set", REMOVE.reason);

  await request({
    op: "UNSUBSCRIBE", rid: "stop", sid, epoch: ACCEPTED.epoch,
  }, "END", "ACK");
  console.log("Unsubscribed. The offline sensor remains on the topic.");
} catch (error) {
  throw signal.reason ?? error;
} finally {
  await inbox.return();
  ws.close();
}
