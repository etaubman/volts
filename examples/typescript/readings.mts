import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { VoltsSession, VersionedSnapshotEpoch } from "../../clients/typescript/dist/index.js";
import type { WireMessage } from "../../clients/typescript/dist/index.js";

const session = new VoltsSession({
  url: process.env.VOLTS_WS_URL ?? "ws://127.0.0.1:9000/v1/ws",
  hello: { rid: "hello", client: "typescript-readings" },
});
const key = `TS-${randomUUID()}`;
const sid = `online-${key}`;
const topic = "sensors";
const view = new VersionedSnapshotEpoch();

function delivery(op: string) {
  return session.waitFor((msg: WireMessage) => {
    if (msg.sid !== sid) return false;
    if (["END", "GAP", "ERROR"].includes(msg.op)) throw new Error(JSON.stringify(msg));
    return msg.op === op;
  });
}

async function publish(value: string) {
  const reply = await session.publish(topic, key, {
    sensor: "sensor-a", site: "hall-a", status: "ONLINE", value,
  });
  assert.equal(reply.level, "APPLIED");
  return reply;
}

try {
  await session.open();
  session.onData((msg) => {
    if (msg.sid === sid) view.apply(msg);
  });

  const seed = await publish("0");
  const [, accepted] = await Promise.all([
    delivery("SNAPSHOT_END"), session.subscribe(sid, topic, `/key = '${key}'`),
  ]);
  assert.ok(view.isComplete());
  assert.equal(view.rows.get(key)?.version, seed.offset);
  assert.equal(view.rows.get(key)?.data.value, "0");
  console.log("Snapshot", key, "update", view.rows.get(key)?.data.value);

  // Either frame can arrive first. Start listening before publishing the change.
  const [change, ack] = await Promise.all([delivery("UPSERT"), publish("25")]);
  assert.equal(change.key, key);
  assert.equal(change.version, ack.offset);
  assert.equal(view.rows.get(key)?.data.value, "25");
  assert.ok(!view.needsResync());
  console.log("Live", key, "update", change.data?.value, "ACK", ack.offset);
  assert.ok(accepted.epoch !== undefined);
  await session.unsubscribe(sid, accepted.epoch);
} finally {
  session.close();
}
