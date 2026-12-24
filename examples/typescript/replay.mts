// Open a new session and recover a change published after a saved offset.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { VoltsSession } from "../../clients/typescript/dist/index.js";

const url = process.env.VOLTS_WS_URL ?? "ws://127.0.0.1:9000/v1/ws";
const key = `TS-${randomUUID()}`;
const sid = "catchup";

async function seed() {
  const writer = new VoltsSession({ url, hello: { rid: "hello", client: "writer" } });
  try {
    await writer.open();
    const first = await writer.publish("orders", key, { filled: "0" });
    const update = await writer.publish("orders", key, { filled: "25" });
    assert.ok(first.offset && update.offset);
    return { saved: first.offset, missed: update.offset };
  } finally {
    writer.close();
  }
}

// Treat the first version as processed. Resume strictly after its offset.
const { saved, missed } = await seed();
const reader = new VoltsSession({ url, hello: { rid: "hello", client: "reader" } });
try {
  await reader.open();
  const [change, reply] = await Promise.all([
    reader.waitFor(frame => frame.sid === sid && frame.op === "UPSERT"),
    reader.send({
      op: "SUBSCRIBE", rid: "resume", sid, topic: "orders",
      where: `/key = '${key}'`, bookmark: saved,
    }).then(frame => {
      assert.equal(frame.op, "ACCEPTED", JSON.stringify(frame));
      return frame;
    }),
  ]);
  assert.equal(change.key, key);
  assert.equal(change.version, missed);
  assert.equal(change.data?.filled, "25");
  console.log("Resumed after", saved, "recovered", key, "at", missed);
  assert.ok(reply.epoch !== undefined);
  await reader.unsubscribe(sid, reply.epoch);
} finally {
  reader.close();
}
