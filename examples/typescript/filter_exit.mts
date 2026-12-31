// Observe an offline sensor leaving the online set.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { VoltsSession, VersionedSnapshotEpoch } from "../../clients/typescript/dist/index.js";

const session = new VoltsSession({
  url: process.env.VOLTS_WS_URL ?? "ws://127.0.0.1:9000/v1/ws",
  hello: { rid: "hello", client: "typescript-filter-exit" },
});
const key = `TS-${randomUUID()}`;
const sid = "online";
const view = new VersionedSnapshotEpoch();

try {
  await session.open();
  await session.publish("sensors", key, { sensor: "sensor-a", status: "ONLINE" });
  session.onData(frame => {
    if (frame.sid === sid) view.apply(frame);
  });
  const where = `/key = '${key}' AND /status = 'ONLINE'`;
  const [, accepted] = await Promise.all([
    session.waitFor(frame => frame.sid === sid && frame.op === "SNAPSHOT_END"),
    session.subscribe(sid, "sensors", where),
  ]);
  assert.ok(view.isComplete() && view.rows.has(key));

  // The reading still exists on the topic, but it no longer matches.
  const [removed, ack] = await Promise.all([
    session.waitFor(frame => frame.sid === sid && frame.op === "REMOVE"),
    session.publish("sensors", key, { sensor: "sensor-a", status: "OFFLINE" }),
  ]);
  assert.equal(removed.key, key);
  assert.ok(ack.offset);
  assert.equal(removed.offset, ack.offset);
  assert.equal(removed.reason, "FILTER_EXIT");
  assert.ok(!view.rows.has(key) && !view.needsResync());
  console.log(key, "left the online set", removed.reason);
  assert.ok(accepted.epoch !== undefined);
  await session.unsubscribe(sid, accepted.epoch);
} finally {
  session.close();
}
