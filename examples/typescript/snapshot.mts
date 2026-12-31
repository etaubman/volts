// Select the two online sensors from a batch of three.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { VoltsSession, VersionedSnapshotEpoch } from "../../clients/typescript/dist/index.js";

const session = new VoltsSession({
  url: process.env.VOLTS_WS_URL ?? "ws://127.0.0.1:9000/v1/ws",
  hello: { rid: "hello", client: "typescript-snapshot" },
});
const batch = randomUUID();
const sensors = { "sensor-a": "ONLINE", "sensor-d": "ONLINE", "sensor-e": "OFFLINE" };
const sid = "site";
const view = new VersionedSnapshotEpoch();

try {
  await session.open();
  for (const [sensor, status] of Object.entries(sensors)) {
    await session.publish("sensors", `${batch}-${sensor}`, { batch, sensor, status });
  }

  // Collect every ROWS batch before reading the view.
  session.onData(frame => {
    if (frame.sid === sid) view.apply(frame);
  });
  const where = `/batch = '${batch}' AND /status = 'ONLINE'`;
  const [, accepted] = await Promise.all([
    session.waitFor(frame => frame.sid === sid && frame.op === "SNAPSHOT_END"),
    session.subscribe(sid, "sensors", where),
  ]);
  assert.ok(view.isComplete() && !view.needsResync());
  const symbols = [...view.rows.values()].map(row => row.data.sensor).sort();
  assert.deepEqual(symbols, ["sensor-a", "sensor-d"]);
  console.log("Online sensors:", ...symbols);
  assert.ok(accepted.epoch !== undefined);
  await session.unsubscribe(sid, accepted.epoch);
} finally {
  session.close();
}
