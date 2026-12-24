// Select the two working orders from a batch of three.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { VoltsSession, VersionedSnapshotEpoch } from "../../clients/typescript/dist/index.js";

const session = new VoltsSession({
  url: process.env.VOLTS_WS_URL ?? "ws://127.0.0.1:9000/v1/ws",
  hello: { rid: "hello", client: "typescript-snapshot" },
});
const batch = randomUUID();
const orders = { "VOD.L": "WORKING", "AIR.PA": "WORKING", AAPL: "FILLED" };
const sid = "desk";
const view = new VersionedSnapshotEpoch();

try {
  await session.open();
  for (const [symbol, status] of Object.entries(orders)) {
    await session.publish("orders", `${batch}-${symbol}`, { batch, symbol, status });
  }

  // Collect every ROWS batch before reading the view.
  session.onData(frame => {
    if (frame.sid === sid) view.apply(frame);
  });
  const where = `/batch = '${batch}' AND /status = 'WORKING'`;
  const [, accepted] = await Promise.all([
    session.waitFor(frame => frame.sid === sid && frame.op === "SNAPSHOT_END"),
    session.subscribe(sid, "orders", where),
  ]);
  assert.ok(view.isComplete() && !view.needsResync());
  const symbols = [...view.rows.values()].map(row => row.data.symbol).sort();
  assert.deepEqual(symbols, ["AIR.PA", "VOD.L"]);
  console.log("Working orders:", ...symbols);
  assert.ok(accepted.epoch !== undefined);
  await session.unsubscribe(sid, accepted.epoch);
} finally {
  session.close();
}
