// Replace a reading at a stable key and compare the two publish receipts.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { VoltsSession } from "../../clients/typescript/dist/index.js";

const session = new VoltsSession({
  url: process.env.VOLTS_WS_URL ?? "ws://127.0.0.1:9000/v1/ws",
  hello: { rid: "hello", client: "typescript-publish" },
});
const key = `sensor-a-${randomUUID()}`;

try {
  await session.open();
  let previous: bigint | undefined;
  // Config revisions are integers.
  for (const revision of [7230, 7235]) {
    const reading = { sensor: "sensor-a", revision, ttl: revision + 2 };
    const ack = await session.publish("config", key, reading);
    assert.ok(ack.offset);
    const offset = BigInt(ack.offset);
    if (previous !== undefined) assert.ok(offset > previous);
    console.log(key, "revision", revision, "at offset", ack.offset, ack.achieved);
    previous = offset;
  }
} finally {
  session.close();
}
