// Replace a quote at a stable key and compare the two publish receipts.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { VoltsSession } from "../../clients/typescript/dist/index.js";

const session = new VoltsSession({
  url: process.env.VOLTS_WS_URL ?? "ws://127.0.0.1:9000/v1/ws",
  hello: { rid: "hello", client: "typescript-publish" },
});
const key = `VOD.L-${randomUUID()}`;

try {
  await session.open();
  let previous: bigint | undefined;
  // Prices are integers in hundredths of a penny.
  for (const bid of [7230, 7235]) {
    const quote = { symbol: "VOD.L", bid, ask: bid + 2 };
    const ack = await session.publish("quotes", key, quote);
    assert.ok(ack.offset);
    const offset = BigInt(ack.offset);
    if (previous !== undefined) assert.ok(offset > previous);
    console.log(key, "bid", bid, "at offset", ack.offset, ack.achieved);
    previous = offset;
  }
} finally {
  session.close();
}
