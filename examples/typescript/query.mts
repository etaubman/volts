// Query sensors with the TypeScript fluent builder.
import assert from "node:assert/strict";
import { Client, eq } from "../../clients/typescript/dist/index.js";

const client = await Client.connect({
  url: process.env.VOLTS_WS_URL ?? "ws://127.0.0.1:9000/v1/ws",
  hello: { rid: "hello", client: "typescript-query" },
});
try {
  const sensors = client.topic("sensors");
  await sensors.put("S-1048", { status: "ONLINE", value: "0" });
  const page = await sensors.query().where(eq("status", { type: "string", value: "ONLINE" }))
    .select("status", "value").orderBy("value", "desc").limit(20).get(20);
  assert.ok(page.rows.length >= 1);
  console.log("rows", page.rows.length, "cut", page.cut.offset);
} finally {
  client.close();
}
