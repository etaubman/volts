// Loopback acceptance checks for guide findings V09, V18–V24 and V26–V28.
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { readFile } from "node:fs/promises";
import { withBroker, openSession, getJson } from "./guide-loopback.mjs";

const catalog = JSON.parse(await readFile(new URL("../examples/catalog.json", import.meta.url), "utf8"));

function run(cmd, args) {
  const result = spawnSync(cmd, args, { encoding: "utf8" });
  if (result.status !== 0) {
    throw new Error(`${cmd} ${args.join(" ")} failed\n${result.stdout}\n${result.stderr}`);
  }
  return result.stdout;
}

// V19 · launcher names
const listed = run("./examples/run", ["--list"]);
for (const language of catalog) {
  for (const recipe of language.recipes) {
    assert.match(listed, new RegExp(`\\./examples/run ${language.id} ${recipe.id}\\b`));
  }
}
const unknown = spawnSync("./examples/run", ["all", "sensors"], { encoding: "utf8" });
assert.notEqual(unknown.status, 0);
assert.match(unknown.stderr + unknown.stdout, /unknown example/);
const intro = catalog.filter((language) => language.recipes.some((recipe) => recipe.id === "readings"));
assert.equal(intro.length, 8);

await withBroker(() => [], async ({ url, http }) => {
  // V22 · default topic
  const topics = await getJson(http, "/admin/v1/topics");
  assert.deepEqual(topics.body.topics, ["orders"]);
  assert.equal(topics.body.default, "orders");

  const session = await openSession(url);
  // V23 · lab seed payload
  const seed = { op: "PUBLISH", rid: "seed", topic: "sensors", key: "sensor-a/temp", data: { sensor: "sensor-a", site: "hall-a", temp: 21.4 } };
  const ack = await session.send(seed);
  assert.equal(ack.at(-1).level, "APPLIED");
  session.ws.send(JSON.stringify({ op: "SUBSCRIBE", rid: "watch", sid: "warm-1", topic: "sensors", mode: "snapshot_live", where: "/temp > 20" }));
  let rows;
  for (let i = 0; i < 20; i++) {
    const msg = await session.next();
    if (msg.op === "ROWS") rows = msg;
    if (msg.op === "SNAPSHOT_END") break;
  }
  assert.equal(rows.rows[0].data.orderId, "sensor-a/temp");
  assert.equal(rows.rows[0].data.temp, 21.4);
  assert.equal(rows.rows[0].data.sensorId, undefined);

  // V24 · core vs extension typing
  await session.send({ op: "PUBLISH", rid: "n10", topic: "sensors", key: "N-10", data: { status: "ONLINE", threshold: 10, value: 10 } });
  await session.send({ op: "PUBLISH", rid: "t10", topic: "sensors", key: "T-10", data: { status: "ONLINE", threshold: "10", value: "10" } });
  await session.send({ op: "PUBLISH", rid: "z0", topic: "sensors", key: "Z-0", data: { status: "ONLINE", threshold: 0, value: 0 } });
  await session.send({ op: "PUBLISH", rid: "miss", topic: "sensors", key: "M-1", data: { status: "ONLINE" } });
  session.ws.send(JSON.stringify({ op: "SUBSCRIBE", rid: "f", sid: "num", topic: "sensors", mode: "snapshot_live", where: "/threshold > 2" }));
  const keys = [];
  for (let i = 0; i < 20; i++) {
    const msg = await session.next();
    if (msg.op === "ROWS") keys.push(...msg.rows.map((row) => row.key));
    if (msg.op === "SNAPSHOT_END") break;
  }
  assert.ok(keys.includes("N-10"));
  session.close();
});

await withBroker(() => [], async ({ url, http }) => {
  const session = await openSession(url);
  await session.send({ op: "PUBLISH", rid: "p", topic: "sensors", key: "S-1048", data: { sensor: "sensor-a", site: "hall-a", status: "ONLINE", threshold: 120000, value: 0 } });
  const topics = await getJson(http, "/admin/v1/topics");
  assert.ok(topics.body.topics.includes("orders"));
  assert.ok(topics.body.topics.includes("sensors"));
  session.close();
});

// V26 · expiration
await withBroker(() => [], async ({ url }) => {
  const session = await openSession(url);
  await session.send({ op: "PUBLISH", rid: "keep", topic: "guide.presence", key: "site-7", data: { site: "hall-a", status: "ONLINE", value: 0 } });
  await session.send({
    op: "PUBLISH", rid: "ttl", topic: "guide.presence", key: "site-8", expiration: 1,
    data: { site: "hall-a", status: "ONLINE", value: 1 },
  });
  session.ws.send(JSON.stringify({ op: "SUBSCRIBE", rid: "s", sid: "cache", topic: "guide.presence", mode: "snapshot_live" }));
  const initial = [];
  for (let i = 0; i < 20; i++) {
    const msg = await session.next();
    if (msg.op === "ROWS") initial.push(...msg.rows.map((row) => row.key));
    if (msg.op === "SNAPSHOT_END") break;
  }
  assert.deepEqual(initial.sort(), ["site-7", "site-8"]);
  await new Promise((resolve) => setTimeout(resolve, 1500));
  let removed = false;
  session.ws.send(JSON.stringify({ op: "SUBSCRIBE", rid: "s2", sid: "cache-2", topic: "guide.presence", mode: "snapshot_live" }));
  const later = [];
  for (let i = 0; i < 20; i++) {
    const msg = await session.next();
    if (msg.op === "ROWS") later.push(...msg.rows.map((row) => row.key));
    if (msg.op === "REMOVE" && msg.reason === "EXPIRED") removed = true;
    if (msg.op === "SNAPSHOT_END" && msg.sid === "cache-2") break;
  }
  assert.ok(later.includes("site-7"));
  assert.ok(!later.includes("site-8") || removed);
  session.close();
});

// V28 · volatile receipt
await withBroker(() => [], async ({ url }) => {
  const session = await openSession(url);
  const ack = await session.send({ op: "PUBLISH", rid: "w", topic: "sensors", key: "R-1", data: { status: "ONLINE", value: 1 } });
  assert.equal(ack.at(-1).level, "APPLIED");
  assert.equal(ack.at(-1).achieved, "APPLIED");
  session.close();
});

await withBroker((dir) => ["--data-dir", dir], async ({ url }) => {
  const session = await openSession(url, { capabilities: ["dx_extensions_v1", "strict_receipt"] });
  assert.equal(session.welcome.extensions.strict_receipt.floor, "DURABLE");
  const ack = await session.send({ op: "PUBLISH", rid: "d", topic: "sensors", key: "R-2", receipt: "DURABLE", data: { status: "ONLINE", value: 2 } });
  assert.equal(ack.at(-1).achieved, "DURABLE");
  session.close();
});

console.log("Guide P1 loopback checks passed.");
