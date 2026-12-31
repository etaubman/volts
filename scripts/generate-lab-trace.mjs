// Capture the message-lab session from a loopback broker. Normalize only IDs and times.
import { writeFile } from "node:fs/promises";
import { withBroker, openSession } from "./guide-loopback.mjs";

function normalize(frame) {
  const copy = structuredClone(frame);
  if (copy.sessionId) copy.sessionId = "guide-1";
  if (copy.generation) copy.generation = "g1";
  if (copy.topicId) copy.topicId = "sensors-1";
  delete copy.serverTime;
  delete copy.ts;
  return copy;
}

async function collectSnapshot(session, sid) {
  const frames = [];
  for (let i = 0; i < 20; i++) {
    const msg = await session.next();
    if (msg.sid && msg.sid !== sid) continue;
    frames.push(normalize(msg));
    if (msg.op === "SNAPSHOT_END" || msg.op === "ERROR") break;
  }
  return frames;
}

async function capture(delta) {
  return withBroker(() => [], async ({ url }) => {
    const session = await openSession(url);
    const hello = [
      { op: "HELLO", rid: "hello", versions: [1], client: "sensor-dashboard" },
      normalize(session.welcome),
    ];
    const seedPub = { op: "PUBLISH", rid: "seed", topic: "sensors", key: "sensor-a/temp", data: { sensor: "sensor-a", site: "hall-a", temp: 21.4 } };
    const seed = [seedPub, ...(await session.send(seedPub)).map(normalize)];
    const traces = {};
    for (const working of [true, false]) {
      const sid = working ? "warm-1" : "all-1";
      const sub = {
        op: "SUBSCRIBE", rid: "watch", sid, topic: "sensors", mode: "snapshot_live", delta,
        ...(working ? { where: "/temp > 20" } : {}),
      };
      session.ws.send(JSON.stringify(sub));
      const accepted = [];
      for (let i = 0; i < 10; i++) {
        const msg = normalize(await session.next());
        accepted.push(msg);
        if (msg.op === "ACCEPTED" || msg.op === "ERROR") break;
      }
      const snap = await collectSnapshot(session, sid);
      traces[`${working ? "warm" : "all"}-${delta ? "delta" : "full"}-open`] = [sub, ...accepted, snap];
    }
    session.close();

    const live = await openSession(url);
    const sid = "warm-1";
    live.ws.send(JSON.stringify({ op: "SUBSCRIBE", rid: "watch", sid, topic: "sensors", mode: "snapshot_live", where: "/temp > 20", delta }));
    await collectSnapshot(live, sid);
    const partial = { op: "PUBLISH", rid: "partial", topic: "sensors", key: "sensor-a/temp", data: { sensor: "sensor-a", site: "hall-a", temp: 22 } };
    live.ws.send(JSON.stringify(partial));
    const partialFrames = [];
    for (let i = 0; i < 10; i++) {
      const msg = normalize(await live.next());
      partialFrames.push(msg);
      if (partialFrames.some((f) => f.op === "ACK") && partialFrames.some((f) => f.op === "UPSERT")) break;
    }
    const finish = { op: "PUBLISH", rid: "finish", topic: "sensors", key: "sensor-a/temp", data: { sensor: "sensor-a", site: "hall-a", temp: 18.6 } };
    live.ws.send(JSON.stringify(finish));
    const finishFrames = [];
    for (let i = 0; i < 10; i++) {
      const msg = normalize(await live.next());
      finishFrames.push(msg);
      if (finishFrames.some((f) => f.op === "ACK") && finishFrames.some((f) => f.op === "REMOVE" || f.op === "UPSERT")) break;
    }
    live.close();
    return { hello, seed, traces, partial: [partial, ...partialFrames], finish: [finish, ...finishFrames], delta };
  });
}

const full = await capture(false);
const delta = await capture(true);
const payload = {
  source: "loopback flux.json.v1 session",
  normalized: ["sessionId", "generation", "topicId"],
  note: "Display uses captured data objects. The Node walkthrough filters on status; this lab filters on temp.",
  full,
  delta,
};
await writeFile(new URL("../website/data/lab-capture.json", import.meta.url), JSON.stringify(payload, null, 2) + "\n");
console.log("Wrote website/data/lab-capture.json");
