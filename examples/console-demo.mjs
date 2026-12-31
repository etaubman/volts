// Deterministic orders feed for the console screenshot walkthrough. Node.js 24+.
// Only run on a disposable, empty, local development broker.
import { readFile } from "node:fs/promises";
import { setTimeout as sleep } from "node:timers/promises";

const fixture = JSON.parse(await readFile(new URL("./console-capture-fixture.json", import.meta.url), "utf8"));
const url = process.env.VOLTS_WS_URL ?? "ws://127.0.0.1:9000/v1/ws";
const admin = process.env.VOLTS_ADMIN_URL ?? "http://127.0.0.1:9100";
if (process.argv[2] !== "--local-demo") throw Error("Expected --local-demo");

const check = await fetch(admin + "/admin/v1/topics");
if (!check.ok) throw Error("Check local admin listener");
const state = await check.json();
if ((state.topics ?? []).some((topic) => topic !== "events" && topic !== "orders")) {
  throw Error("Start an empty development broker before using this example");
}

const sockets = [];
const send = (socket, message) => socket.send(JSON.stringify(message));
let replies = 0, writes = 0, failure;

async function connect(id) {
  const socket = new WebSocket(url, "flux.json.v1");
  sockets.push(socket);
  await new Promise((ok, bad) => {
    const timer = setTimeout(() => bad(Error("Handshake timeout")), 5000);
    socket.onopen = () => send(socket, { op: "HELLO", rid: "start", versions: [1], client: id });
    socket.onmessage = (event) => {
      const frame = JSON.parse(event.data);
      if (frame.op === "WELCOME") { clearTimeout(timer); ok(); }
      if (frame.op === "ACK") replies++;
      if (frame.op === "PING") send(socket, { op: "PONG", rid: frame.rid });
      if (["GAP", "ERROR", "END"].includes(frame.op)) failure = Error(JSON.stringify(frame));
    };
    socket.onerror = () => { failure = Error("Socket failed"); bad(failure); };
  });
  return socket;
}

function order(i) {
  const j = i % 16;
  const desk = j < 8 ? "LON" : j < 12 ? "PAR" : "FRA";
  const quantity = i === 0 ? 54000 : 10000 + (i * 1700) % 32000;
  return {
    region: "EMEA",
    status: "WORKING",
    desk,
    currency: desk === "LON" ? "GBP" : "EUR",
    instrument_id: "INS-" + (42 + j),
    quantity,
    filled: quantity,
    symbol: fixture.symbols[j],
  };
}

try {
  const producer = await connect("guide-publisher");
  const put = (topic, key, data) => {
    if (failure) throw failure;
    send(producer, { op: "PUBLISH", rid: "p" + (++writes), topic, key, data });
  };
  for (let i = 0; i < fixture.securities; i++) {
    put(fixture.joinTopic, "INS-" + (42 + i), { symbol: fixture.symbols[i], price: 7250 + i * 1023 });
  }
  for (const reader of fixture.subscribers) {
    const socket = await connect("guide-" + reader.sid);
    send(socket, { op: "SUBSCRIBE", rid: "read", sid: reader.sid, topic: fixture.topic, where: reader.where, mode: "snapshot_live" });
  }
  for (let i = 0; i < fixture.sowRows; i++) put(fixture.topic, "P-" + (1048 + i), order(i));
  for (let j = 0; replies < writes && j < 50; j++) await sleep(100);
  if (failure) throw failure;
  if (replies !== writes) throw Error("Missing write receipts");
  const views = await (await fetch(admin + "/admin/v1/views?topic=orders")).json();
  const sow = await (await fetch(admin + "/admin/v1/sow?topic=orders")).json();
  if ((sow.rows ?? []).length !== fixture.sowRows) throw Error("Unexpected SOW size");
  const selected = (sow.rows ?? []).find((row) => row.key === fixture.selectedKey || row.order_key === fixture.selectedKey);
  if (!selected) throw Error("Missing " + fixture.selectedKey);
  console.log(JSON.stringify({
    seeded: fixture.sowRows,
    securities: fixture.securities,
    grouped: views.grouped,
    selected: fixture.selectedKey,
  }));
  if (!process.argv.includes("--once")) await sleep(15000);
} finally {
  for (const socket of sockets) socket.close();
}
