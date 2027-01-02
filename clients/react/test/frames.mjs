import { createInterface } from "node:readline";
import React, { act, StrictMode } from "react";
import { create } from "react-test-renderer";
import { VoltsSession, VoltsError } from "@volts/client";
import { useVoltsFrames } from "../dist/index.js";

globalThis.IS_REACT_ACT_ENVIRONMENT = true;
const [, , url, token] = process.argv;
const session = new VoltsSession({ url, hello: {
  client: "react-suite", rid: "hello", token: token || undefined,
  capabilities: ["dx_extensions_v1", "dx_read_v1", "dx_changefeed_v1"],
}});
const inbox = [];
let root, commands, notify;
function observe(frame) {
  inbox.push(frame);
  notify?.();
}
function Observer() {
  commands = useVoltsFrames(session, observe);
  return null;
}
try {
  await act(async () => {
    root = create(React.createElement(StrictMode, null, React.createElement(Observer)));
  });
  try {
    await session.open();
  } catch (error) {
    if (!(error instanceof VoltsError)) throw error;
  }
  console.log(JSON.stringify(inbox.shift()));
  for await (const line of createInterface({input: process.stdin})) {
    if (line) await commands.send(JSON.parse(line));
    if (!inbox.length) await new Promise(resolve => { notify = resolve; });
    notify = undefined;
    console.log(JSON.stringify(inbox.shift()));
  }
} finally {
  await act(async () => root.unmount());
  session.close();
}
