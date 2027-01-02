import React, { act } from "react";
import { create } from "react-test-renderer";
import { VoltsSession } from "@volts/client";
import { useVoltsFrames } from "./dist/index.js";

globalThis.IS_REACT_ACT_ENVIRONMENT = true;
const session = new VoltsSession({
  url: process.argv[2], hello: { client: "orders", rid: "hello" },
});

function OrderButton() {
  const { send } = useVoltsFrames(session, frame => {
    if (frame.op === "ACK") console.log("Applied at", frame.offset);
  });
  const publish = () => send({
    op: "PUBLISH", rid: "write", topic: "orders", key: "A", data: { qty: 1 },
  });
  return React.createElement("button", { onClick: publish }, "Submit");
}

let root;
try {
  await session.open();
  await act(async () => { root = create(React.createElement(OrderButton)); });
  const reply = await root.root.findByType("button").props.onClick();
  if (reply.op !== "ACK") throw Error(reply.code ?? reply.op);
} finally {
  if (root) await act(async () => root.unmount());
  session.close();
}
