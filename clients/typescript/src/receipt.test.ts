import assert from "node:assert/strict";
import { test } from "node:test";
import type { ReceiptAchieved, WireMessage } from "./types.js";

test("wire ACK may expose achieved receipt level", () => {
  const ack: WireMessage = {
    op: "ACK",
    rid: "1",
    level: "APPLIED",
    achieved: "WRITTEN" satisfies ReceiptAchieved,
    offset: "12",
  };
  assert.equal(ack.achieved, "WRITTEN");
});