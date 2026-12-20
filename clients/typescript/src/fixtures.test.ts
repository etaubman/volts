import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import test from "node:test";

import { asBigInt, parseFrame } from "./parse.js";

const root = join(dirname(fileURLToPath(import.meta.url)), "../../..");

function loadFixture(name: string): string[] {
  const path = join(root, "fixtures/wire", name);
  return readFileSync(path, "utf8")
    .trim()
    .split("\n")
    .filter(Boolean);
}

test("hello accepted golden frames", () => {
  const lines = loadFixture("hello-accepted.jsonl");
  const hello = parseFrame(lines[0]);
  assert.equal(hello.op, "HELLO");
  assert.equal(hello.rid, "1");
  const welcome = parseFrame(lines[1]);
  assert.equal(welcome.op, "WELCOME");
  assert.equal(welcome.version, 1);
  assert.equal(welcome.sessionId, "sess-fixture");
  assert.equal(asBigInt(String(welcome.limits?.maxFrameBytes)), 1048576n);
});

test("hello rejected golden frames", () => {
  const lines = loadFixture("hello-rejected.jsonl");
  const err = parseFrame(lines[1]);
  assert.equal(err.op, "ERROR");
  assert.equal(err.code, "UNSUPPORTED_VERSION");
  assert.equal(err.retryable, false);
});