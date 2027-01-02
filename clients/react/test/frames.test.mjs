import assert from "node:assert/strict";
import test from "node:test";
import React, { act, StrictMode } from "react";
import { create } from "react-test-renderer";
import { useVoltsFrames } from "../dist/index.js";

globalThis.IS_REACT_ACT_ENVIRONMENT = true;

test("changing sessions releases the old observer and unmount detaches the new one", async () => {
  function source() {
    const listeners = new Set();
    return { listeners, onData(fn) { listeners.add(fn); return () => listeners.delete(fn); } };
  }
  const first = source(), second = source();
  const observe = () => {};
  function View({ session }) {
    useVoltsFrames(session, observe);
    return null;
  }
  const tree = session => React.createElement(StrictMode, null, React.createElement(View, {session}));
  let root;
  await act(async () => { root = create(tree(first)); });
  assert.equal(first.listeners.size, 1);
  await act(async () => root.update(tree(second)));
  assert.equal(first.listeners.size, 0);
  assert.equal(second.listeners.size, 1);
  await act(async () => root.unmount());
  assert.equal(second.listeners.size, 0);
});
