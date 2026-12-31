import assert from "node:assert/strict";
import React, {act, StrictMode} from "react";
import {create} from "react-test-renderer";
import {Client} from "@volts/client";
import {VoltsProvider, useVoltsQuery, useVoltsViewport, useVoltsRecord} from "../dist/index.js";

globalThis.IS_REACT_ACT_ENVIRONMENT = true;
const h = React.createElement;
const url = process.argv[2];
const client = await Client.connect({url,hello:{rid:"react",client:"react-integration"}});
const topic = client.topic("orders");
let root;
const query = topic.query().orderBy("qty","desc").limit(3);
let view, range, record;
function Screen({offset}) {
  view = useVoltsQuery(query);
  range = useVoltsViewport(query,{offset,limit:1});
  record = useVoltsRecord(topic,"A");
  return h("table",null,h("tbody",null,range.data.map(row =>
    h("tr",{key:row.key},h("td",null,row.key)))));
}
const screen = offset => h(StrictMode,null,h(VoltsProvider,{client},h(Screen,{offset})));
async function until(condition) {
  const deadline = performance.now() + 3500;
  while (!condition()) {
    if (performance.now() >= deadline) throw new Error(JSON.stringify([view,range,record]));
    await act(async () => new Promise(resolve=>setTimeout(resolve,20)));
  }
}
try {
  await act(async () => { root=create(screen(1)); });
  await until(() => view.status==="live" && range.revision>=2 && record.status==="ready");
  assert.equal(range.data[0].key,"A");
  assert.equal(record.data.data.qty,100);
  const old = view.data.find(row=>row.key==="C");
  await act(async () => root.update(screen(2)));
  await until(() => range.data[0]?.key==="C");
  await act(async () => { await topic.put("A",{qty:150}); });
  await until(() => record.data?.data.qty===150 && view.data[1]?.data.qty===150);
  assert.equal(view.data[2],old);
  await act(async () => { await topic.put("A",{qty:100}); });
  await until(() => record.data?.data.qty===100);
  console.log("React query, viewport, record and sharing passed");
} finally {
  if (root) await act(async () => root.unmount());
  client.close();
}
