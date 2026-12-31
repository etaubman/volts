// The browser and bundler come from the existing console test installation.
import {createRequire} from "node:module";
import {fileURLToPath} from "node:url";
import assert from "node:assert/strict";

const require = createRequire(new URL("../../../apps/console/package.json",import.meta.url));
const {chromium} = require("playwright");
const {build} = require("esbuild");
const sourceDir = fileURLToPath(new URL("..",import.meta.url));
const url = process.argv[2];
assert.match(url,/^ws:\/\/127\.0\.0\.1:[0-9]+\/v1\/ws$/);
const app = await build({
  stdin:{resolveDir:sourceDir,loader:"tsx",contents:`
    import React, { StrictMode, useState } from "react";
    import {createRoot} from "react-dom/client";
    import {Client, tableOptions, gte, int, u64, fixedDecimal} from "@volts/client";
    import {VoltsProvider, useVoltsQuery, useVoltsViewport} from "./dist/index.js";

    const app = createRoot(document.getElementById("root"));
    const url = window.endpoint;
    let owner, writer, topic;
    let offset = 0;
    let filtered = false;
    window.filterOrders = enabled => { filtered = enabled; render(); };
    window.checkWire = () => {
      let rejected = false;
      try { u64(Number.MAX_SAFE_INTEGER + 1); } catch { rejected = true; }
      return [typeof globalThis.Buffer, typeof globalThis.process, rejected,
        u64("18446744073709551615"), fixedDecimal("9007199254740993.00", 18, 2)];
    };
    const query = () => topic.query().orderBy("qty","desc").limit(3);
    function Grid() {
      const plan = filtered
        ? topic.query().where(gte("qty",int(100n))).orderBy("qty","asc").limit(3)
        : query();
      const result = useVoltsQuery(plan, {renderMs:16});
      const range = useVoltsViewport(query(), {offset, limit:1});
      const [choice, choose] = useState("B");
      const {data} = tableOptions({state:result.status,rows:result.data,revision:result.revision});
      return <main>
        <h1>Open orders</h1>
        <p role="status">{result.status}</p>
        <output aria-label="Visible row">{range.revision > 1 ? range.data[0]?.key : ""}</output>
        <table><caption>Orders by quantity</caption>
          <thead><tr><th scope="col">Order</th><th scope="col">Quantity</th></tr></thead>
          <tbody>{data.map(row => <tr key={row.key}>
            <th scope="row"><button aria-pressed={choice===row.key}
              onClick={() => choose(row.key)}>{row.key}</button></th>
            <td>{row.data.qty}</td></tr>)}</tbody>
        </table>
      </main>;
    }
    function render(){
      app.render(<StrictMode><VoltsProvider client={owner}><Grid /></VoltsProvider></StrictMode>);
    }
    window.start = async () => {
      owner = await Client.connect({url,hello:{client:"browser",rid:"h"}});
      topic = owner.topic("orders");
      writer = await Client.connect({url,hello:{client:"edit",rid:"h"}});
      render();
    };
    window.reorder = async qty => { await writer.topic("orders").put("A",{qty}); };
    window.scrollToOrder = index => { offset=index; render(); };
    window.expire = () => owner.close();
    window.recover = async () => {
      owner = await Client.connect({url,hello:{client:"next",rid:"h"}});
      topic = owner.topic("orders");
      render();
    };
    window.disposeGrid = () => app.unmount();
    window.finish = () => { writer.close(); owner.close(); };
  `},
  bundle:true,write:false,platform:"browser",format:"iife",define:{"process.env.NODE_ENV":'"production"'}
});
const browser = await chromium.launch({executablePath:process.env.CHROMIUM_PATH});
try {
  const browserPage = await browser.newPage({viewport:{width:800,height:600}});
  browserPage.setDefaultTimeout(5000);
  const errors = [];
  const commands = [];
  const plans = [];
  const live = new Set();
  browserPage.on("pageerror",e=>errors.push(e.message));
  browserPage.on("websocket",ws=>ws.on("framesent",({payload})=>{
    if (typeof payload !== "string") return;
    const {op, sid, plan} = JSON.parse(payload);
    commands.push(op);
    if (op === "SUBSCRIBE_QUERY") {
      live.add(sid);
      plans.push(plan);
    }
    if (op === "UNSUBSCRIBE") live.delete(sid);
  }));
  await browserPage.setContent('<html lang="en"><body><div id="root"></div></body></html>');
  await browserPage.evaluate(endpoint=>{window.endpoint=endpoint;},url);
  await browserPage.addScriptTag({content:app.outputFiles[0].text});
  assert.deepEqual(await browserPage.evaluate(()=>window.checkWire()),
    ["undefined","undefined",true,"18446744073709551615","9007199254740993.00"]);
  await browserPage.evaluate(()=>window.start());
  const first = browserPage.locator("tbody tr:first-child button");
  await browserPage.waitForFunction(()=>document.querySelector("output")?.textContent==="B");
  await browserPage.getByRole("button",{name:"A",exact:true}).focus();
  await browserPage.keyboard.press("Enter");
  await browserPage.evaluate(()=>window.reorder(205));
  await browserPage.waitForFunction(()=>document.querySelector("tbody button")?.textContent==="A");
  assert.equal(await first.getAttribute("aria-pressed"),"true");
  assert.equal(await browserPage.evaluate(()=>document.activeElement.textContent),"A");
  const prior = commands.filter(op=>op==="MODIFY_VIEWPORT").length;
  await browserPage.evaluate(()=>{
    for (let n=0;n<100;n++) window.scrollToOrder(n%3);
    window.scrollToOrder(2);
  });
  await browserPage.waitForFunction(()=>document.querySelector("output").textContent==="C");
  assert.equal(commands.filter(op=>op==="MODIFY_VIEWPORT").length,prior+1);
  await browserPage.evaluate(()=>window.reorder(100));
  await browserPage.waitForFunction(()=>document.querySelector("tbody button")?.textContent==="B");
  await browserPage.evaluate(()=>window.filterOrders(true));
  await browserPage.waitForFunction(()=>Array.from(document.querySelectorAll("tbody button"),
    button=>button.textContent).join(",")==="A,C,B");
  const delegated = plans.find(plan=>plan.filter?.op==="gte");
  assert.deepEqual(delegated.filter,{v:1,op:"gte",field:"/qty",value:{type:"int",value:"100"}});
  assert.deepEqual(delegated.sort,[{field:"/qty",dir:"asc"}]);
  await browserPage.evaluate(()=>window.filterOrders(false));
  await browserPage.waitForFunction(()=>document.querySelector("tbody button")?.textContent==="B");
  await browserPage.evaluate(()=>window.expire());
  await browserPage.waitForFunction(()=>document.querySelector('[role="status"]').textContent==="stale");
  assert.equal(await browserPage.getByRole("button").count(),0);
  live.clear(); // The expired connection lost both subscriptions.
  await browserPage.evaluate(()=>window.recover());
  await browserPage.waitForFunction(()=>document.querySelectorAll("tbody tr").length===3);
  assert.equal(await first.textContent(),"B");
  assert.equal(await browserPage.getByRole("button",{name:"A",exact:true}).getAttribute("aria-pressed"),"true");
  await browserPage.waitForFunction(()=>document.querySelector("output")?.textContent==="C");
  assert.equal(live.size,2);
  await browserPage.evaluate(()=>window.disposeGrid());
  await assert.doesNotReject(async () => {
    const deadline = Date.now() + 2000;
    while (live.size && Date.now() < deadline) await new Promise(resolve=>setTimeout(resolve,10));
    assert.equal(live.size,0);
  });
  await browserPage.evaluate(()=>window.finish());
  assert.deepEqual(errors,[]);
  console.log("Browser exact values, focus, coalesced range, delegated sort/filter, reconnect selection and disposal passed");
} finally { await browser.close(); }
