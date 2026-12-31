import test from "node:test";
import assert from "node:assert/strict";
import { viewportController, viewport, connectGrid, sortPlan, tableOptions, type GridApi } from "./grid.js";
import type { QueryView, Row } from "./dx.js";
import { setTimeout as wait } from "node:timers/promises";

function peer() {
  const listeners = new Set<() => void>();
  let current: QueryView<number> = {state:"snapshotting", rows:[], revision:0};
  return {
    read: () => current,
    listen: (fn: () => void) => { listeners.add(fn); return () => { listeners.delete(fn); }; },
    send: (rows: Row<number>[], state: QueryView<number>["state"] = "live") => {
      current = {state, rows, revision: current.revision + 1};
      for (const fn of listeners) fn();
    },
    listeners,
  };
}
function sample(key:string, n:number): Row<number> {
  return {key, version:String(n), data:n, position:{partition:"0",generation:"a",topic:"orders",offset:String(n)}};
}

test("rank changes, transactions and expiry are delivered to both adapters", () => {
  const source = peer();
  let data: Row<number>[] = [];
  const api: GridApi<number> = {
    setGridOption(_,rows) { data = rows; },
    flushAsyncTransactions() {},
    applyTransactionAsync({add,update,remove}) {
      for (const next of update) data[data.findIndex(row => row.key === next.key)] = next;
      data = data.filter(row => !remove.some(r => row.key === r.key)).concat(add);
    },
  };
  const close = connectGrid(source, api);
  const a = sample("A",1), b = sample("B",2);
  source.send([a,b]);
  source.send([a,sample("B",3)]);
  assert.equal(data[0],a);
  assert.equal(data[1].data,3);
  source.send([b,a]);
  assert.deepEqual(data, [b,a]);
  source.send([a],"stale");
  assert.deepEqual(data,[]);
  assert.deepEqual(tableOptions(source.read()).data,[]);
  close();
  source.send([b]);
  assert.equal(source.listeners.size,0);
  assert.deepEqual(data,[]);
});

test("scroll coalesces while snapshotting and while a revision is pending", async () => {
  const source = peer();
  const calls: number[][] = [];
  let release!: () => void;
  const done = new Promise<void>(resolve => { release = resolve; });
  const ctrl = viewportController({...source, move: async (offset,limit) => {
    calls.push([offset,limit]);
    if (calls.length === 1) await done;
  }}, error => assert.fail(String(error)), 1);
  for (let offset=0;offset<=50;offset++) ctrl.move({offset,limit:80,overscan:20});
  source.send([]);
  await wait(20);
  ctrl.move({offset:124,limit:30});
  ctrl.move({offset:248,limit:30});
  assert.deepEqual(calls,[[30,120]]);
  release();
  await wait(20);
  assert.deepEqual(calls,[[30,120],[248,30]]);
  ctrl.close();
  assert.equal(source.listeners.size,0);
  assert.throws(() => viewport({offset:0,limit:257}));
});

test("manual order only accepts mapped columns", () => {
  assert.deepEqual(sortPlan({limit:50}, {price:"/price"}, [{id:"price",desc:true}]),
    {limit:50,sort:[{field:"/price",dir:"desc"}]});
  assert.throws(() => sortPlan({}, {}, [{id:"constructor",desc:false}]));
});

test("two seconds at 100 range events per second keeps only the newest pending target",async()=>{
  const source=peer();
  const sent:number[]=[];
  let active=0,peak=0;
  source.send([]);
  const controller=viewportController({...source,move:async offset=>{
    sent.push(offset);
    peak=Math.max(peak,++active);
    await wait(16);
    active--;
  }},e=>assert.fail(String(e)),40);
  try{
    for (let n=0;n<200;n++){
      controller.move({offset:n,limit:80,overscan:20});
      await wait(10);
    }
    await wait(150);
    assert.equal(peak,1);
    assert.equal(sent.at(-1),179);
    assert.ok(sent.length>1 && sent.length<=100,String(sent.length));
    assert.equal(active,0);
  }finally{controller.close();}
  assert.equal(source.listeners.size,0);
});
