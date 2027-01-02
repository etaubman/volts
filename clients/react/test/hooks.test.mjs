import assert from "node:assert/strict";
import test from "node:test";
import React, {act, StrictMode} from "react";
import {renderToString} from "react-dom/server";
import {create} from "react-test-renderer";
import {Query, Topic, QueryStore, gte, int} from "@volts/client";
import {VoltsProvider, useVoltsQuery, useVoltsReplay, useVoltsRecord, useVoltsMutation, useVoltsViewport} from "../dist/index.js";

globalThis.IS_REACT_ACT_ENVIRONMENT = true;
const h = React.createElement;
const client = {session:{connected:true, generation:"g",onDisconnect:()=>()=>{}}};
const orders = new Topic(client,"orders", data => data);

function source() {
  const listeners = new Set();
  let view = { state:"live",rows:[],revision:1 };
  return {
    listeners, closes:0, moves:[],
    read:()=>view,
    listen(cb) { listeners.add(cb); return () => listeners.delete(cb); },
    send(next) { view=next; for (const cb of listeners) cb(); },
    async close(){ this.closes++; },
    async move(offset,limit){ this.moves.push([offset,limit]); }
  };
}
function tree(node, owner = client) {
  return h(StrictMode,null,h(VoltsProvider,{client:owner},node));
}

test("one watch per scope and plan even with StrictMode, releases all observers",async () => {
  const opened = [];
  class FakeQuery extends Query {
    async watch() {
      const store = source();
      opened.push(store);
      return store;
    }
  }
  function View({limit}) {
    const {data,status} = useVoltsQuery(new FakeQuery(orders,{limit}));
    return h("span",null,status + " " + data.length);
  }
  const shared = tree(h("div",null,h(View,{limit:1}),h(View,{limit:1}),h(View,{limit:2})));
  let renderer;
  await act(async () => {renderer = create(shared);});
  assert.equal(opened.length,2);
  await act(async () => {
    opened[0].send({state:"live",revision:2,rows:[{key:"A"}]});
  });
  assert.deepEqual(renderer.root.findAllByType("span").map(s=>s.children[0]),["live 1","live 1","live 0"]);
  await act(async () => opened[0].send({state:"stale",revision:0,rows:[]}));
  assert.equal(renderer.root.findAllByType("span")[0].children[0],"stale 0");
  await act(async () => renderer.unmount());
  for (const store of opened) {
    assert.equal(store.listeners.size,0);
    assert.equal(store.closes,1);
  }
});

test("repeated mount and cleanup, same render plan",async () => {
  let opens = 0;
  const store = source();
  const query = orders.query().limit(12);
  query.watch = async () => { opens++; return store; };
  function List() {
    const {status} = useVoltsQuery(query);
    return h("span",null,status);
  }
  for (let i=0;i<100;i++) {
    let renderer;
    await act(async () => {renderer = create(tree(h(List)));});
    await act(async () => renderer.update(tree(h(List))));
    await act(async () => renderer.unmount());
    assert.equal(store.listeners.size,0);
  }
  assert.equal(store.closes,100);
  assert.equal(opens,100);
});

test("late subscribe completion closes only the obsolete plan",async () => {
  let resolve;
  const old = source();
  const next = source();
  const a = orders.query().limit(20);
  const b = orders.query().limit(10);
  a.watch = () => new Promise(done => {resolve=done;});
  b.watch = async () => next;
  function Component({query}) { return h("div",null,useVoltsQuery(query).status); }
  let root;
  await act(async () => {root = create(tree(h(Component,{query:a})));});
  await act(async () => root.update(tree(h(Component,{query:b}))));
  await act(async () => resolve(old));
  assert.equal(old.closes,1);
  assert.equal(next.closes,0);
  assert.equal(root.root.findByType("div").children[0],"live");
  await act(async () => root.unmount());
  assert.equal(next.closes,1);
});

test("record hook follows inserts and deletes and aborts on teardown",async () => {
  let send;
  let stopped = false;
  const cut = {topic:"orders",generation:"g",partition:"0",offset:"1"};
  const topic = {
    ...orders, get: async () => ({row:null,cut}),
    async *changes({signal,after}) {
      assert.equal(after,cut);
      try {
        while (!signal.aborted) {
          const next = await new Promise(resolve => {
            send=resolve;
            signal.onabort=()=>resolve(null);
          });
          if (next) yield next;
        }
      } finally { stopped=true; }
    }
  };
  function Record() {
    const view = useVoltsRecord(topic,"A");
    return h("strong",null,view.data?.key ?? view.status);
  }
  let root;
  await act(async () => {root=create(tree(h(Record)));});
  const current = () => root.root.findByType("strong").children[0];
  assert.equal(current(),"ready");
  await act(async () => send({key:"A",offset:"2",after:{key:"A"}}));
  assert.equal(current(),"A");
  await act(async () => send({key:"A",offset:"3",after:null}));
  assert.equal(current(),"ready");
  await act(async () => root.unmount());
  assert.equal(stopped,true);
});

test("server side render opens no socket", () => {
  const topic = new Topic({},"orders", data=>data);
  const query = topic.query().limit(25);
  query.watch = () => assert.fail("Render must not subscribe");
  function Screen() {
    return h("span",null,useVoltsQuery(query).status);
  }
  assert.equal(renderToString(tree(h(Screen),topic.client)),"<span>snapshotting</span>");
});

test("100,000 authoritative updates coalesce while expiry immediately clears the screen",async () => {
  const feed = source();
  const query = orders.query().limit(2);
  query.watch = async () => feed;
  let watches = 0;
  function Component() {
    const {data,status} = useVoltsQuery(query,{renderMs:16});
    watches++;
    return h("output",null,status + ":" + (data[0]?.version ?? "empty"));
  }
  let root;
  await act(async () => { root=create(tree(h(Component))); });
  const before = watches;
  const second = {key:"B",version:"1"};
  await act(async () => {
    for (let i=1;i<=100_000;i++) {
      feed.send({state:"live",revision:1,rows:[{key:"A",version:String(i)},second]});
    }
    assert.equal(feed.read().rows[0].version,"100000");
    await new Promise(resolve=>setTimeout(resolve,40));
  });
  assert.equal(root.root.findByType("output").children[0],"live:100000");
  assert.equal(watches-before,1);
  await act(async () => feed.send({state:"error",rows:[],revision:0}));
  assert.equal(root.root.findByType("output").children[0],"error:empty");
  await act(async () => root.unmount());
});

test("paused replay owns no subscription and advances one retained image per step",async () => {
  const initial = {topic:"orders",generation:"g",partition:"0",offset:"9007199254740993"};
  let open = 0;
  let replay;
  const topic = {...orders,async *changes({after,signal}) {
    open++;
    try {
      for (let n=BigInt(after.offset)+1n;n<=9007199254740996n;n++) {
        if (signal.aborted) return;
        yield {kind:"INSERT",key:"A",offset:String(n)};
      }
      await new Promise(resolve=> {signal.onabort=resolve;});
    } finally { open--; }
  }};
  function Tape() {
    replay = useVoltsReplay(topic,{after:initial});
    return h("output",null,replay.position.offset);
  }
  let root;
  await act(async () => {root=create(tree(h(Tape)));});
  assert.equal(open,0);
  await act(async () => replay.next());
  assert.equal(replay.position.offset,"9007199254740994");
  assert.equal(open,0);
  await act(async () => replay.play());
  assert.equal(replay.position.offset,"9007199254740996");
  await act(async () => replay.pause());
  assert.equal(open,0);
  assert.throws(()=>replay.seek({...initial,topic:"other"}));
  await act(async () => replay.seek(initial));
  assert.equal(replay.position.offset,initial.offset);
  await act(async () => root.unmount());
});

test("100 StrictMode reconnect cycles discard revoked rows and retain no routes",async()=>{
  const {routes, disconnects, live, connection} = sessions();
  function Screen({query}){
    const {data,status}=useVoltsQuery(query,{renderMs:16});
    return h("span",null,status+":"+(data[0]?.key??"empty"));
  }
  for(let n=0;n<100;n++){
    let root;
    const first=await connection();
    const render=socket=>tree(h(Screen,{query:socket.query}),socket.owner);
    await act(async()=>{root=create(render(first));});
    const text=()=>root.root.findByType("span").children[0];
    await act(async()=>first.snapshot());
    assert.equal(text(),"live:restricted");
    await act(async()=>first.disconnect());
    assert.equal(text(),"stale:empty");
    const next=await connection();
    await act(async()=>root.update(render(next)));
    assert.equal(text(),"snapshotting:empty");
    await act(async()=>{first.late(); next.snapshot();});
    assert.equal(text(),"live:restricted");
    await act(async()=>next.revoke());
    assert.equal(text(),"error:empty");
    await act(async()=>root.unmount());
    assert.deepEqual([routes.size,disconnects.size,live.size],[0,0,0]);
  }
});

test("unsettled writes preserve the committed image across display ticks and ignore stale responses",async()=>{
  const feed=source();
  const query=orders.query().limit(1);
  query.watch=async()=>feed;
  const receipts=[];
  const publisher={...orders,put:()=>new Promise((resolve,reject)=>receipts.push({resolve,reject}))};
  const posted=Object.freeze({key:"A",version:"1",data:Object.freeze({qty:11})});
  feed.send({state:"live",revision:1,rows:[posted]});
  let form;
  let snapshot;
  function Editor(){
    form=useVoltsMutation(publisher);
    snapshot=useVoltsQuery(query,{renderMs:16});
    return h("output",null,[form.pending?"pending":"settled",form.lastOutcome?.offset??"none",
      snapshot.data[0]?.data.qty??"missing"].join("/"));
  }
  let root;
  await act(async()=>{root=create(tree(h(Editor)));});
  const view=()=>root.root.findByType("output").children[0];
  let older,latest;
  await act(async()=>{
    older=form.mutate("A",{qty:99});
    latest=form.mutate("A",{qty:100});
  });
  assert.equal(view(),"pending/none/11");
  assert.equal(snapshot.data[0],posted);
  await act(async()=>{
    receipts[0].resolve({outcome:"APPLIED",offset:"2"});
    await older;
  });
  assert.equal(view(),"pending/none/11");
  await act(async()=>{
    receipts[1].resolve({outcome:"APPLIED",offset:"3"});
    await latest;
  });
  assert.equal(view(),"settled/3/11");
  await act(async()=>{
    feed.send({state:"live",revision:1,rows:[{key:"A",version:"3",data:{qty:100}}]});
    await new Promise(resolve=>setTimeout(resolve,45));
  });
  assert.equal(view(),"settled/3/100");
  await act(async()=>root.unmount());
  assert.equal(feed.listeners.size,0);
});

function sessions() {
  const routes=new Set(), disconnects=new Set(), live=new Set();
  let opened=0;
  async function connection(){
    const epoch=++opened;
    const sid="orders";
    let sequence=0;
    const owner={
      session:{
        onData(fn){routes.add(fn);return ()=>routes.delete(fn);},
        onDisconnect(fn){disconnects.add(fn);return ()=>disconnects.delete(fn);},
        async unsubscribe(){live.delete(epoch);}
      },
      supports:()=>true,
      async request(_,msg){
        assert.equal(msg.op,"SUBSCRIBE_QUERY");
        live.add(epoch);
        const accepted={op:"ACCEPTED",sid,epoch,queryRevision:1};
        route(accepted);
        return accepted;
      }
    };
    const topic=new Topic(owner,"orders",data=>data);
    const query=topic.query().limit(1);
    const route=msg=>{for(const deliver of routes)deliver({sid,epoch,...msg});};
    const frame=(op,extra={})=>route({op,dseq:String(++sequence),queryRevision:1,
         cut:{topic:"orders",offset:"1",partition:"0",generation:String(epoch)},...extra});
    query.watch=()=>new QueryStore(owner,"orders",sid,topic.decode).start("SUBSCRIBE_QUERY",{});
    return {owner,query,
      begin(key){
        frame("SNAPSHOT_BEGIN");
        frame("ROWS",{rows:[{key,version:"1",data:{qty:1}}]});
      },
      finish(){frame("SNAPSHOT_END",{count:1});},
      snapshot(){
        frame("SNAPSHOT_BEGIN");
        frame("ROWS",{rows:[{key:"restricted",version:"1",data:{qty:1}}]});
        frame("SNAPSHOT_END",{count:1});
      },
      revoke(){live.delete(epoch);route({op:"END",reason:"AUTH_REVOKED",purge:true});},
      disconnect(){live.delete(epoch);for(const cb of disconnects)cb();},
      late(){frame("UPSERT",{key:"restricted",version:"1",rank:0,data:{qty:2}});}
    };
  }
  return {routes, disconnects, live, connection};
}

test("Q21-01 StrictMode releases a partial snapshot before the same plan remounts", async () => {
  const {routes, disconnects, live, connection} = sessions();
  const render = ({query,owner}) => tree(h(Screen,{query}),owner);
  function Screen({query}) {
    const {status,data} = useVoltsQuery(query);
    return h("span",null,[status,...data.map(r=>r.key)].join(":"));
  }
  let root;
  const text = () => root.root.findByType("span").children[0];
  const old = await connection();
  await act(async () => { root = create(render(old)); });
  await act(async () => old.begin("old"));
  assert.equal(text(),"snapshotting");
  assert.deepEqual([...live],[1]);
  await act(async () => root.unmount());
  assert.deepEqual([routes.size,disconnects.size,live.size],[0,0,0]);
  const current = await connection();
  await act(async () => { root = create(render(current)); });
  await act(async () => { current.begin("current"); old.finish(); });
  assert.equal(text(),"snapshotting");
  await act(async () => current.finish());
  assert.equal(text(),"live:current");
  assert.deepEqual([...live],[2]);
  await act(async () => root.unmount());
  assert.deepEqual([routes.size,disconnects.size,live.size],[0,0,0]);
});

test("Q21-02 two independent viewports withstand 100 sort/filter intents per second", async t => {
  t.mock.timers.enable({apis:["setTimeout"]});
  const stores = [];
  const late = [];
  t.mock.method(Query.prototype,"watch",async function () {
    const {plan} = this.describePlan();
    const store = source();
    stores.push(store);
    store.move = async (offset, limit) => {
      const order = plan.sort[0].dir;
      const filtered = plan.filter !== undefined;
      const keys = Array.from({length:20},(_,i)=>i).filter(i=>!filtered || i>=10);
      if (order==="desc") keys.reverse();
      store.send({state:"live",revision:2,rows:keys.slice(offset,offset+limit).map(key=>({key:String(key)}))});
    };
    const listen = store.listen;
    store.listen = callback => {
      late.push(callback);
      return listen(callback);
    };
    return store;
  });
  function View({intent,second}) {
    const reverse = Boolean(intent%2) !== second;
    let query = orders.query().orderBy("qty",reverse ? "desc" : "asc");
    if (intent%4>=2) query = query.where(gte("qty",int(10n)));
    const view = useVoltsViewport(query,{offset:intent%7,limit:3});
    return h("span",null,view.data.map(row=>row.key).join(","));
  }
  const both = intent => tree(h("div",null,...[false,true].map(second=>h(View,{intent,second,key:String(second)}))));
  let root;
  await act(async()=>{root=create(both(0));});
  for(let i=0;i<100;i++) {
    await act(async()=>root.update(both(i)));
    await act(async()=>t.mock.timers.tick(10));
  }
  await act(async()=>t.mock.timers.tick(40));
  const values=()=>root.root.findAllByType("span").map(s=>s.children[0]);
  // Intent 99 selects qty >= 10, offset one in opposite orders.
  assert.deepEqual(values(),["18,17,16","11,12,13"]);
  assert.equal(stores.length,200);
  await act(async()=>{
    for (const store of stores.slice(0,-2)) {
      assert.equal(store.listeners.size,0);
      store.send({state:"live",revision:99,rows:[{key:"obsolete"}]});
    }
    for(const callback of late.reverse()) callback();
  });
  assert.deepEqual(values(),["18,17,16","11,12,13"]);
  await act(async()=>root.unmount());
  for(const store of stores) assert.deepEqual([store.listeners.size,store.closes],[0,1]);
});
