import assert from "node:assert/strict";
import test from "node:test";
import {QueryStore, type Client, type WireMessage} from "./index.js";

async function fixture() {
  let route: ((msg:WireMessage)=>void) | undefined;
  let lost: (()=>void) | undefined;
  let stopped=0;
  let ack!: (msg:WireMessage)=>void;
  const send=(raw:object)=>route?.({sid:"screen",epoch:5,...raw} as WireMessage);
  const client={
    session:{
      onData(cb:typeof route){route=cb; return ()=>{route=undefined;};},
      onDisconnect(cb:typeof lost){lost=cb; return ()=>{lost=undefined;};},
      async unsubscribe(){stopped++;},
    },
    supports:()=>true,
    request:async (_:string,msg:WireMessage)=>{
      if(msg.op==="SUBSCRIBE_QUERY"){
        const accepted={op:"ACCEPTED",epoch:5,sid:"screen",queryRevision:1};
        send(accepted);
        return accepted;
      }
      return new Promise<WireMessage>(complete=>{ack=complete;});
    }
  };
  const store=await new QueryStore(client as unknown as Client,"orders","screen",row=>row).start("SUBSCRIBE_QUERY",{});
  let sequence=0;
  const frame=(op:string,extra:object={},revision=1)=>{
    const cut={offset:"2",topic:"orders",partition:"0",generation:"g"};
    send({op,queryRevision:revision,dseq:String(++sequence),cut,...extra});
  };
  const image=(key:string) => ({key,version:"1",data:{qty:1}});
  return {
    store,send,frame,image,
    closePeer:()=>lost?.(),stopped:()=>stopped,
    ack:(revision:number)=>ack({op:"ACK",revision}),
    initial:()=>{
      frame("SNAPSHOT_BEGIN");
      frame("ROWS",{rows:[image("A"),image("B")]});
      frame("SNAPSHOT_END",{count:2});
    }
  };
}

test("snapshot is private across interleaved replies, a gap discards the complete working set",async()=>{
  const {store,send,frame,image,stopped}=await fixture();
  frame("SNAPSHOT_BEGIN");
  frame("ROWS",{rows:[image("A")]});
  send({op:"ACK",rid:"unrelated"});
  send({op:"END",sid:"other"});
  frame("ROWS",{rows:[image("B")]});
  assert.equal(store.read().state,"snapshotting");
  assert.equal(store.read().rows.length,0);
  frame("SNAPSHOT_END",{count:2});
  const complete=store.read();
  frame("QUERY_DIFF_BEGIN",{fromRevision:1,toRevision:1});
  frame("REMOVE",{key:"A"});
  assert.equal(store.read(),complete);
  frame("QUERY_DIFF_END",{revision:1,count:1,dseq:"8"});
  assert.equal(store.read().state,"stale");
  assert.equal(store.read().rows.length,0);
  assert.equal(complete.rows.length,2);
  assert.equal(stopped(),1);
});

test("revisions cannot overtake an unacknowledged edit or publish a half reset",async()=>{
  const {store,initial,frame}=await fixture();
  initial();
  const previous=store.read();
  const moving=store.move(10,20);
  await assert.rejects(store.replace({limit:20}),/busy/i);
  frame("QUERY_DIFF_BEGIN",{fromRevision:1,toRevision:2},2);
  frame("REMOVE",{key:"B"},2);
  assert.equal(store.read(),previous);
  frame("QUERY_DIFF_BEGIN",{fromRevision:2,toRevision:3},3);
  await assert.rejects(moving);
  assert.equal(store.read().state,"stale");
  assert.deepEqual(store.read().rows,[]);
});

test("a range move commits its rows once and preserves the untouched row object",async()=>{
  const {store,initial,frame,ack,image}=await fixture();
  initial();
  const original=store.read();
  const moving=store.move(1,2);
  ack(2);
  frame("QUERY_DIFF_BEGIN",{fromRevision:1,toRevision:2},2);
  frame("REMOVE",{key:"A"},2);
  frame("UPSERT",{...image("C"),rank:1},2);
  assert.equal(store.read(),original);
  frame("QUERY_DIFF_END",{revision:2,count:2,moves:[["B",0]]},2);
  await moving;
  assert.deepEqual(store.read().rows.map(row=>row.key),["B","C"]);
  assert.equal(store.read().rows[0],original.rows[1]);
  await store.close();
});

test("end, invalid move, changed generation or delivery loss purges all visible rows",async()=>{
  for(const variant of ["disconnect","bad-key","denied","generation","repeated"]) {
    const {store,initial,frame,send,closePeer}=await fixture();
    initial();
    frame("QUERY_DIFF_BEGIN",{fromRevision:1,toRevision:1});
    frame("REMOVE",{key:"A"});
    if (variant==="disconnect") closePeer();
    else if(variant==="denied") send({op:"END",reason:"AUTH_REVOKED"});
    else {
      const field=variant==="generation" ? {cut:{topic:"orders",generation:"other",partition:"0",offset:"3"}} :
        {moves:variant==="bad-key"?[["X",0]]:[["B",0],["B",0]]};
      frame("QUERY_DIFF_END",{revision:1,count:1,...field});
    }
    assert.ok(store.read().state==="stale"||store.read().state==="error",variant);
    assert.equal(store.read().rows.length,0);
  }
});

test("a missing snapshot end cannot publish a partial view or advance its applied position",async()=>{
  const published=await fixture();
  published.initial();
  const last=published.store.read();
  const bookmark=last.cut;
  const replacement=await fixture();
  const persisted:string[]=[];
  const observed:string[]=[];
  const detach=replacement.store.listen(()=>{
    const view=replacement.store.read();
    observed.push(view.state);
    if(view.state==="live" && view.cut)persisted.push(view.cut.offset);
  });
  replacement.frame("SNAPSHOT_BEGIN",{cut:{...bookmark,offset:"10"}});
  replacement.frame("ROWS",{cut:{...bookmark,offset:"10"},rows:[replacement.image("C")]});
  replacement.closePeer();
  // A late terminator cannot adopt the next session or its delivery epoch.
  replacement.frame("SNAPSHOT_END",{cut:{...bookmark,offset:"10"},count:1});
  await Promise.resolve();
  assert.equal(replacement.store.read().state,"stale");
  assert.deepEqual(replacement.store.read().rows,[]);
  assert.equal(replacement.store.read().cut,undefined);
  assert.deepEqual(last.rows.map(row=>row.key),["A","B"]);
  assert.equal(last.cut?.offset,"2");
  assert.deepEqual(observed,["stale"]);
  assert.deepEqual(persisted,[]);
  detach();
  await Promise.all([replacement.store.close(),published.store.close()]);
});

test("100k complete diffs reach the authoritative store and preserve untouched row identity",async()=>{
  const {store,initial,frame}=await fixture();
  initial();
  const unchanged=store.read().rows[1]!;
  const initialImage=store.read();
  for(let i=1;i<=100_000;i++){
    const version=String(i+2);
    const cut={...initialImage.cut,offset:version};
    const previous=store.read();
    frame("QUERY_DIFF_BEGIN",{fromRevision:1,toRevision:1,cut});
    frame("UPSERT",{key:"A",version,rank:0,data:{qty:i},cut});
    assert.equal(store.read(),previous);
    frame("QUERY_DIFF_END",{revision:1,count:2,cut});
    const committed=store.read();
    assert.equal(committed.state,"live");
    assert.equal(committed.rows[0]?.version,version);
    assert.equal(committed.rows[1],unchanged);
  }
  assert.equal(Object.isFrozen(store.read().rows),true);
  assert.equal(Object.isFrozen(unchanged),true);
  assert.equal(initialImage.rows[0]?.version,"1");
  await store.close();
});

test("a budget reset stages a new epoch and resolves the edit only after its snapshot", async () => {
  const {store, initial, frame, send, image, ack} = await fixture();
  initial();
  const before = store.read();
  const cut = before.cut!;
  const edit = store.replace({limit: 1});
  ack(2);
  frame("QUERY_RESET", {reason:"DIFF_BUDGET", newEpoch:6}, 2);
  const next = (op:string, n:number, extras:object={}) =>
    send({op, epoch:6, dseq:String(n), queryRevision:2, cut, ...extras});
  next("SNAPSHOT_BEGIN",1);
  next("ROWS",2,{rows:[image("C")]});
  frame("END",{reason:"stale epoch"});
  assert.equal(store.read(),before);
  next("SNAPSHOT_END",3,{count:1});
  await edit;
  assert.equal(store.read().revision,2);
  assert.deepEqual(store.read().rows.map(r=>r.key),["C"]);
  await store.close();
});

test("a negotiated QUERY_DIFF_BATCH publishes only after the last part", async () => {
  const {store, initial, send} = await fixture();
  initial();
  const previous = store.read();
  const cut = {offset: "3", topic: "orders", partition: "0", generation: "g"};
  const common = {
    op: "QUERY_DIFF_BATCH",
    queryRevision: 1,
    fromRevision: 1,
    toRevision: 1,
    baseOffset: "2",
    cut,
    sourceCut: [cut],
    group: "4",
    parts: 2,
    count: 2,
  };
  send({...common, dseq: "4", part: 0, removes: [{key: "A", reason: "WINDOW_EXIT", version: "3"}], upserts: [], moves: []});
  assert.equal(store.read(), previous);
  send({...common, dseq: "5", part: 1, removes: [], upserts: [{key: "C", rank: 1, version: "3", data: {qty: 2}}], moves: [["B", 0]]});
  assert.equal(store.read().state, "live");
  assert.deepEqual(store.read().rows.map((row) => row.key), ["B", "C"]);
  await store.close();
});

test("a reset gap discards both the obsolete image and the incomplete replacement", async () => {
  const {store,initial,frame,send,ack} = await fixture();
  initial();
  const cut = store.read().cut;
  const moving = store.move(10,1);
  ack(2);
  frame("QUERY_RESET",{reason:"DIFF_BUDGET",newEpoch:9},2);
  send({op:"SNAPSHOT_BEGIN",dseq:"1",epoch:9,queryRevision:2,cut});
  send({op:"SNAPSHOT_END",dseq:"3",epoch:9,queryRevision:2,cut,count:0});
  await assert.rejects(moving);
  assert.equal(store.read().state,"stale");
  assert.deepEqual(store.read().rows,[]);
});
