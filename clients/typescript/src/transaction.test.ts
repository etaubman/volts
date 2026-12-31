import assert from "node:assert/strict";
import test from "node:test";
import {Topic, WriteError, type Client, type WireMessage} from "./index.js";

function feed() {
  let handle: ((v: WireMessage)=>void) | undefined;
  let disconnect: (()=>void) | undefined;
  let stop = 0;
  let sid = "";
  let seq = 0;
  const frame = (op:string, fields:object = {}) => {
    handle?.({op,sid,epoch:1,dseq:String(++seq),...fields});
  };
  const client = {
    session:{
      onData(handler: typeof handle) {handle = handler; return () => {handle = undefined;};},
      onDisconnect(handler: typeof disconnect) {disconnect = handler; return () => {disconnect = undefined;};},
      async unsubscribe() {stop++;}
    },
    supports:()=>true,
    async request(_:string, req:WireMessage) {
      sid = req.sid!;
      handle!({op:"ACCEPTED",sid,epoch:1});
      return {op:"ACCEPTED",sid,epoch:1};
    }
  };
  const topic = new Topic(client as unknown as Client,"orders",doc=>doc);
  const stream = topic.changeBatches({includeBefore:false,includeAfter:true});
  const begin = () => frame("TXN_BEGIN",{txnId:"spread",firstOffset:"2",lastOffset:"3"});
  const change = (key:string, offset:string) => frame("CHANGE",{
    key,offset,kind:"INSERT",topic:"orders",generation:"g",after:{key,version:offset,data:{qty:key}}
  });
  const end = (txnId="spread") => frame("TXN_END",{txnId,cut:{topic:"orders",generation:"g",partition:"0",offset:"3"}});
  return {begin,change,end,frame,stream,disconnect:()=>disconnect?.(),stops:()=>stop};
}

test("a transaction is delivered only on its matching end", async()=>{
  const f = feed();
  let advanced = false;
  const next = f.stream.next().then(result=>{advanced = true;return result;});
  f.begin();
  f.change("A","2");
  await new Promise(resolve=>setTimeout(resolve,0));
  assert.equal(advanced,false);
  f.change("B","3");
  f.end();
  const { value, done } = await next;
  assert.equal(done,false);
  assert.equal(value.txnId,"spread");
  assert.equal(value.cut.offset,"3");
  assert.deepEqual(value.changes.map(c=>c.key),["A","B"]);
  await f.stream.return(undefined);
  assert.equal(f.stops(),1);
});

test("lost frames, disconnects and mismatched fences invalidate the pending transaction",async()=>{
  for(const failure of ["gap","disconnect","mismatch","nested","range"]){
    const f=feed();
    const next=f.stream.next();
    f.begin();
    f.change("A","2");
    switch(failure){
      case "gap": f.frame("TXN_END",{dseq:"4"}); break;
      case "disconnect": f.disconnect(); break;
      case "mismatch": f.end("other"); break;
      case "nested": f.begin(); break;
      case "range": f.change("B","5"); break;
    }
    await assert.rejects(next);
    assert.equal(f.stops(),1);
    assert.equal((await f.stream.next()).done,true);
  }
});

test("unsupported capabilities never send and ambiguous receipts stay unknown",async()=>{
  const options={txnId:"pair",producerId:"desk",producerSeq:"1"};
  const entries=[{key:"A",kind:"put",data:{qty:3}},{key:"B",kind:"delete"}] as const;
  let sent=0;
  const client={
    supports:()=>false,
    request:async()=>{sent++;return {op:"TXN_RESULT",outcome:"applied",achieved:"WRITTEN"};}
  };
  const topic=new Topic(client as unknown as Client,"orders",doc=>doc);
  await assert.rejects(topic.transact(entries,options),e=>e instanceof WriteError && e.outcome==="not-admitted");
  client.supports=()=>true;
  await assert.rejects(topic.transact([entries[0],entries[0]],options),/Duplicate/);
  assert.equal(sent,0);
  await assert.rejects(topic.transact(entries,options),e=>e instanceof WriteError && e.outcome==="unknown");
  assert.equal(sent,1);
});

test("paused audit iterator unsubscribes on overflow before the next poll", async () => {
  const f = feed();
  const pending = f.stream.next();
  f.change("0","1");
  assert.equal((await pending).value?.cut.offset,"1");
  for(let i=2; i<=258; ++i) f.change(String(i),String(i));
  assert.equal(f.stops(),1);
  await assert.rejects(f.stream.next(),/buffer full/);
  assert.equal(f.stops(),1);
  assert.equal((await f.stream.next()).done,true);
});

test("a continuous bounded backlog releases each consumed UTF-8 charge",async()=>{
  const f=feed();
  let next=f.stream.next();
  const label="a".repeat(96);
  f.change("A","1");
  f.change("B","2");
  for(let i=1;i<=12000;++i){
    const page=await next;
    assert.equal(page.value?.cut.offset,String(i));
    if (i===12000) break;
    f.change(label,String(i+2));
    next=f.stream.next();
  }
  assert.equal(f.stops(),0);
  await f.stream.return(undefined);
  assert.equal(f.stops(),1);
});

test("expiry and policy exits carry a removal and a redaction reason",async()=>{
  const f=feed();
  const image=(offset:string)=>({key:"A",offset,topic:"orders",generation:"g",after:null});
  const next=f.stream.next();
  f.frame("CHANGE",{...image("10"),kind:"FILTER_EXIT",reason:"POLICY_EXIT"});
  f.frame("CHANGE",{...image("11"),kind:"EXPIRE"});
  const exit=(await next).value!.changes[0];
  assert.equal(exit.after,null);
  assert.equal(exit.reason,"POLICY_EXIT");
  assert.equal((await f.stream.next()).value!.changes[0].kind,"EXPIRE");
  await f.stream.return(undefined);
});
