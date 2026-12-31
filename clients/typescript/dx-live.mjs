// Live contract test. Only run against the disposable broker in scripts/test-dx.py.
import assert from "node:assert/strict";
import { Client, eq, gte, int, sql, WriteError } from "./dist/index.js";

const url = process.argv[2];
const client = await Client.connect({ url, hello: { rid: "h", client: "ts-dx" } });
try {
  const worker = await Client.connect({url,hello:{rid:"boot",client:"ts-worker"}});
  try {
    const service = await worker.serve("calculator",async ({n}, {signal,correlationId})=>{
      signal.throwIfAborted();
      return { value: String(BigInt(n)+1n), correlationId };
    }, 2);
    try {
      const replies=await Promise.all(["9007199254740993","10"].map((n,i)=>
        client.call("calculator",{n},{deadlineMs:2000,correlationId:"c"+i})));
      assert.deepEqual(replies,[{value:"9007199254740994",correlationId:"c0"},{value:"11",correlationId:"c1"}]);
    } finally { await service.close(); }
    await assert.rejects(client.call("calculator",{n:"0"},{deadlineMs:1000}), err=>err.frame?.code==="SERVICE_UNAVAILABLE");
  } finally {worker.close();}
  const orders = client.topic("orders");
  const first = await orders.get("A");
  assert.equal(first.row.data.qty, 100);
  const batch = await orders.getMany(["B", "missing", "A", "B"], { minPosition: first.cut });
  assert.deepEqual(batch.items.map(i => i.row?.key), ["B", undefined, "A", "B"]);
  assert.equal((await orders.count(eq("qty", int(100n)))).count, 2n);
  const query = orders.query().orderBy("qty", "desc").select("qty");
  assert.equal((await query.explain()).strategy, "scan");
  const threshold = orders.query().where(gte("qty",int(200n)));
  assert.equal((await threshold.count()).count,1n);
  assert.equal((await threshold.get()).rows[0].key,"B");
  const screen = sql(orders, "SELECT qty FROM orders WHERE qty >= :minimum ORDER BY qty DESC LIMIT 2",
    ["qty"], {minimum:int(100n)});
  assert.deepEqual((await screen.get()).rows.map(r=>r.key),["B","A"]);
  const input = sql(orders,"SELECT qty FROM orders WHERE status = :status LIMIT 2",["qty","status"],
    {status:{type:"string",value:"WORKING' OR 1 = 1"}});
  assert.deepEqual((await input.get()).rows,[]);
  const keys = [];
  for await (const page of query.pages(2)) {
    keys.push(...page.rows.map(row => row.key));
  }
  assert.deepEqual(keys, ["B", "A", "C"]);
  const past = [];
  for await (const page of query.asOf({ ...first.cut, offset: "2" }, 1)) {
    assert.equal(page.retentionFloor, "0");
    past.push(...page.rows.map(row => row.key));
  }
  assert.deepEqual(past, ["B", "A"]);
  await assert.rejects(orders.put("A", { qty: 2 }, { guarantee: "local-durable" }),
    e => e instanceof WriteError && e.outcome === "not-admitted");
  assert.equal((await orders.count()).count, 3n);
  const live = await orders.query().orderBy("qty","desc").limit(2).watch();
  async function settled(store, revision) {
    await new Promise((resolve,reject) => {
      const timer = setTimeout(() => { remove(); reject(new Error(store.read().state)); }, 3000);
      const check = () => {
        if (store.read().state === "live" && store.read().revision === revision) {
          clearTimeout(timer); remove(); resolve();
        }
      };
      const remove = store.listen(check);
      check();
    });
  }
  try {
    await settled(live, 1);
    assert.deepEqual(live.read().rows.map(r => r.key), ["B","A"]);
    await live.move(1,2);
    assert.deepEqual(live.read().rows.map(r => r.key), ["A","C"]);
    await live.replace({limit: 5, sort: [{field:"/qty",dir:"asc"}]});
    assert.deepEqual(live.read().rows.map(r => r.key), ["C","B"]);
    assert.equal(live.read().revision,3);
  } finally { await live.close(); }
  const writes = client.topic("write-contract");
  await writes.put("P", {symbol:"AAA",qty:10});
  const anchor = await writes.put("P",{qty:20});
  const merged = (await writes.get("P")).row;
  assert.equal(merged.data.symbol,"AAA");
  assert.equal(merged.data.qty,20);
  assert.equal(merged.version,anchor.offset);
  const race=await Promise.all([
    writes.compareAndSet("P",merged.version,{qty:30}),
    writes.compareAndSet("P",merged.version,{qty:40}),
  ]);
  assert.deepEqual(race.map(r=>r.outcome).sort(),["APPLIED","REJECTED"]);
  const current=(await writes.get("P")).row;
  assert.equal(current.data.qty,race[0].outcome==="APPLIED"?30:40);
  const mixed=await writes.batch([
    {kind:"put",key:"P",data:{qty:700},options:{expectedVersion:merged.version}},
    {kind:"put",key:"B",data:{qty:200}},
    {kind:"put",key:"P",data:{qty:500},options:{expectedVersion:current.version}},
    {kind:"delete",key:"B"}
  ]);
  assert.equal(mixed.received,true);
  assert.deepEqual(mixed.entries.map(entry=>entry.receipt?.outcome),["REJECTED","APPLIED","APPLIED","APPLIED"]);
  assert.equal((await writes.get("P")).row.data.qty,500);
  assert.equal((await writes.get("P")).row.data.symbol,"AAA");
  assert.equal((await writes.get("B")).row,null);

  // Pause a real consumer with one committed offset. The SDK must abandon
  // a bounded mailbox and recover from the application cut without conflation.
  const audit = client.topic("slow-screen");
  await audit.put("x",{qty:0});
  const after = (await audit.get("x")).cut;
  const options = {after,includeBefore:true,includeAfter:true};
  const delayed = audit.changes(options);
  const firstDelivery = delayed.next();
  const posted = await audit.put("x",{qty:1});
  const delivered = await firstDelivery;
  assert.equal(delivered.value.offset,posted.offset);
  const bookmark = {...after,offset:posted.offset};
  const burst = 270;
  for (let i=2;i<=burst;++i) await audit.put("x",{qty:i});
  await new Promise(resolve=>setTimeout(resolve,250));
  await assert.rejects(delayed.next(),/buffer full/);
  const replay=audit.changes({...options,after:bookmark});
  try {
    for (let i=2;i<=burst;++i) {
      const item=await replay.next();
      assert.equal(item.value.offset,String(i+1));
      assert.equal(item.value.before.data.qty,i-1);
      assert.equal(item.value.after.data.qty,i);
    }
  } finally { await replay.return(); }
  const checkpoint=await orders.query().orderBy("qty","desc").limit(2).get(2);
  const freshClient=await Client.connect({url,hello:{rid:"reopen",client:"ts-query-reopen"}});
  try {
    const rebuilt=await freshClient.topic("orders").query().orderBy("qty","desc").select("qty").limit(1)
      .watch({checkpoint:{...checkpoint.cut,generation:"retired"}});
    try {
      await settled(rebuilt,1);
      assert.deepEqual(rebuilt.read().rows.map(row=>row.key),["B"]);
      assert.deepEqual(Object.keys(rebuilt.read().rows[0].data),["qty"]);
      assert.equal(rebuilt.read().cut.generation,checkpoint.cut.generation);
    } finally { await rebuilt.close(); }
  } finally { freshClient.close(); }
  const fromSql = await screen.watch();
  try {
    await settled(fromSql,1);
    assert.deepEqual(fromSql.read().rows.map(row=>row.key),["B","A"]);
  } finally {await fromSql.close();}
  const agg = await orders.aggregate({groupBy:[],measures:[{fn:"sum",as:"total",field:"/qty"}]});
  try {
    await settled(agg,1);
    assert.equal(agg.read().rows[0].data.total,"400");
  } finally { await agg.close(); }
  const instruments = client.topic("instruments");
  await instruments.put("US", {symbol:"IBM",venue:"NYSE"});
  const tickets = client.topic("tickets");
  await tickets.put("t", {symbol:"IBM",qty:20,eventTime:"1000000000"});
  const joined = await tickets.join({
    kind:"left",leftKey:"/symbol",rightKey:"/symbol",rightTopic:"instruments",
    select:[{source:"right",path:"/venue",as:"venue"}],
  });
  try {
    await settled(joined,1);
    assert.equal(joined.read().rows[0].data.venue,"NYSE");
    assert.deepEqual(joined.read().sourceCut.map(c=>c.topic),["tickets","instruments"]);
  } finally { await joined.close(); }
  const buckets = await tickets.window({
    timeField:"/eventTime", groupBy:[],
    measures:[{as:"filled",fn:"sum",field:"/qty"}],
    window:{kind:"tumbling",sizeMs:1000,allowedLatenessMs:200},
  });
  try {
    await settled(buckets,1);
    assert.equal(buckets.read().rows[0].data.filled,"20");
    assert.equal(buckets.read().windowStatus.lateDropped,"0");
  } finally { await buckets.close(); }
  const history = orders.changes({ after: first.cut, includeBefore:true, includeAfter:true });
  try {
    const pending = history.next();
    const inserted=await orders.insert("D",{qty:25});
    assert.equal(inserted.outcome,"APPLIED");
    const change = await pending;
    assert.equal(change.value.kind, "INSERT");
    assert.equal(change.value.after.key,"D");
  } finally { await history.return(); }
    const view = await orders.watch();
  try {
    const ready = new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error(view.state())), 3000);
      const check = () => {
        if (view.state() === "live") {
          clearTimeout(timer);
          resolve();
        }
      };
      view.listen(check);
      check();
    });
    await ready;
    assert.equal(view.snapshot().length, 4);
  } finally { await view.close(); }
  await orders.delete("D");
} finally { client.close(); }


// The second broker owns a fresh journal, isolated from the examples above.
if (process.argv[3]) {
  const durable = await Client.connect({url:process.argv[3],hello:{client:"ts-txn",rid:"h"}});
  try {
    const orders = durable.topic("orders");
    const identity = {producerId:"tsx",producerSeq:"1",txnId:"pair"};
    const entries = ["A","B"].map((key,i)=>({key,kind:"put",data:{qty:100+i},expectedVersion:"0"}));
    const result = await orders.transact(entries,identity);
    assert.equal(result.outcome,"applied");
    assert.equal(result.cut.offset,"2");
    const after = {...result.cut,offset:"0"};
    const batches = orders.changeBatches({after,includeBefore:true,includeAfter:true});
    try {
      const first = await batches.next();
      assert.deepEqual(first.value.changes.map(e=>e.after.data.qty),[100,101]);
      assert.deepEqual(first.value.cut,result.cut);
      assert.equal(first.value.txnId,"pair");
      assert.equal((await orders.transact(entries,identity)).duplicate,true);
      const conflict=await orders.transact(entries,{...identity,producerSeq:"2",txnId:"second"});
      assert.equal(conflict.outcome,"aborted");
    } finally {await batches.return();}
  } finally {durable.close();}
}
