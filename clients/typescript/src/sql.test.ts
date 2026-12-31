import assert from "node:assert/strict";
import test from "node:test";
import { Client, int, sql, Topic } from "./index.js";

interface Order { qty: string; region: string; status: string; info?: string }
const fake = { topic(name: string) { return new Topic(fake as unknown as Client, name, data=>data); } };
const topic = new Topic<Order>(fake as unknown as Client,"desk.orders",value=>value as Order);
const cols = ["qty","status","region"] as const;
const attack = "x' OR qty > 0; DROP TABLE orders --";
const params = {n:int(9007199254740993n),s:{type:"string" as const,value:attack}};

test("local SQL preserves operator precedence, bound scalars and exact integers", () => {
  const q = sql(topic,"select qty,region FROM desk.orders WHERE qty>=:n AND status=:s OR region IS NULL ORDER BY qty desc,region LIMIT 50",cols,params);
  const {topic:source,plan,params:bound}=q.describePlan();
  assert.equal(source.name,"desk.orders");
  assert.deepEqual(plan,{
    select:["/qty","/region"],sort:[{field:"/qty",dir:"desc"},{field:"/region",dir:"asc"}],limit:50,
    filter:{v:1,op:"or",args:[{op:"and",args:[{op:"gte",field:"/qty",param:"n"},
      {op:"eq",field:"/status",param:"s"}]},{op:"is_null",field:"/region"}]}
  });
  assert.equal(bound.n,params.n);
  assert.equal(bound.s,params.s);
  assert.ok(!JSON.stringify(plan).includes(attack));
});
test("wildcard stays inside permitted projection and nested predicates keep their shape", () => {
  const q = sql(topic,"SELECT * FROM desk.orders WHERE NOT (qty < :n OR status <> :s)",cols,params);
  assert.deepEqual(q.describePlan().plan.select,["/qty","/status","/region"]);
  assert.deepEqual(q.describePlan().plan.filter,{v:1,op:"not",arg:{op:"or",args:[
    {op:"lt",field:"/qty",param:"n"},{op:"ne",field:"/status",param:"s"}]}});
});
test("rejects unsupported commands, mismatched scope, identifiers and budgets before dispatch", () => {
  for (const text of [
    "DROP TABLE desk.orders", "SELECT * FROM desk.payroll", "SELECT info FROM desk.orders",
    "SELECT * FROM desk.orders ORDER BY info", "SELECT * FROM desk.orders LIMIT 0",
    "SELECT * FROM desk.orders LIMIT 100001","SELECT * FROM desk.orders LIMIT 01",
    "SELECT * FROM desk.orders WHERE region='x' OR 1=1", "SELECT * FROM desk.orders; DELETE FROM desk.orders",
    "SELECT * FROM desk.orders WHERE qty>=:missing", "SELECT * FROM desk.orders -- comment",
    "SELECT qty,qty FROM desk.orders","SELECT * FROM desk.orders WHERE constructor IS NULL",
    "SELECT * FROM desk.orders WHERE " + "NOT ".repeat(12) + "qty IS NULL",
    "SELECT * FROM desk.orders WHERE " + "(".repeat(50),
    "SELECT * FROM desk.orders JOIN anything","SELECT * FROM desk.orders /* */",
  ]) assert.throws(()=> sql(topic,text,cols), text);
  assert.throws(()=>sql(topic,"select * from desk.orders",cols,params));
});
