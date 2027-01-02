import { VoltsError, VoltsSession, type SessionOptions } from "./session.js";
import type { WireMessage } from "./types.js";
import { VersionedSnapshotEpoch } from "./versioned_reducer.js";
import { ViewBatchReducer, type ViewBatchBase } from "./view_batch.js";

export interface Position { topic: string; generation: string; partition: "0"; offset: string }
export interface Row<T> { key: string; version: string; data: Readonly<T>; position: Position }
export interface ReadOptions { minPosition?: Position; deadlineMs?: number; signal?: AbortSignal }
export type Scalar =
  | { type: "string" | "int" | "decimal" | "timestamp"; value: string }
  | { type: "bool"; value: boolean } | { type: "null" };
type Predicate =
  | { op: "eq" | "ne" | "lt" | "lte" | "gt" | "gte"; field: string; value: Scalar }
  | { op: "eq" | "ne" | "lt" | "lte" | "gt" | "gte"; field: string; param: string }
  | { op: "is_null" | "is_missing"; field: string }
  | { op: "in"; field: string; values: Scalar[] }
  | { op: "and" | "or"; args: Predicate[] }
  | { op: "not"; arg: Predicate };
export type Expr = Predicate & { v: 1 };
export type Params = Readonly<Record<string, Scalar>>;
export interface Plan {
  filter?: Expr;
  select?: string[];
  sort?: { field: string; dir: "asc" | "desc" }[];
  limit?: number;
}
export interface Page<T> {
  queryId: string;
  cut: Position;
  rows: ReadonlyArray<Row<T>>;
  done: boolean;
  cursor?: string;
  retentionFloor?: string;
}
export interface WriteOptions {
  guarantee?: "memory" | "journaled" | "local-durable" | "replica-written" | "quorum-durable";
  expectedVersion?: string;
  producer?: { producerId: string; producerSeq: string };
}

export type BatchWrite<T> = { key:string; options?: WriteOptions } & (
    | { kind:"put"; data:Partial<T> }
    | { kind:"delete" }
);
export interface PublishReceipt {
  outcome: "APPLIED" | "REJECTED" | "UNCHANGED";
  offset: UInt64;
  achieved?: string;
  duplicate: boolean;
}
export type EntryOutcome = {key:string;receipt:PublishReceipt;error?:never} |
                           {key:string;error:WriteError;receipt?:never};
export interface BatchReceipt {
  received:boolean;
  entries:readonly EntryOutcome[];
}
export type TransactionEntry<T> = {key: string; expectedVersion?: string} & (
  | {kind: "put"; data: Partial<T>}
  | {kind: "delete"}
  | {kind: "patch"; baseVersion: string; ops: readonly Record<string, unknown>[]}
);
export interface TransactionOptions {
  txnId: string;
  producerId: string;
  producerSeq: string;
  receipt?: NonNullable<WriteOptions["guarantee"]>;
}
export type TransactionResult =
  | {outcome:"aborted"; index:number; code:string}
  | {outcome:"applied"; cut:Position; achieved:"DURABLE"; duplicate:boolean;
     entries:readonly {key:string; version:string; offset:string}[]};

export class WriteError extends Error {
  constructor(readonly outcome: "unknown" | "committed" | "not-admitted",
              readonly code: string, readonly frame?: WireMessage, cause?: unknown) {
    super(code, { cause });
  }
}

function object(v: unknown): Record<string, unknown> {
  if (!v || typeof v !== "object" || Array.isArray(v)) throw new Error("Expected object");
  return v as Record<string, unknown>;
}

function id(v: unknown): string {
  if (typeof v !== "string" || !v) throw new Error("Expected nonempty identifier");
  return v;
}

declare const unsigned: unique symbol;
export type UInt64 = string & { readonly [unsigned]: true };

/** Validate wire text before storing a checkpoint or passing a version back. */
export function u64(v: unknown): UInt64 {
  const s = id(v);
  if (!/^(0|[1-9][0-9]{0,19})$/.test(s) || BigInt(s) > 18446744073709551615n) {
    throw new Error("Invalid uint64");
  }
  return s as UInt64;
}

declare const fixed: unique symbol;
export type FixedDecimal = string & { readonly [fixed]: true };

/** Validate a schema decimal without converting or rounding the input. */
export function fixedDecimal(text: string, precision: number, scale: number): FixedDecimal {
  if (!Number.isInteger(precision) || precision < 1 || precision > 38 ||
      !Number.isInteger(scale) || scale < 0 || scale > precision) {
    throw new RangeError("Invalid decimal bounds");
  }
  const match = typeof text === "string" && /^(-?)(0|[1-9][0-9]{0,37})(?:\.([0-9]{1,38}))?$/.exec(text);
  if (!match) throw new Error("Invalid decimal");
  const [, negative, whole, fraction = ""] = match;
  if (fraction.length !== scale || (whole !== "0" && whole.length > precision - scale) ||
      (negative && whole === "0" && !/[1-9]/.test(fraction))) throw new Error("Invalid decimal");
  return text as FixedDecimal;
}

export interface CheckedPosition extends Position { offset: UInt64 }
export interface CheckedRow<T> extends Row<T> { version: UInt64; position: CheckedPosition }

function position(topic: string, reply: Record<string, unknown>): CheckedPosition {
  const cut = object(reply.cut);
  if (cut.topic !== topic || cut.partition !== "0" ||
      (reply.generation !== undefined && reply.generation !== cut.generation)) throw new Error("Wrong cut");
  return { topic, generation: id(cut.generation), partition: "0", offset: u64(cut.offset) };
}

function row<T>(raw: unknown, cut: CheckedPosition, decode: (doc: unknown) => T): CheckedRow<T> {
  const r = object(raw);
  const version = u64(r.version);
  if (BigInt(version) > BigInt(cut.offset)) throw new Error("Row newer than cut");
  return { key: id(r.key), version, data: decode(object(r.data)), position: cut };
}

function path(field: string): string {
  return "/" + field.replaceAll("~", "~0").replaceAll("/", "~1");
}
export function int(value: string | bigint): Scalar {
  if ((typeof value !== "bigint" && typeof value !== "string") || !/^-?(0|[1-9][0-9]{0,38})$/.test(String(value))) throw new Error("Invalid exact integer");
  return { type: "int", value: String(value) };
}
export function eq(field: string, value: Scalar): Expr {
  return { v: 1, op: "eq", field: path(field), value };
}
export function lt(field: string, value: Scalar): Expr {
  return { v: 1, op: "lt", field: path(field), value };
}
export function lte(field: string, value: Scalar): Expr {
  return { v: 1, op: "lte", field: path(field), value };
}
export function gt(field: string, value: Scalar): Expr {
  return { v: 1, op: "gt", field: path(field), value };
}
export function gte(field: string, value: Scalar): Expr {
  return { v: 1, op: "gte", field: path(field), value };
}
function child({ v: _v, ...expr }: Expr): Predicate { return expr; }
export function and(...args: Expr[]): Expr { return { v: 1, op: "and", args: args.map(child) }; }
export function or(...args: Expr[]): Expr { return { v: 1, op: "or", args: args.map(child) }; }
export function not(arg: Expr): Expr { return { v: 1, op: "not", arg: child(arg) }; }

const identityDecoder = <T>(doc: unknown) => doc as T;
const READ = "dx_read_v1";
const QUERY = "dx_query_v1";
const HISTORY = "dx_history_v1";
let nextId = 0;
function requestId() { return "dx-" + ++nextId; }

export class Client {
  private constructor(readonly session: VoltsSession, private readonly versions: Record<string, unknown>,
                      readonly strict: boolean) {}

  static async connect(options: SessionOptions, strict = false): Promise<Client> {
    const caps = new Set(options.hello.capabilities ?? ["snapshot", "progress"]);
    for (const cap of ["dx_extensions_v1", READ, QUERY, HISTORY, "dx_index_v1", "dx_conditional_insert_v1", "dx_rpc_v1", "dx_join_v1","dx_window_v1", "dx_live_query_v1", "dx_rank_updates_v1", "dx_query_reset_v1", "dx_viewport_v1", "dx_changefeed_v1", "dx_txn_v1", "dx_aggregate_v1"]) caps.add(cap);
    if (strict) caps.add("strict_receipt");
    const session = new VoltsSession({ ...options, hello: { ...options.hello, capabilities: [...caps] } });
    const welcome = await session.open();
    try {
      const versions = object(welcome.extensions ?? {});
      if (caps.has("strict_receipt") && (!versions.strict_receipt ||
          object(versions.strict_receipt).floor !== "DURABLE" || object(versions.strict_receipt).version !== 1)) {
        throw new WriteError("not-admitted", "UNSUPPORTED_CAPABILITY");
      }
      return new Client(session, versions, caps.has("strict_receipt"));
    } catch (error) {
      session.close();
      throw error;
    }
  }

  supports(name: string): boolean {
    const entry = this.versions[name];
    return !!entry && object(entry).version === 1;
  }
  topic<T = Record<string, unknown>>(name: string, decode: (doc: unknown) => T = identityDecoder) {
    return new Topic(this, name, decode);
  }
  async request(cap: string, command: Record<string, unknown>, expected: string, signal?: AbortSignal) {
    signal?.throwIfAborted();
    if (!this.supports(cap)) throw new VoltsError({ op: "ERROR", code: "UNSUPPORTED_CAPABILITY" });
    const rid = requestId();
    const cancel = () => {
      if (command.op === "QUERY" || command.op === "QUERY_AS_OF") void this.cancel(rid).catch(() => {});
    };
    signal?.addEventListener("abort", cancel, { once: true });
    try {
      const reply = await this.session.send({ ...command, rid });
      signal?.throwIfAborted();
      if (reply.op !== expected || reply.rid !== rid) throw new VoltsError(reply);
      return reply;
    } finally {
      signal?.removeEventListener("abort", cancel);
    }
  }
  private inflight = new Set<string>();
  async call<R = Record<string, unknown>>(service: string, payload: object,
      options: CallOptions, decode: (doc: unknown) => R = doc => doc as R): Promise<R> {
    const correlationId = options.correlationId ?? requestId();
    if (this.inflight.has(correlationId)) throw new Error("Duplicate correlation");
    if (this.inflight.size >= 128) throw new Error("Request capacity reached");
    this.inflight.add(correlationId);
    try { return await callService(this, service, correlationId, payload, options, decode); }
    finally { this.inflight.delete(correlationId); }
  }
  serve(service: string, handler: RequestHandler, maxInFlight = 1) {
    return serve(this, service, handler, maxInFlight);
  }
  cancel(queryId: string) { return this.request(QUERY, { op: "QUERY_CANCEL", queryId }, "ACK"); }
  close() { this.session.close(); }
}

export class Topic<T> {
  constructor(readonly client: Client, readonly name: string, readonly decode: (doc: unknown) => T) {}

  private async read(keys: readonly string[], many: boolean, options: ReadOptions) {
    const { signal, minPosition, deadlineMs } = options;
    if (keys.length < 1 || keys.length > 256) throw new RangeError("Expected 1 to 256 keys");
    if (minPosition) {
      if (minPosition.topic !== this.name || minPosition.partition !== "0") throw new Error("Wrong position");
      u64(minPosition.offset);
    }
    const op = many ? "GET_MANY" : "GET";
    const reply = await this.client.request(READ, {
      op, topic: this.name, ...(many ? { keys } : { key: keys[0] }), minPosition, deadlineMs,
    }, op + "_RESULT", signal);
    const cut = position(this.name, reply);
    if (minPosition && (cut.generation !== minPosition.generation || BigInt(cut.offset) < BigInt(minPosition.offset))) {
      throw new Error("Stale position");
    }
    const values = many ? reply.items : [reply];
    if (!Array.isArray(values) || values.length !== keys.length) throw new Error("Invalid result length");
    const items = values.map((value, i) => {
      const item = object(value);
      const key = keys[i];
      if (item.key !== key || typeof item.found !== "boolean" || item.found !== ("row" in item)) {
        throw new Error("Invalid read result");
      }
      const image = item.found ? row(item.row, cut, this.decode) : null;
      if (image && key !== image.key) throw new Error("Wrong key");
      return { key, row: image };
    });
    return { items, cut };
  }

  async get(key: string, options: ReadOptions = {}) {
    const { items, cut } = await this.read([key], false, options);
    return { row: items[0].row, cut };
  }
  getMany(keys: readonly string[], options: ReadOptions = {}) { return this.read(keys, true, options); }
  async count(filter?: Expr, params?: Params) {
    const reply = await this.client.request(READ, { op: "COUNT", topic: this.name, filter, params }, "COUNT_RESULT");
    if (reply.exact !== true) throw new Error("Expected exact count");
    return { count: BigInt(u64(reply.count)), cut: position(this.name, reply) };
  }
  async describe() {
    const reply = await this.client.request(READ, { op: "DESCRIBE_TOPIC", topic: this.name }, "TOPIC_DESCRIPTION");
    position(this.name, reply);
    return reply;
  }
  query() { return new Query(this); }
  async insert(key: string, data: T, options: Omit<WriteOptions, "expectedVersion"> = {}) {
    if (!this.client.supports("dx_conditional_insert_v1")) throw new WriteError("not-admitted", "UNSUPPORTED_CAPABILITY");
    return this.write(key, { data, ifAbsent: true }, options);
  }
  compareAndSet(key: string, expectedVersion: string, data: Partial<T>, options: WriteOptions = {}) {
    return this.put(key, data, { ...options, expectedVersion: u64(expectedVersion) });
  }
  put(key: string, data: Partial<T>, options?: WriteOptions) { return this.write(key, { data }, options); }
  delete(key: string, options?: WriteOptions) { return this.write(key, { delete: true }, options); }

  private prepare(key:string,body:object,options:WriteOptions) {
    if (!key || new TextEncoder().encode(key).length>256) throw new WriteError("not-admitted","BAD_SCHEMA");
    const guarantee = options.guarantee ?? (this.client.strict ? "local-durable" : "memory");
    if (guarantee === "quorum-durable" || guarantee === "replica-written" ||
        (guarantee === "local-durable") !== this.client.strict) {
      throw new WriteError("not-admitted", "UNSUPPORTED_CAPABILITY");
    }
    const expectedVersion = options.expectedVersion === undefined ? undefined : u64(options.expectedVersion);
    const producer = options.producer;
    if (producer && (BigInt(u64(producer.producerSeq)) < 1n || !producer.producerId)) throw new Error("Invalid producer");
    const frame = {
      op: "PUBLISH" as const, rid: requestId(), topic: this.name, key, ...body, expectedVersion,
      producerId: producer?.producerId, producerSeq: producer?.producerSeq,
      receipt: this.client.strict ? "DURABLE" : undefined,
    };
    return {frame,guarantee};
  }

  private async write(key:string,body:object,options:WriteOptions={}):Promise<PublishReceipt>{
    const {frame,guarantee}=this.prepare(key,body,options);
    JSON.stringify(frame);
    let ack: WireMessage;
    try { ack = await this.client.session.send(frame); }
    catch (cause) { throw new WriteError("unknown", "NO_RECEIPT", undefined, cause); }
    return this.receipt(ack,guarantee);
  }

  /** Entries are independent writes. Reconcile only ambiguous entries before retrying. */
  async batch(input:readonly BatchWrite<T>[]):Promise<BatchReceipt>{
    if (!input.length || input.length>1024) throw new WriteError("not-admitted","BAD_BATCH_SIZE");
    const writes=input.map(entry=>{
      if (entry.kind!=="put" && entry.kind!=="delete") throw new WriteError("not-admitted","BAD_SCHEMA");
      return this.prepare(entry.key,entry.kind==="delete"? {delete:true}:{data:entry.data},entry.options??{});
    });
    const {received,members}=await this.client.session.sendBatch(requestId(),writes.map(w=>w.frame));
    const entries=members.map((reply,i):EntryOutcome=>{
      const {frame,guarantee}=writes[i];
      const key=frame.key;
      if(reply.status==="rejected") return {key,error:new WriteError("unknown","NO_RECEIPT",undefined,reply.reason)};
      try { return {key,receipt:this.receipt(reply.value,guarantee)}; }
      catch(cause){
        return {key,error:cause instanceof WriteError? cause : new WriteError("unknown","INVALID_RECEIPT",reply.value,cause)};
      }
    });
    return {received,entries};
  }

  private receipt(ack:WireMessage,guarantee:"memory"|"journaled"|"local-durable"):PublishReceipt{
    if (ack.op !== "ACK" || !["APPLIED", "REJECTED", "UNCHANGED"].includes(String(ack.level))) {
      throw new WriteError("unknown", ack.code ?? "INVALID_RECEIPT", ack);
    }
    if (ack.level === "APPLIED") {
      const floor = { memory: 0, journaled: 1, "local-durable": 2 }[guarantee];
      if (["APPLIED", "WRITTEN", "DURABLE"].indexOf(String(ack.achieved)) < floor) {
        throw new WriteError("committed", "RECEIPT_UNAVAILABLE", ack);
      }
    }
    return { outcome: ack.level as PublishReceipt["outcome"], offset: u64(ack.offset), achieved: ack.achieved, duplicate: ack.duplicate === true };
  }

  async transact(entries: readonly TransactionEntry<T>[], options: TransactionOptions): Promise<TransactionResult> {
    if (!this.client.supports("dx_txn_v1")) throw new WriteError("not-admitted", "UNSUPPORTED_CAPABILITY");
    const { txnId, producerId, producerSeq, receipt = "local-durable" } = options;
    if (receipt === "replica-written" || receipt === "quorum-durable") {
      throw new WriteError("not-admitted","UNSUPPORTED_RECEIPT");
    }
    if (!/^[a-zA-Z0-9_.:-]{1,128}$/.test(txnId) || !/^[a-zA-Z0-9_.:-]{1,128}$/.test(producerId) ||
        u64(producerSeq) === "0" || entries.length < 1 || entries.length > 64) throw new Error("Invalid transaction");
    const keys = entries.map(e => {
      if (e.expectedVersion !== undefined) u64(e.expectedVersion);
      if (e.kind === "patch") u64(e.baseVersion);
      if (e.kind === "put") object(e.data);
      return id(e.key);
    });
    if (new Set(keys).size !== entries.length) throw new Error("Duplicate transaction key");
    const request = {op:"TRANSACT",topic:this.name,txnId,producerId,producerSeq,entries,receipt};
    JSON.stringify(request);
    let reply:WireMessage;
    try {
      reply = await this.client.request("dx_txn_v1",request,"TXN_RESULT");
    } catch (cause) {
      if (cause instanceof VoltsError && cause.frame.op === "ERROR") {
        const code = cause.frame.code ?? "NO_RECEIPT";
        const known = ["BAD_SCHEMA","UNSUPPORTED_CAPABILITY","UNSUPPORTED_RECEIPT","NOT_ENTITLED",
          "SEQUENCE_CONFLICT","DISK_PRESSURE","BUSY"].includes(code);
        throw new WriteError(known ? "not-admitted" : "unknown",code,cause.frame);
      }
      throw new WriteError("unknown","NO_RECEIPT",undefined,cause);
    }
    try {
      if (reply.topic !== this.name || reply.txnId !== txnId) throw new Error("Unexpected transaction");
      if (reply.outcome === "aborted") {
        const index = reply.index;
        if (!Number.isInteger(index) || Number(index) < 0 || Number(index) >= keys.length) throw new Error("Invalid conflict");
        return { outcome:"aborted", index:Number(index), code:id(reply.code) };
      }
      if (reply.outcome !== "applied" || reply.achieved !== "DURABLE" || typeof reply.duplicate !== "boolean" ||
          !Array.isArray(reply.entries) || reply.entries.length !== keys.length) throw new Error("Invalid transaction receipt");
      const cut = position(this.name,reply);
      const start = BigInt(cut.offset) - BigInt(keys.length) + 1n;
      if (start < 1n) throw new Error("Invalid range");
      const rows = reply.entries.map((item:unknown, i:number)=>{
        const e = object(item);
        const offset = u64(e.offset);
        if (e.key !== keys[i] || u64(e.version) !== offset || BigInt(offset) !== start+BigInt(i)) {
          throw new Error("Invalid transaction position");
        }
        return {key:keys[i]!,version:offset,offset};
      });
      return { outcome:"applied", achieved:"DURABLE", cut, duplicate:reply.duplicate, entries:rows };
    } catch (cause) {
      throw new WriteError("unknown","INVALID_RECEIPT",reply,cause);
    }
  }

  async *changes(options: ChangeOptions) {
    for await (const batch of changeBatches(this, options, false)) yield* batch.changes;
  }

  /** Apply the returned changes and save their cut in a single sink operation. */
  changeBatches(options: ChangeOptions) { return changeBatches(this, options, true); }
  join<R extends object = Record<string, unknown>>(options: JoinOptions, decode: (doc: unknown) => R = doc => doc as R){
    return subscribePlan(this.client,this.name,"SUBSCRIBE_JOIN",{...options,maxMatchesPerLeft:1},decode);
  }
  window(options: EventWindowOptions){
    return subscribePlan(this.client,this.name,"SUBSCRIBE_WINDOW",{...options,latePolicy:"drop"},doc=>object(doc));
  }
  aggregate(options: AggregateOptions) {
    return subscribePlan(this.client, this.name, "SUBSCRIBE_AGGREGATE", { ...options }, doc => doc);
  }
  async watch(where?: string) {
    const collection = new LiveCollection(this.client.session, requestId(), this.decode);
    await collection.start(this.name, where);
    return collection;
  }
}

export class Query<T> {
  constructor(private readonly topic: Topic<T>, private readonly plan: Plan = {}, private readonly params: Params = {}) {}
  /** Stable inputs for optional UI adapters. */
  describePlan() { return { topic: this.topic, plan: this.plan, params: this.params }; }
  where(filter: Expr) {
    return new Query(this.topic, { ...this.plan, filter: this.plan.filter ? and(this.plan.filter, filter) : filter }, this.params);
  }
  orderBy(field: keyof T & string, dir: "asc" | "desc" = "asc") {
    return new Query(this.topic, { ...this.plan, sort: [...this.plan.sort ?? [], { field: path(field), dir }] }, this.params);
  }
  select<K extends keyof T & string>(...fields: K[]) {
    const topic = this.topic.client.topic<Pick<T,K>>(this.topic.name);
    return new Query(topic, { ...this.plan, select: fields.map(path) }, this.params);
  }
  bind(params: Params) { return new Query(this.topic, this.plan, { ...params }); }
  limit(limit: number) { return new Query(this.topic, { ...this.plan, limit }, this.params); }
  count() { return this.topic.count(this.plan.filter, this.params); }
  explain() {
    return this.topic.client.request(QUERY, { op: "EXPLAIN_QUERY", topic: this.topic.name, plan: this.plan, params: this.params }, "QUERY_EXPLAIN");
  }
  watch(options: { checkpoint?: Position } = {}) {
    const prior = options.checkpoint;
    if (prior && !this.topic.client.supports("dx_query_reset_v1")) {
      throw new Error("UNSUPPORTED_CAPABILITY");
    }
    return subscribePlan(this.topic.client, this.topic.name, "SUBSCRIBE_QUERY",
      { plan: this.plan, params: this.params, ...(prior ? { checkpoint:prior, start:"after" } : {}) }, this.topic.decode);
  }
  async get(pageSize = 128, signal?: AbortSignal): Promise<Page<T>> {
    return this.fetch({ op: "QUERY", topic: this.topic.name, plan: this.plan, params: this.params, pageSize }, signal);
  }
  private async fetch(command: Record<string, unknown>, signal?: AbortSignal): Promise<Page<T>> {
    const capability = command.op === "QUERY_AS_OF" ? HISTORY : QUERY;
    const reply = await this.topic.client.request(capability, command, "QUERY_PAGE", signal);
    const cut = position(this.topic.name, reply);
    if (typeof reply.done !== "boolean" || reply.done === ("cursor" in reply) ||
        !Array.isArray(reply.rows) || reply.rows.length > 256) throw new Error("Invalid query page");
    const rows = reply.rows.map(r => row(r, cut, this.topic.decode));
    const retentionFloor = reply.retentionFloor === undefined ? undefined : u64(reply.retentionFloor);
    if ((command.op === "QUERY_AS_OF" || retentionFloor !== undefined) &&
        (reply.resolvedOffset !== cut.offset || retentionFloor === undefined ||
         BigInt(retentionFloor) > BigInt(cut.offset))) throw new Error("Invalid history cut");
    return { queryId: id(reply.queryId), cut, rows, done: reply.done, cursor: reply.done ? undefined : id(reply.cursor), retentionFloor };
  }
  async *pages(pageSize = 128, signal?: AbortSignal): AsyncGenerator<Page<T>> {
    yield* this.iterate(await this.get(pageSize, signal), signal);
  }
  async *asOf(at: Position, pageSize = 128, signal?: AbortSignal): AsyncGenerator<Page<T>> {
    if (at.topic !== this.topic.name || at.partition !== "0") throw new Error("Wrong position");
    const asOf = { generation: id(at.generation), offset: u64(at.offset) };
    const page = await this.fetch({ op: "QUERY_AS_OF", asOf, topic: this.topic.name,
      plan: this.plan, params: this.params, pageSize }, signal);
    if (page.cut.generation !== asOf.generation || page.cut.offset !== asOf.offset) {
      await this.topic.client.cancel(page.queryId).catch(() => {});
      throw new Error("Wrong historical cut");
    }
    yield* this.iterate(page, signal);
  }
  /** Resolve an exact server commit timestamp within the retained generation. */
  async *asOfTime(generation: string, timestampNs: bigint, pageSize = 128, signal?: AbortSignal): AsyncGenerator<Page<T>> {
    if (typeof timestampNs !== "bigint" || timestampNs < -18446744073709551615n || timestampNs > 18446744073709551615n) {
      throw new RangeError("Invalid commit time");
    }
    const asOf = {generation: id(generation), timestampNs: timestampNs.toString()};
    const page = await this.fetch({op:"QUERY_AS_OF",asOf,topic:this.topic.name,
      plan:this.plan,params:this.params,pageSize},signal);
    if (page.cut.generation !== generation) {
      await this.topic.client.cancel(page.queryId).catch(() => {});
      throw new Error("Historical generation changed");
    }
    yield* this.iterate(page, signal);
  }
  private async *iterate(page: Page<T>, signal?: AbortSignal): AsyncGenerator<Page<T>> {
    const { queryId, cut, retentionFloor } = page;
    try {
      while (true) {
        yield page;
        if (page.done) return;
        page = await this.fetch({ op: "QUERY_NEXT", cursor: page.cursor }, signal);
        if (page.queryId !== queryId || page.cut.offset !== cut.offset || page.cut.generation !== cut.generation ||
            page.retentionFloor !== retentionFloor) {
          throw new Error("Query cut changed");
        }
      }
    } finally {
      if (!page.done) await this.topic.client.cancel(queryId).catch(() => {});
    }
  }
}

export type CollectionState = "snapshotting" | "live" | "stale" | "closed" | "error";
export class LiveCollection<T> {
  private readonly view = new VersionedSnapshotEpoch({ onRepair: () => this.transition("stale") });
  private readonly listeners = new Set<() => void>();
  private detach?: () => void;
  private epoch?: number;
  private status: CollectionState = "snapshotting";
  private current: readonly Omit<Row<T>, "position">[] = [];
  constructor(private readonly session: VoltsSession, private readonly sid: string, private readonly decode: (v: unknown) => T) {}
  state = () => this.status;
  snapshot = () => this.current;
  listen = (listener: () => void) => {
    this.listeners.add(listener);
    return () => { this.listeners.delete(listener); };
  };
  private transition(state: CollectionState) {
    this.status = state;
    if (state === "error" || state === "closed") this.current = [];
    for (const listener of this.listeners) queueMicrotask(listener);
  }
  async start(topic: string, where?: string) {
    const disconnect = this.session.onDisconnect(() => {
      if (this.status !== "closed" && this.status !== "error") this.transition("stale");
    });
    const detach = this.session.onData(msg => {
      if (msg.sid !== this.sid || this.status === "closed" || this.status === "error" || this.status === "stale") return;
      try {
        if (msg.op === "ACCEPTED") this.epoch = msg.epoch;
        if (msg.epoch !== this.epoch) return;
        if (msg.op === "END" || msg.op === "ERROR") { this.transition("error"); return; }
        this.view.apply(msg);
        if (msg.op === "SNAPSHOT_BEGIN") this.transition("snapshotting");
        if (!this.view.isComplete() || this.view.needsResync() || this.view.stats().pendingFrames) return;
        if (!["SNAPSHOT_END", "UPSERT", "REMOVE", "FETCH_KEY"].includes(msg.op)) return;
        this.current = [...this.view.rows.values()].map(r => ({
          key: id(r.key), version: u64(r.version), data: this.decode(object(r.data)),
        }));
        this.transition("live");
      } catch { this.transition("error"); }
    });
    this.detach = () => { detach(); disconnect(); };
    try { await this.session.subscribe(this.sid, topic, where); }
    catch (error) { this.detach(); this.transition("error"); throw error; }
  }
  async close() {
    this.detach?.();
    this.transition("closed");
    this.listeners.clear();
    if (this.epoch !== undefined) await this.session.unsubscribe(this.sid, this.epoch);
  }
}

export interface ChangeOptions {
  signal?: AbortSignal;
  after?: Position;
  where?: Expr;
  select?: string[];
  includeBefore: boolean;
  includeAfter: boolean;
}
export interface ChangeBatch<T> {
  readonly txnId?: string;
  readonly cut: Position;
  readonly changes: readonly ChangeImage<T>[];
}
export interface ChangeImage<T> {
  offset: UInt64;
  kind: "INSERT" | "UPDATE" | "DELETE" | "EXPIRE" | "FILTER_EXIT";
  reason?: "POLICY_EXIT";
  key: string;
  before?: CheckedRow<T> | null;
  after?: CheckedRow<T> | null;
}
export interface JoinOptions {
  kind: "left" | "inner";
  leftKey: string;
  rightTopic: string;
  rightKey: string;
  select: {source:"left" | "right"; path:string; as:string}[];
  filter?: Expr;
}
export interface EventWindowOptions {
  timeField: string;
  groupBy: string[];
  measures: AggregateOptions["measures"];
  window: {kind:"tumbling" | "sliding"; sizeMs:number; stepMs?:number; allowedLatenessMs:number};
}
export interface AggregateOptions {
  groupBy: string[];
  measures: { as: string; fn: "count" | "sum" | "avg" | "min" | "max"; field?: string; scale?: number }[];
  filter?: Expr;
  having?: Expr;
  params?: Params;
}
interface Ranked<T> { rank: number; row: Row<T> }
export interface QueryView<T> {
  readonly state: CollectionState;
  readonly rows: readonly Row<T>[];
  readonly cut?: Position;
  readonly sourceCut?: readonly Position[];
  readonly windowStatus?: Readonly<Record<string, unknown>>;
  readonly revision: number;
}

function natural(value: unknown, max: number) {
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0 || value > max) {
    throw new Error("Invalid query boundary");
  }
  return value;
}

/** Atomic query view. read() and listen() can be passed to useSyncExternalStore. */
export class QueryStore<T> {
  private published: QueryView<T> = { state: "snapshotting", rows: [], revision: 0 };
  private readonly listeners = new Set<() => void>();
  private sequence = 0n;
  private resetCut?: Position;
  private recoveryCut?: Position;
  private staging?: Map<string, Ranked<T>>;
  private editing = new Set<string>();
  private cut?: CheckedPosition;
  private revision = 0;
  private pending?: { resolve: () => void; reject: (err: Error) => void };
  private detach?: () => void;
  private epoch = 0;
  private batches?: ViewBatchReducer;

  constructor(private readonly client: Client, private readonly topic: string,
              private readonly sid: string, private readonly decode: (raw: unknown) => T) {}

  read = () => this.published;
  listen = (listener: () => void) => {
    this.listeners.add(listener);
    return () => { this.listeners.delete(listener); };
  };

  private commit(next: QueryView<T>) {
    this.published = Object.freeze(next);
    for (const listener of this.listeners) queueMicrotask(listener);
  }

  private end(state: "stale" | "error" | "closed") {
    this.detach?.();
    this.staging = undefined;
    this.batches = undefined;
    this.resetCut = undefined;
    this.editing.clear();
    this.pending?.reject(new Error(state));
    this.pending = undefined;
    this.commit({ state, rows: Object.freeze([]), revision: 0 });
  }

  async start(op: string, fields: Record<string, unknown>) {
    const detach = this.client.session.onData(msg => {
      if (msg.sid !== this.sid || this.published.state === "closed") return;
      try {
        if (msg.op === "ACCEPTED") {
          if (this.epoch) throw new Error("Reused subscription epoch");
          this.epoch = natural(msg.epoch, 4294967295);
          if (!this.epoch || msg.queryRevision !== 1) throw new Error("Invalid epoch");
          if (fields.checkpoint !== undefined) {
            if (object(msg.recovery).mode !== "snapshot" || !Array.isArray(msg.sourceCut)) throw new Error("Unsafe recovery");
            this.recoveryCut = position(this.topic, { cut:msg.sourceCut[0] });
          }
          return;
        }
        if (msg.epoch !== this.epoch) return;
        if (msg.op === "ERROR" || msg.op === "END") { this.end("error"); return; }
        if (msg.op === "ACK") return;
        this.consume(msg);
      } catch {
        this.end("stale");
        if (this.epoch) void this.client.session.unsubscribe(this.sid, this.epoch).catch(() => {});
      }
    });
    const disconnect = this.client.session.onDisconnect(() => this.end("stale"));
    this.detach = () => { detach(); disconnect(); };
    try {
      const cap = { SUBSCRIBE_QUERY:"dx_live_query_v1", SUBSCRIBE_AGGREGATE:"dx_aggregate_v1",
        SUBSCRIBE_JOIN:"dx_join_v1", SUBSCRIBE_WINDOW:"dx_window_v1" }[op];
      if (!cap) throw new Error("Unknown stream");
      const accepted = await this.client.request(cap, { ...fields, op, sid: this.sid, ...(op === "SUBSCRIBE_JOIN" ? {leftTopic:this.topic} : {topic:this.topic}) }, "ACCEPTED");
      if (!this.epoch || accepted.epoch !== this.epoch || accepted.sid !== this.sid) throw new Error("Invalid query");
      return this;
    } catch (error) {
      this.end("error");
      if (this.epoch) await this.client.session.unsubscribe(this.sid, this.epoch).catch(() => {});
      throw error;
    }
  }

  private consume(msg: WireMessage) {
    if (BigInt(u64(msg.dseq)) !== ++this.sequence) throw new Error("Delivery gap");
    const current = this.published;
    if (msg.op === "QUERY_RESET") {
      const next = natural(msg.newEpoch, 4294967295);
      const cut = position(this.topic, msg);
      if (!this.client.supports("dx_query_reset_v1") || !this.pending || this.staging || this.resetCut ||
          current.state !== "live" || msg.reason !== "DIFF_BUDGET" || next <= this.epoch ||
          msg.queryRevision !== current.revision + 1 || cut.generation !== current.cut?.generation ||
          BigInt(cut.offset) < BigInt(current.cut.offset)) throw new Error("Invalid query reset");
      this.epoch = next;
      this.sequence = 0n;
      this.resetCut = cut;
      return;
    }
    const snapshot = current.state === "snapshotting" || this.resetCut !== undefined;
    if (msg.op === "QUERY_DIFF_BATCH") {
      if (!this.client.supports("dx_view_batch_v1") || current.state !== "live" || this.staging || !current.cut) {
        throw new Error("Unexpected delivery");
      }
      if (!this.batches) {
        const base: ViewBatchBase = {
          sid: this.sid,
          epoch: this.epoch,
          dseq: String(this.sequence - 1n),
          queryRevision: current.revision,
          cut: current.cut,
          rows: current.rows.map((row) => ({ key: row.key, version: row.version, data: object(row.data) })),
        };
        this.batches = new ViewBatchReducer(base, true);
      }
      const outcome = this.batches.apply(msg as Record<string, unknown>);
      if (outcome === "staged") return;
      if (outcome !== "commit" || this.batches.state !== "live") throw new Error("Invalid view batch");
      const cut = position(this.topic, msg);
      const rows = this.batches.rows.map((row) => Object.freeze({
        key: row.key,
        version: row.version,
        data: this.decode(row.data),
        position: cut,
      }));
      this.commit({
        state: "live",
        rows: Object.freeze(rows),
        revision: current.revision,
        cut,
        sourceCut: current.sourceCut,
        windowStatus: current.windowStatus,
      });
      return;
    }
    if (msg.op === "SNAPSHOT_BEGIN" || msg.op === "QUERY_DIFF_BEGIN") {
      if (snapshot !== (msg.op === "SNAPSHOT_BEGIN") || this.staging) throw new Error("Overlapping boundaries");
      this.cut = position(this.topic, msg);
      this.revision = natural(msg.queryRevision, 4294967295);
      const required = this.resetCut ?? this.recoveryCut;
      if (required && (this.cut.generation !== required.generation || this.cut.offset !== required.offset)) throw new Error("Reset cut changed");
      if (snapshot ? this.revision !== current.revision + 1 : (
          msg.fromRevision !== current.revision || msg.toRevision !== this.revision ||
          this.revision < current.revision || this.revision > current.revision + 1 ||
          this.revision > current.revision && !this.pending ||
          this.cut.generation !== current.cut?.generation || BigInt(this.cut.offset) < BigInt(current.cut.offset))) {
        throw new Error("Unexpected revision");
      }
      this.staging = snapshot ? new Map() : new Map(current.rows.map((r, rank) => [r.key, { rank, row: r }]));
      this.editing.clear();
      return;
    }
    if (!this.staging || !this.cut || msg.queryRevision !== this.revision) throw new Error("No open boundary");
    const staged = this.staging;
    const cut = this.cut;
    const touch = (key: string) => {
      if (this.editing.has(key)) throw new Error("Repeated change");
      this.editing.add(key);
    };
    if (msg.op === "ROWS" && snapshot && Array.isArray(msg.rows)) {
      for (const raw of msg.rows) {
        const image = row(raw, cut, this.decode);
        touch(image.key);
        staged.set(image.key, { row: image, rank: staged.size });
      }
    } else if (msg.op === "UPSERT" && !snapshot) {
      const image = row(msg, cut, this.decode);
      touch(image.key);
      staged.set(image.key, { rank: natural(msg.rank, 4095), row: image });
    } else if (msg.op === "REMOVE" && !snapshot) {
      const key = id(msg.key);
      touch(key);
      if (!staged.delete(key)) throw new Error("Unseen removal");
    } else if (msg.op === (snapshot ? "SNAPSHOT_END" : "QUERY_DIFF_END")) {
      const end = position(this.topic, msg);
      if (end.generation !== cut.generation || end.offset !== cut.offset || msg.count !== staged.size ||
          (!snapshot && msg.revision !== this.revision)) throw new Error("Incomplete diff");
      if (msg.moves !== undefined) {
        if (snapshot || !this.client.supports("dx_rank_updates_v1") || !Array.isArray(msg.moves) ||
            msg.moves.length > staged.size) throw new Error("Unexpected rank moves");
        for (const item of msg.moves) {
          if (!Array.isArray(item) || item.length !== 2) throw new Error("Malformed rank move");
          const key = id(item[0]);
          touch(key);
          const entry = staged.get(key);
          if (!entry) throw new Error("Missing ranked key");
          staged.set(key, { ...entry,rank:natural(item[1],staged.size-1) });
        }
      }
      const existing = new Map(current.rows.map(row => [row.key, row]));
      const rows = [...staged.values()].sort((a,b) => a.rank-b.rank).map(({ rank, row }, i) => {
        if (rank !== i) throw new Error("Invalid row rank");
        if (existing.get(row.key) === row) return row;
        return Object.freeze({ ...row, position: cut });
      });
      this.staging = undefined;
      let sourceCut: readonly Position[] | undefined;
      if (msg.sourceCut !== undefined) {
        if (!Array.isArray(msg.sourceCut) || !msg.sourceCut.length) throw new Error("Invalid source cut");
        sourceCut = Object.freeze(msg.sourceCut.map((v, i) => {
          const next = position(id(object(v).topic), { cut:v });
          const prior = current.sourceCut?.[i];
          if (i === 0 && (next.topic !== cut.topic || next.generation !== cut.generation || next.offset !== cut.offset) ||
              prior && (next.topic !== prior.topic || next.generation !== prior.generation ||
                BigInt(next.offset) < BigInt(prior.offset))) throw new Error("Source cut changed");
          return Object.freeze(next);
        }));
      }
      if (current.sourceCut && current.sourceCut.length !== sourceCut?.length) throw new Error("Missing cut");
      const windowStatus = msg.windowStatus === undefined ? undefined : Object.freeze(object(msg.windowStatus));
      this.resetCut = undefined;
      this.recoveryCut = undefined;
      this.batches = undefined;
      this.commit({ state: "live", rows: Object.freeze(rows), revision: this.revision, cut, sourceCut, windowStatus });
      if (this.revision > current.revision) {
        this.pending?.resolve();
        this.pending = undefined;
      }
    } else { throw new Error("Unexpected delivery"); }
    if (staged.size > 4096) throw new Error("View budget exceeded");
  }

  private async edit(viewport: boolean, body: object) {
    if (this.pending || this.published.state !== "live") throw new Error("View busy");
    const expectedRevision = this.published.revision;
    const command = viewport ? { op: "MODIFY_VIEWPORT", subId: this.sid } :
      { op: "MODIFY_QUERY", sid: this.sid, epoch: this.epoch };
    const barrier = new Promise<void>((resolve, reject) => { this.pending = { resolve, reject }; });
    const timer = setTimeout(() => {
      if (this.pending) {
        this.end("stale");
        if (this.epoch) void this.client.session.unsubscribe(this.sid,this.epoch).catch(()=>{});
      }
    }, 10_000);
    try {
      const reply = this.client.request(viewport ? "dx_viewport_v1" : "dx_live_query_v1",
        { ...command, ...body, expectedRevision }, "ACK");
      const [ack] = await Promise.all([reply, barrier]);
      if (ack.revision !== expectedRevision + 1) throw new Error("Revision mismatch");
    } finally { clearTimeout(timer); this.pending = undefined; }
  }
  replace(plan: Plan, params: Params = {}) { return this.edit(false, { plan, params }); }
  move(offset: number, limit: number, plan?: Plan, params?: Params) {
    return this.edit(true, { offset, limit, plan, params });
  }
  async close() {
    if (this.published.state === "closed") return;
    this.end("closed");
    this.listeners.clear();
    if (this.epoch) await this.client.session.unsubscribe(this.sid, this.epoch);
  }
}

function subscribePlan<T>(client: Client, topic: string, op: string, options: Record<string, unknown>, decode: (doc: unknown) => T) {
  return new QueryStore(client, topic, requestId(), decode).start(op, options);
}

/** A slow consumer fails visibly and must resume from its last applied position. */
async function* changeBatches<T>(topic: Topic<T>, options: ChangeOptions, atomic: boolean): AsyncGenerator<ChangeBatch<T>> {
  const { signal, ...fields } = options;
  signal?.throwIfAborted();
  const sid = requestId();
  const { client, decode, name } = topic;
  const capable = client.supports("dx_txn_v1");
  if (atomic && !capable) throw new WriteError("not-admitted","UNSUPPORTED_CAPABILITY");
  const pending: {batch: ChangeBatch<T>; charge:number}[] = [];
  const encoder = new TextEncoder();
  let retainedBytes = 0;
  let inProgress = 0;
  let cleanup: Promise<unknown> | undefined;
  const release = () => {
    if (epoch && !cleanup) cleanup = client.session.unsubscribe(sid, epoch).catch(() => {});
    return cleanup;
  };
  let stage: { id:string; first:bigint; last:bigint; rows:ChangeImage<T>[]; generation:string } | undefined;
  let delivered = options.after;
  let scheduled = 0;
  const queue = (batch: ChangeBatch<T>) => {
    if (delivered && (delivered.generation !== batch.cut.generation ||
        BigInt(batch.cut.offset) <= BigInt(delivered.offset))) throw new Error("Non-monotone change");
    delivered = batch.cut;
    scheduled += Math.max(1,batch.changes.length);
    if (scheduled > 256) throw new Error("Change buffer full");
    pending.push({batch, charge:inProgress});
    inProgress = 0;
    notify?.();
  };
  let epoch = 0, sequence = 0n, failure: Error | undefined, notify: (() => void) | undefined;
  const fail = (e: Error) => {
    if (failure) return;
    failure = e;
    retainedBytes = inProgress = 0;
    scheduled = 0;
    pending.length = 0;
    stage = undefined;
    void release();
    notify?.();
  };
  const abort = () => fail(new DOMException("Canceled", "AbortError"));
  signal?.addEventListener("abort", abort, { once: true });
  const disconnect = client.session.onDisconnect(() => fail(new Error("Disconnected")));
  const detach = client.session.onData(msg => {
    if (msg.sid !== sid || failure) return;
    try {
      if (msg.op === "ACCEPTED") { epoch = natural(msg.epoch, 4294967295); return; }
      if (msg.op === "END" || msg.op === "ERROR") throw new VoltsError(msg);
      if (msg.epoch !== epoch) return;
      if (!epoch || BigInt(u64(msg.dseq)) !== ++sequence) throw new Error("Change gap");
      const charge = encoder.encode(JSON.stringify(msg)).byteLength;
      retainedBytes += charge;
      inProgress += charge;
      if (pending.length >= 256 || retainedBytes > 2_097_152) throw new Error("Change buffer full");
      if (msg.op === "TXN_BEGIN") {
        const first = BigInt(u64(msg.firstOffset)), last = BigInt(u64(msg.lastOffset));
        if (!capable || stage || first < 1n || last < first || last - first >= 64n ||
            (delivered && first <= BigInt(delivered.offset))) throw new Error("Invalid transaction begin");
        stage = {id:id(msg.txnId), first, last, rows:[], generation:""};
        return;
      }
      if (msg.op === "TXN_END") {
        const cut = position(name,msg);
        if (!stage || msg.txnId !== stage.id || BigInt(cut.offset) !== stage.last ||
            (stage.generation && stage.generation !== cut.generation)) throw new Error("Invalid transaction end");
        queue({txnId:stage.id,cut,changes:stage.rows});
        stage = undefined;
        return;
      }
      if (msg.op !== "CHANGE") throw new Error("Unknown change frame");
      const offset = u64(msg.offset);
      const cut: CheckedPosition = { topic: name, generation: id(msg.generation), offset, partition: "0" };
      if (msg.topic !== name || !["INSERT", "UPDATE", "FILTER_EXIT", "DELETE", "EXPIRE"].includes(String(msg.kind))) {
        throw new Error("Invalid change");
      }
      const image = (v: unknown) => v === null ? null : row(v, cut, decode);
      const imageRow = { key: id(msg.key), offset, kind: msg.kind as ChangeImage<T>["kind"],
        reason: msg.reason === "POLICY_EXIT" ? "POLICY_EXIT" as const : undefined,
        before: options.includeBefore ? image(msg.before) : undefined,
        after: options.includeAfter ? image(msg.after) : undefined };
      if (stage) {
        const previous = stage.rows.at(-1);
        if (BigInt(offset) < stage.first || BigInt(offset) > stage.last ||
            (previous && BigInt(previous.offset) >= BigInt(offset)) ||
            (stage.generation && stage.generation !== cut.generation)) throw new Error("Invalid transaction member");
        stage.generation = cut.generation;
        stage.rows.push(imageRow);
      } else {
        queue({cut,changes:[imageRow]});
      }
    } catch (e) { fail(e as Error); }
  });
  try {
    await client.request("dx_changefeed_v1", { ...fields, op: "SUBSCRIBE_CHANGES", sid, topic: name }, "ACCEPTED");
    while (!failure) {
      if (pending.length === 0) {
        await new Promise<void>(resolve => { notify = resolve; });
        continue;
      }
      const {batch, charge} = pending.shift()!;
      retainedBytes -= charge;
      scheduled -= Math.max(1,batch.changes.length);
      yield batch;
    }
    throw failure;
  } finally {
    signal?.removeEventListener("abort", abort);
    detach();
    disconnect();
    await release();
  }
}

export interface CallOptions {
  deadlineMs: number;
  correlationId?: string;
  idempotencyKey?: string;
  signal?: AbortSignal;
}

export type RequestHandler = (payload: Readonly<Record<string, unknown>>, context: {
  signal: AbortSignal; correlationId: string; idempotencyKey?: string;
}) => Promise<object>;

async function callService<R>(client: Client, service: string, correlationId: string, payload: object,
    options: CallOptions, decode: (doc: unknown) => R): Promise<R> {
  const { signal, deadlineMs, idempotencyKey } = options;
  signal?.throwIfAborted();
  if (!natural(deadlineMs,10_000)) throw new RangeError("Positive deadline required");
  const rid = requestId();
  if (!client.supports("dx_rpc_v1")) throw new VoltsError({op:"ERROR",code:"UNSUPPORTED_CAPABILITY"});
  return new Promise<R>((resolve, reject) => {
    let accepted = false;
    let done = false;
    const detach = client.session.onData(msg => {
      if (msg.rid !== rid || done) return;
      try {
        if (msg.op === "ERROR") throw new VoltsError(msg);
        if (msg.correlationId !== correlationId) throw new Error("Correlation mismatch");
        if (msg.op === "REQUEST_ACCEPTED" && !accepted) { accepted = true; return; }
        if (!accepted || msg.op !== "RESPONSE" || ("result" in msg) === ("serviceError" in msg)) {
          throw new Error("Malformed response");
        }
        if ("serviceError" in msg) throw new VoltsError({ ...msg, code: id(object(msg.serviceError).code) });
        const result = decode(object(msg.result));
        finish();
        resolve(result);
      } catch (e) { fail(e); }
    });
    const disconnect = client.session.onDisconnect(() => fail(new Error("Request outcome unknown")));
    const abort = () => {
      if (done) return;
      void client.request("dx_rpc_v1", { op:"CANCEL_REQUEST", correlationId }, "ACK").catch(() => {});
      fail(signal?.reason ?? new Error("Request deadline expired"));
    };
    const timer = setTimeout(abort, deadlineMs);
    const finish = () => {
      done = true;
      clearTimeout(timer);
      detach();
      disconnect();
      signal?.removeEventListener("abort", abort);
    };
    const fail = (reason: unknown) => { if (!done) { finish(); reject(reason); } };
    signal?.addEventListener("abort", abort, { once:true });
    // Session.send resolves on the intermediate acceptance. Keep the observer until terminal.
    void client.session.send({op:"REQUEST",rid,service,correlationId,payload,deadlineMs,idempotencyKey})
      .catch(fail);
  });
}

async function serve(client: Client, service: string, handler: RequestHandler, maxInFlight: number) {
  const sid = requestId();
  const active = new Map<string,AbortController>();
  let epoch = 0, stopped = false;
  const close = () => {
    if (stopped) return;
    stopped = true;
    detach();
    disconnect();
    for (const controller of active.values()) controller.abort();
    active.clear();
  };
  const detach = client.session.onData(msg => {
    if (msg.sid !== sid || stopped) return;
    if (msg.op === "ACCEPTED") { epoch = natural(msg.epoch,4294967295); return; }
    if (msg.op === "END" || msg.op === "ERROR") { close(); return; }
    if (msg.epoch !== epoch || !epoch) return;
    try {
      const token = id(msg.handlerToken);
      if (msg.op === "REQUEST_CANCELED") { active.get(token)?.abort(); return; }
      if (msg.op !== "REQUEST_DELIVERY" || msg.service !== service || active.has(token)) throw new Error("Bad delivery");
      const controller = new AbortController();
      const correlationId = id(msg.correlationId);
      const idempotencyKey = msg.idempotencyKey == null ? undefined : id(msg.idempotencyKey);
      const deadlineMs = natural(msg.deadlineMs,10_000);
      const payload = object(msg.payload);
      const request = {op:"RESPOND", handlerToken:token, correlationId};
      if (active.size >= maxInFlight) {
        void client.request("dx_rpc_v1",{...request,error:{code:"BUSY",message:"Worker busy"}},"ACK").catch(()=>{});
        return;
      }
      active.set(token, controller);
      const timer = setTimeout(() => controller.abort(), deadlineMs);
      const respond = (fields: object) => {
        if (stopped || controller.signal.aborted) return;
        return client.request("dx_rpc_v1", { ...request, ...fields }, "ACK");
      };
      void Promise.resolve().then(() => handler(payload, { signal: controller.signal, correlationId, idempotencyKey }))
        .then(result => respond({result}), () => respond({error:{code:"HANDLER_FAILED",message:"Handler failed"}}))
        .catch(() => controller.abort())
        .finally(() => { clearTimeout(timer); active.delete(token); });
    } catch { close(); void client.session.unsubscribe(sid,epoch).catch(()=>{}); }
  });
  const disconnect = client.session.onDisconnect(close);
  try {
    const reply = await client.request("dx_rpc_v1", { op:"SUBSCRIBE_REQUESTS", sid, service, maxInFlight }, "ACCEPTED");
    if (!epoch || reply.sid !== sid || reply.epoch !== epoch || reply.maxInFlight !== maxInFlight) throw new Error("Invalid credit");
  } catch (e) { close(); throw e; }
  return { async close() {
    if (stopped) return;
    close();
    await client.session.unsubscribe(sid,epoch);
  } };
}
