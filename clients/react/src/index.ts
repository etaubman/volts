import { createContext, createElement, useContext, useEffect, useMemo, useRef, useState,
  useSyncExternalStore, type ReactNode } from "react";
import { type VoltsSession, type WireMessage, Query, viewportController, type AggregateOptions, type Client, type ChangeImage, type Position, type QueryStore,
  type QueryView, type Topic, type VisibleRange, type WriteOptions } from "@volts/client";

/**
 * Attach a frame observer to a caller-owned JSON session for the lifetime
 * of the mounted component. Keep the callback short. Use a stable callback
 * to avoid resubscribing on each render. Replies also reach the observer.
 */
export function useVoltsFrames(session: VoltsSession, observe: (frame: WireMessage) => void) {
  useEffect(() => session.onData(observe), [session, observe]);
  return useMemo(() => ({
    send: (command: Record<string, unknown>) => session.send(command),
  }), [session]);
}

interface Scope {
  client: Client;
  views: Map<string, WeakRef<SharedView<unknown>>>;
  users: number;
}

const Context = createContext<Scope | null>(null);

export function VoltsProvider({ client, disposeOnUnmount = false, children }:
    {client: Client; disposeOnUnmount?: boolean; children: ReactNode}) {
  const scope = useMemo(() => ({client, views: new Map(), users: 0}), [client]);
  useEffect(() => {
    scope.users++;
    return () => {
      scope.users--;
      queueMicrotask(() => {
        if (!scope.users && disposeOnUnmount) client.close();
      });
    };
  }, [scope, disposeOnUnmount]);
  return createElement(Context.Provider, {value:scope}, children);
}

function useScope() {
  const scope = useContext(Context);
  if (!scope) throw new Error("Missing VoltsProvider");
  return scope;
}

function useOwner(client: Client) {
  const scope = useScope();
  if (scope.client !== client) throw new Error("Topic belongs to another session");
  return scope;
}

export function useVoltsConnection() {
  const {client} = useScope();
  const session = client.session;
  const listen = useMemo(() => (notify: () => void) => session.onDisconnect(notify), [session]);
  const connected = useSyncExternalStore(listen, () => session.connected, () => false);
  return { connected, generation: session.generation, supports: (name: string) => client.supports(name) };
}

const empty: QueryView<never> = Object.freeze({state: "snapshotting", rows: Object.freeze([]), revision: 0});
let decoderId = 0;
const ids = new WeakMap<object, number>();
function identity(value: object) {
  if (!ids.has(value)) ids.set(value, ++decoderId);
  return ids.get(value);
}

function canonical(input: unknown) {
  return JSON.stringify(input, (_, value) =>
    value && typeof value === "object" && !Array.isArray(value)
      ? Object.fromEntries(Object.keys(value).sort().map(key => [key, value[key]])) : value);
}

type RenderDelay = 0 | 16 | 250;
export interface ViewOptions { enabled?: boolean; renderMs?: RenderDelay }

class SharedView<T> {
  private view: QueryView<T> = empty;
  private listeners = new Set<() => void>();
  private detach?: () => void;
  private timer?: ReturnType<typeof setTimeout>;
  private cycle = 0;
  private opening = false;
  private controller?: ReturnType<typeof viewportController<T>>;
  private desired?: VisibleRange;
  store?: QueryStore<T>;
  error?: unknown;

  constructor(private open: () => Promise<QueryStore<T>>, private delay: RenderDelay) {}
  read = () => this.view;
  listen = (notify: () => void) => {
    this.listeners.add(notify);
    if (!this.opening && !this.store) this.start();
    return () => {
      this.listeners.delete(notify);
      queueMicrotask(() => { if (!this.listeners.size) this.stop(); });
    };
  };

  private publish(next: QueryView<T>) {
    clearTimeout(this.timer);
    this.timer = undefined;
    if (this.view === next) return;
    this.view = next;
    for (const notify of this.listeners) notify();
  }

  private sync = () => {
    if (!this.store) return;
    const next = this.store.read();
    if (this.desired && next.state === "live") {
      this.controller ??= viewportController(this.store, this.fail);
      this.controller.move(this.desired);
      this.desired = undefined;
    }
    if (!this.delay || next.state !== "live" || this.view.state !== "live") this.publish(next);
    else this.timer ??= setTimeout(() => {
      if (this.store) this.publish(this.store.read());
    }, this.delay);
  };

  move = (range: VisibleRange) => {
    this.desired = range;
    this.sync();
  };

  private fail = (reason: unknown) => {
    this.stop();
    this.error = reason;
    this.publish({ ...empty, state: "error" });
  };

  private start() {
    const cycle = ++this.cycle;
    this.error = undefined;
    this.opening = true;
    this.publish(empty);
    void this.open().then(store => {
      if (cycle !== this.cycle || !this.listeners.size) {
        void store.close().catch(() => {});
        return;
      }
      this.opening = false;
      this.store = store;
      this.detach = store.listen(this.sync);
      this.sync();
    }).catch(error => {
      if (cycle === this.cycle) this.fail(error);
    });
  }

  refresh = () => { this.stop(); if (this.listeners.size) this.start(); };
  close = () => {
    this.stop();
    this.publish({...empty, state:"closed"});
  };

  private stop() {
    ++this.cycle;
    this.opening = false;
    clearTimeout(this.timer);
    this.timer = undefined;
    this.controller?.close();
    this.controller = undefined;
    this.detach?.();
    this.detach = undefined;
    void this.store?.close().catch(() => {});
    this.store = undefined;
    this.view = empty;
  }
}

function useView<T>(scope: Scope, key: string, open: () => Promise<QueryStore<T>>,
    options: ViewOptions, shared = true) {
  const delay = options.renderMs ?? 0;
  const enabled = options.enabled ?? true;
  const cacheKey = canonical([key,delay,enabled]);
  // Rendering only allocates a descriptor. Subscription begins after commit.
  const resource = useMemo(() => {
    if (shared && enabled) {
      const prior = scope.views.get(cacheKey)?.deref();
      if (prior) return prior as SharedView<T>;
    }
    const entry = new SharedView(open,delay);
    if (shared && enabled) {
      if (scope.views.size > 128) {
        for (const [name, ref] of scope.views) if (!ref.deref()) scope.views.delete(name);
      }
      scope.views.set(cacheKey, new WeakRef(entry as SharedView<unknown>));
    }
    return entry;
  }, [scope, cacheKey, shared]);
  const snapshot = useSyncExternalStore(enabled ? resource.listen : idle, resource.read, () => empty);
  return { data: snapshot.rows, status: enabled ? snapshot.state : "disabled", stale: snapshot.state !== "live",
    error: resource.error, cut: snapshot.cut, sourceCut:snapshot.sourceCut, windowStatus:snapshot.windowStatus, revision: snapshot.revision, refresh: resource.refresh,
    close: resource.close, move: resource.move };
}

function idle() { return () => {}; }
function descriptor<T>(query: Query<T>) {
  const {topic,plan,params} = query.describePlan();
  return { topic, plan, params, key: canonical([topic.name, identity(topic.decode), plan, params]) };
}

export function useVoltsQuery<T>(query: Query<T>, options: ViewOptions = {}) {
  const {topic,key} = descriptor(query);
  const result = useView(useOwner(topic.client),key, () => query.watch(),options);
  const { move, ...view } = result;
  return view;
}

export function useVoltsAggregate<T>(topic: Topic<T>, aggregate: AggregateOptions, options: ViewOptions = {}) {
  const {move, ...view} = useView(useOwner(topic.client),canonical(["aggregate",topic.name,aggregate]),
    () => topic.aggregate(aggregate), options);
  return view;
}

export function useVoltsViewport<T>(query: Query<T>, range: VisibleRange & ViewOptions) {
  const {topic,key,plan,params} = descriptor(query);
  const result = useView(useOwner(topic.client),key,
    () => new Query(topic, { ...plan, limit: 1 }, params).watch(),range,false);
  useEffect(() => {
    if (range.enabled !== false) result.move(range);
  }, [result.move,range.enabled,range.offset,range.limit,range.overscan]);
  return result;
}

export function useVoltsRecord<T>(topic: Topic<T>, key: string, options: ViewOptions = {}) {
  useOwner(topic.client);
  const [revision, refresh] = useState(0);
  const enabled = options.enabled ?? true;
  const token = canonical([identity(topic.client),identity(topic.decode),topic.name,key,revision,enabled]);
  type Image = Awaited<ReturnType<typeof topic.get>>;
  const [record, update] = useState<{ token: string; value?: Image; error?: unknown }>();
  useEffect(() => {
    if (!enabled) return;
    const pending = new AbortController();
    async function read() {
      const signal = pending.signal;
      try {
        const first = await topic.get(key,{signal});
        if (signal.aborted) return;
        update({token,value:first});
        for await (const image of topic.changes({after:first.cut,includeBefore:false,includeAfter:true,signal})) {
          if (signal.aborted) return;
          if (image.key !== key) continue;
          const cut = { ...first.cut, offset:image.offset };
          update({token,value:{cut,row:image.after ?? null}});
        }
      } catch (error) {
        if (!signal.aborted) update({token,error});
      }
    }
    const detach = topic.client.session.onDisconnect(() => {
      pending.abort();
      update({token,error:new Error("Disconnected")});
    });
    void read();
    return () => { detach(); pending.abort(); };
  },[token]);
  const current = record?.token === token ? record : undefined;
  const status = !enabled ? "disabled" : current?.error ? "error" : current?.value ? "ready" : "loading";
  return {data:current?.value?.row ?? null, status, cut:current?.value?.cut, stale:status !== "ready",
    error:current?.error, refresh:() => refresh(n => n+1)};
}

export function useVoltsMutation<T>(topic: Topic<T>) {
  useOwner(topic.client);
  type Receipt = Awaited<ReturnType<typeof topic.put>>;
  const [result,set] = useState<{ pending:boolean; error?:unknown; lastOutcome?:Receipt }>({pending:false});
  const generation = useRef(0);
  const token = canonical([identity(topic.client), topic.name]);
  useEffect(() => {
    set({pending:false});
    return () => { generation.current++; };
  },[token]);
  const reset = () => { generation.current++; set({pending:false}); };
  async function mutate(key:string, data:Partial<T>, options?:WriteOptions) {
    const turn = ++generation.current;
    set({pending:true});
    try {
      const lastOutcome = await topic.put(key,data,options);
      if (turn === generation.current) set({pending:false,lastOutcome});
      return lastOutcome;
    } catch (error) {
      if (turn === generation.current) set({pending:false,error});
      throw error;
    }
  }
  return {...result,mutate,reset};
}

/** Pull only while playing. Pause tears down the feed and resumes after the last applied image. */
export function useVoltsReplay<T>(topic: Topic<T>, start: {after: Position; paused?: boolean}) {
  useOwner(topic.client);
  const origin = canonical([identity(topic.client),identity(topic.decode),topic.name,start.after]);
  const [cursor,setCursor] = useState<{origin:string; position:Position; paused:boolean; epoch:number;
    image?:ChangeImage<T>; error?:unknown}>(() => ({
      origin, position:start.after, paused:start.paused ?? true, epoch:0
    }));
  const current = cursor.origin === origin ? cursor :
    {origin,position:start.after,paused:start.paused ?? true,epoch:0};
  const turn = useRef(0);
  const [step,setStep] = useState(0);
  const desired = useRef(0);
  useEffect(() => {
    if (current.paused && !desired.current) return;
    const pending = new AbortController();
    const cycle = ++turn.current;
    async function follow() {
      let previous = current.position;
      try {
        for await (const image of topic.changes({
          after:previous,includeBefore:true,includeAfter:true,signal:pending.signal
        })) {
          if (pending.signal.aborted || turn.current !== cycle) return;
          if (BigInt(image.offset) <= BigInt(previous.offset)) throw new Error("Replay did not advance");
          previous = {...previous,offset:image.offset};
          if (desired.current) --desired.current;
          setCursor({origin,position:previous,image,paused:current.paused,epoch:current.epoch});
          if (current.paused && !desired.current) return;
        }
      } catch (error) {
        if (pending.signal.aborted || turn.current !== cycle) return;
        desired.current = 0;
        setCursor({origin,position:previous,paused:true,epoch:current.epoch,error});
      }
    }
    void follow();
    return () => { pending.abort(); };
  },[origin,current.epoch,current.paused,step]);
  function reset(position: Position, paused: boolean) {
    if (position.topic !== topic.name || position.partition !== "0" ||
        !/^(0|[1-9][0-9]{0,19})$/.test(position.offset) || BigInt(position.offset) > 18446744073709551615n) {
      throw new Error("Wrong replay position");
    }
    ++turn.current;
    desired.current = 0;
    setCursor({origin,position,paused,epoch:current.epoch+1});
  }
  return {
    data:current.image, error:current.error, position:current.position,
    status:current.error ? "error" : current.paused ? "paused" : "playing",
    play: () => reset(current.position,false),
    pause: () => reset(current.position,true),
    seek: (position:Position) => reset(position,true),
    next: () => {
      if (!current.paused || desired.current) throw new Error("Pause or await the current step");
      desired.current = 1;
      setStep(n => n+1);
    },
  };
}
