import { DeliveryWaitIndex, type DeliveryMatch } from "./delivery_waits.js";
import { parseFrame } from "./parse.js";
import type { WireMessage } from "./types.js";
import { SUBPROTOCOL } from "./types.js";

export type { DeliveryMatch };

export interface HelloOptions {
  rid: string;
  client: string;
  capabilities?: string[];
  token?: string;
}

export interface SessionOptions {
  url: string;
  hello: HelloOptions;
  /** Deadline for each connection, request or delivery wait. Defaults to 10 seconds. */
  timeoutMs?: number;
}

type Match = (msg: WireMessage) => boolean;
type Handler = (msg: WireMessage) => void;
interface Waiter {
  resolve: Handler;
  reject: (error: Error) => void;
}

/** An unexpected command reply. The original frame includes the broker's error code. */
export class VoltsError extends Error {
  constructor(readonly frame: WireMessage) {
    super(`Unexpected reply: ${frame.code ?? frame.op}`);
  }
}

/**
 * One JSON WebSocket connection. Create a fresh instance when reconnecting.
 *
 * Request IDs route replies independently of the delivery observers. Register
 * a wait or handler before sending the triggering command. A live change can
 * arrive before the matching publish acknowledgement.
 */
export class VoltsSession {
  private ws?: WebSocket;
  private nextId = 0;
  private readonly pending = new Map<string, Waiter>();
  private readonly deliveries = new Map<Match, Waiter>();
  private readonly structured = new DeliveryWaitIndex();
  private readonly handlers = new Set<Handler>();
  private readonly timeoutMs: number;

  constructor(private readonly options: SessionOptions) {
    this.timeoutMs = options.timeoutMs ?? 10_000;
  }

  /** Negotiate version 1 and return WELCOME with the session limits. */
  async open(): Promise<WireMessage> {
    if (this.ws) throw new Error("Create a new VoltsSession for each connection");
    const { url, hello } = this.options;
    const ws = new WebSocket(url, SUBPROTOCOL);
    this.ws = ws;
    ws.addEventListener("message", (event) => {
      let frame: WireMessage;
      try {
        frame = parseFrame(String(event.data));
      } catch (error) {
        this.fail(new Error("Invalid Volts frame", { cause: error }));
        ws.close();
        return;
      }
      // These routes deliberately overlap. A frame can settle a command,
      // satisfy multiple waits and still be visible to every observer.
      if (frame.rid) this.pending.get(frame.rid)?.resolve(frame);
      this.structured.dispatch(frame);
      for (const [matches, waiter] of this.deliveries) {
        try {
          if (matches(frame)) waiter.resolve(frame);
        } catch (error) {
          waiter.reject(error as Error);
        }
      }
      for (const handler of this.handlers) handler(frame);
    });
    ws.addEventListener("error", () => this.fail(new Error("WebSocket error")));
    ws.addEventListener("close", () => this.fail(new Error("WebSocket closed")));

    try {
      const welcome = await this.request({
        ...hello, op: "HELLO", versions: [1],
        capabilities: hello.capabilities ?? ["snapshot", "progress"],
      }, true);
      if (welcome.op !== "WELCOME" || welcome.version !== 1) {
        throw new VoltsError(welcome);
      }
      return welcome;
    } catch (error) {
      this.close();
      throw error;
    }
  }

  /**
   * Publish a complete document. The ACK carries the offset and achieved
   * durability. A timeout leaves the outcome uncertain. Reconcile before retrying.
   */
  publish(topic: string, key: string, data: Record<string, unknown>): Promise<WireMessage> {
    return this.command({ op: "PUBLISH", topic, key, data }, "ACK");
  }

  /**
   * Return ACCEPTED for a snapshot and live subscription. Keep its epoch to
   * unsubscribe. Route all ROWS batches by sid and wait for SNAPSHOT_END
   * before reading the complete view.
   */
  subscribe(sid: string, topic: string, where?: string): Promise<WireMessage> {
    return this.command({ op: "SUBSCRIBE", sid, topic, where, mode: "snapshot_live" }, "ACCEPTED");
  }

  /** Stop this subscription generation. Observers also see its END frame. */
  unsubscribe(sid: string, epoch: number): Promise<WireMessage> {
    return this.command({ op: "UNSUBSCRIBE", sid, epoch }, "ACK");
  }

  private async command(command: Record<string, unknown>, expected: string): Promise<WireMessage> {
    const reply = await this.send({ ...command, rid: `sdk-${++this.nextId}` });
    if (reply.op !== expected) throw new VoltsError(reply);
    return reply;
  }

  /**
   * Resolve with the first correlated reply, including a broker ERROR.
   * Use a distinct string rid. Without one, the call resolves immediately
   * with UNKNOWN once the socket accepts the outgoing frame.
   */
  send(payload: Record<string, unknown>): Promise<WireMessage> {
    return this.request(payload, false);
  }

  private async request(payload: Record<string, unknown>, opening: boolean): Promise<WireMessage> {
    const ws = this.ws;
    if (!ws || (!opening && ws.readyState !== WebSocket.OPEN)) {
      throw new Error("WebSocket is not open");
    }
    const rid = String(payload.rid ?? "");
    const text = JSON.stringify(payload);
    if (!rid) {
      if (opening) throw new Error("HELLO requires a request ID");
      ws.send(text);
      return { op: "UNKNOWN" };
    }
    if (this.pending.has(rid)) throw new Error(`Duplicate pending request ID: ${rid}`);
    return this.wait(this.pending, rid, `No reply for ${rid}`, (waiter) => {
      const submit = () => {
        try {
          ws.send(text);
        } catch (error) {
          waiter.reject(error as Error);
        }
      };
      if (opening) ws.addEventListener("open", submit, { once: true });
      else submit();
    });
  }

  /** Wait for a future frame. Register the wait before issuing the triggering command. */
  waitFor(matches: Match): Promise<WireMessage> {
    if (this.ws?.readyState !== WebSocket.OPEN) {
      return Promise.reject(new Error("WebSocket is not open"));
    }
    // Give repeated uses of the same predicate independent timers.
    return this.wait(this.deliveries, (msg) => matches(msg), "Timed out waiting for a delivery");
  }

  /**
   * Wait for the first delivery matching structured fields. Omitted fields match
   * any value. Prefer this over arbitrary predicates when many waits are active.
   */
  waitForDelivery(spec: DeliveryMatch): Promise<WireMessage> {
    if (this.ws?.readyState !== WebSocket.OPEN) {
      return Promise.reject(new Error("WebSocket is not open"));
    }
    return this.waitStructured(spec, "Timed out waiting for a delivery");
  }

  private waitStructured(spec: DeliveryMatch, timeout: string): Promise<WireMessage> {
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => waiter.reject(new Error(timeout)), this.timeoutMs);
      const cleanup = () => {
        clearTimeout(timer);
      };
      const waiter = {
        resolve: (msg: WireMessage) => { cleanup(); resolve(msg); },
        reject: (error: Error) => { cleanup(); reject(error); },
        cleanup,
      };
      this.structured.register(spec, waiter);
    });
  }

  private wait<Key>(
    registry: Map<Key, Waiter>,
    key: Key,
    timeout: string,
    start?: (waiter: Waiter) => void,
  ): Promise<WireMessage> {
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => waiter.reject(new Error(timeout)), this.timeoutMs);
      const cleanup = () => {
        clearTimeout(timer);
        registry.delete(key);
      };
      const waiter: Waiter = {
        resolve: (msg) => { cleanup(); resolve(msg); },
        reject: (error) => { cleanup(); reject(error); },
      };
      // Install the waiter before starting I/O. All completion paths share
      // cleanup so a timed-out request cannot retain its callback or timer.
      registry.set(key, waiter);
      start?.(waiter);
    });
  }

  /**
   * Observe all frames synchronously, including request replies. Keep handlers
   * brief and treat the shared frame as read-only. Call the returned function
   * to detach this observer.
   */
  onData(handler: Handler): () => void {
    this.handlers.add(handler);
    return () => this.handlers.delete(handler);
  }

  private fail(error: Error): void {
    for (const waiter of this.pending.values()) waiter.reject(error);
    this.structured.fail(error);
    for (const waiter of this.deliveries.values()) waiter.reject(error);
  }

  close(): void {
    this.fail(new Error("Session closed"));
    this.ws?.close();
  }
}
