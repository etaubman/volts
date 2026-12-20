import { parseFrame } from "./parse.js";
import type { WireMessage } from "./types.js";
import { SUBPROTOCOL } from "./types.js";

export interface HelloOptions {
  rid: string;
  client: string;
  capabilities?: string[];
}

export interface SessionOptions {
  url: string;
  hello: HelloOptions;
}

export class VoltsSession {
  private ws: WebSocket;
  private pending = new Map<string, (msg: WireMessage) => void>();

  constructor(private readonly options: SessionOptions) {
    this.ws = new WebSocket(options.url, SUBPROTOCOL);
  }

  async open(): Promise<WireMessage> {
    await new Promise<void>((resolve, reject) => {
      this.ws.addEventListener("open", () => resolve(), { once: true });
      this.ws.addEventListener("error", () => reject(new Error("ws error")), {
        once: true,
      });
    });
    this.ws.addEventListener("message", (ev) => {
      const text = String(ev.data);
      const msg = parseFrame(text);
      if (msg.rid && this.pending.has(msg.rid)) {
        const cb = this.pending.get(msg.rid)!;
        this.pending.delete(msg.rid);
        cb(msg);
      }
    });
    return this.send({
      op: "HELLO",
      rid: this.options.hello.rid,
      versions: [1],
      client: this.options.hello.client,
      capabilities: this.options.hello.capabilities ?? ["snapshot", "progress"],
    });
  }

  send(payload: Record<string, unknown>): Promise<WireMessage> {
    return new Promise((resolve, reject) => {
      const rid = String(payload.rid ?? "");
      if (rid) {
        this.pending.set(rid, resolve);
      }
      this.ws.send(JSON.stringify(payload));
      if (!rid) {
        resolve({ op: "UNKNOWN" });
      }
      this.ws.addEventListener(
        "error",
        () => reject(new Error("ws send failed")),
        { once: true },
      );
    });
  }

  onData(handler: (msg: WireMessage) => void): void {
    this.ws.addEventListener("message", (ev) => {
      const msg = parseFrame(String(ev.data));
      if (!msg.rid || !this.pending.has(msg.rid)) {
        handler(msg);
      }
    });
  }

  close(): void {
    this.ws.close();
  }
}