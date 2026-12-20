export type WireOp =
  | "HELLO"
  | "WELCOME"
  | "ERROR"
  | "PING"
  | "PONG"
  | "SUBSCRIBE"
  | "ACCEPTED"
  | "SNAPSHOT_BEGIN"
  | "ROWS"
  | "SNAPSHOT_END"
  | "UPSERT"
  | "REMOVE"
  | "PROGRESS"
  | "END";

export interface WireMessage {
  op: WireOp | string;
  rid?: string;
  sid?: string;
  epoch?: number;
  dseq?: string;
  code?: string;
  retryable?: boolean;
  version?: number;
  sessionId?: string;
  generation?: string;
  limits?: Record<string, number>;
  rows?: WireRow[];
  [key: string]: unknown;
}

export interface WireRow {
  key: string;
  version: string;
  data: Record<string, string>;
}

export const SUBPROTOCOL = "flux.json.v1";