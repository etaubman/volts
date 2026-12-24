export type WireOp =
  | "HELLO"
  | "WELCOME"
  | "ERROR"
  | "PING"
  | "PONG"
  | "PUBLISH"
  | "ACK"
  | "SUBSCRIBE"
  | "UNSUBSCRIBE"
  | "ACCEPTED"
  | "SNAPSHOT_BEGIN"
  | "ROWS"
  | "SNAPSHOT_END"
  | "UPSERT"
  | "REMOVE"
  | "PROGRESS"
  | "END";

/** Achieved durability on publisher `ACK` frames (`RECEIVED` … `DURABLE`). */
export type ReceiptAchieved = "RECEIVED" | "APPLIED" | "WRITTEN" | "DURABLE";

export interface WireMessage {
  op: WireOp | string;
  rid?: string;
  /** Achieved durability on `ACK` (W13-08). */
  achieved?: ReceiptAchieved | string;
  level?: ReceiptAchieved | string;
  sid?: string;
  epoch?: number;
  dseq?: string;
  code?: string;
  retryable?: boolean;
  version?: number | string;
  sessionId?: string;
  generation?: string;
  limits?: Record<string, number>;
  rows?: WireRow[];
  offset?: string;
  through?: Record<string, string>;
  key?: string;
  data?: Record<string, string>;
  [key: string]: unknown;
}

export interface WireRow {
  key: string;
  version: string;
  data: Record<string, string>;
}

export const SUBPROTOCOL = "flux.json.v1";