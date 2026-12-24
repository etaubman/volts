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

/** Durability levels reported in publisher acknowledgements. */
export type ReceiptAchieved = "RECEIVED" | "APPLIED" | "WRITTEN" | "DURABLE";

/**
 * Shared envelope for commands, replies and subscription events. Narrow by op
 * before reading optional fields. Preserve string offsets or convert to bigint
 * so large commit positions retain full precision.
 */
export interface WireMessage {
  op: WireOp | string;
  rid?: string;
  /** Durability actually reached by the acknowledged write. */
  achieved?: ReceiptAchieved | string;
  /** Legacy receipt label. Use achieved when deciding whether a write is durable. */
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