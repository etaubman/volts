import type { WireMessage } from "./types.js";

/** Check the JSON envelope. Callers validate operation-specific fields and documents. */
export function parseFrame(line: string): WireMessage {
  const value = JSON.parse(line) as WireMessage;
  if (typeof value?.op !== "string" || !value.op) {
    throw new Error("INVALID_FRAME: missing op");
  }
  return value;
}

/** Decode bigint-safe numeric strings on the wire. */
export function asBigInt(field: string | undefined): bigint | undefined {
  if (field === undefined) {
    return undefined;
  }
  return BigInt(field);
}