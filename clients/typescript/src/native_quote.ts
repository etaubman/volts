/** Fixture-only quote conformance. Browser sessions continue to negotiate JSON. */
export interface FixedQuote {
  symbol: string;
  price: string;
  size: bigint;
  eventTime: bigint;
  status: "OPEN" | "FILLED" | "CANCELED" | "REJECTED";
}

function check(ok: boolean): asserts ok {
  if (!ok) throw new RangeError("Invalid VOLTS quote fixture");
}

function scaled(price: bigint, scale: number): string {
  check(price > -(10n ** 18n) && price < 10n ** 18n);
  const digits = (price < 0n ? -price : price).toString().padStart(scale + 1, "0");
  return (price < 0n ? "-" : "") + digits.slice(0, -scale) + "." + digits.slice(-scale);
}

function unpad(symbol: Uint8Array): Uint8Array {
  const end = symbol.indexOf(0);
  check(end === -1 || symbol.subarray(end).every(b => b === 0));
  return end === -1 ? symbol : symbol.subarray(0, end);
}

function ascii(symbol: Uint8Array): string {
  check(symbol.length > 0 && symbol.every(b => b >= 32 && b <= 126));
  return String.fromCharCode(...symbol);
}

function quote(symbol: Uint8Array, price: bigint, size: bigint, eventTime: bigint, code: number): FixedQuote {
  const labels = ["OPEN", "FILLED", "CANCELED", "REJECTED"] as const;
  check(code >= 1 && code <= labels.length);
  return { symbol: ascii(symbol), price: scaled(price, 4), size, eventTime, status: labels[code - 1] };
}

export function decodeSbeQuote(bytes: Uint8Array): FixedQuote {
  check(bytes.length === 49);
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  check(view.getUint16(0, true) === 41 && view.getUint16(2, true) === 1);
  check(view.getUint16(4, true) === 42 && view.getUint16(6, true) === 1);
  return quote(unpad(bytes.subarray(8, 24)), view.getBigInt64(24, true),
    view.getBigUint64(32, true), view.getBigInt64(40, true), bytes[48]);
}

/** Covers the canonical quote.proto subset, including field order and required tags. */
export function decodeProtobufQuote(bytes: Uint8Array): FixedQuote {
  check(bytes.length >= 32 && bytes[0] === 10 && bytes[1] <= 16);
  const pos = 2 + bytes[1];
  check(bytes.length === pos + 29 && bytes[pos] === 17 && bytes[pos + 9] === 25);
  check(bytes[pos + 18] === 33 && bytes[pos + 27] === 40);
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  return quote(bytes.subarray(2, pos), view.getBigInt64(pos + 1, true),
    view.getBigUint64(pos + 10, true), view.getBigInt64(pos + 19, true), bytes[pos + 28]);
}

/** Convert exact integers to decimal strings at the JSON boundary. */
export function quoteJson(value: FixedQuote) {
  return { ...value, size: value.size.toString(), eventTime: value.eventTime.toString() };
}


/** The supplied md.quotes SBE schema is a separate 32-byte block with six-place prices. */
export function decodeBidAskQuote(bytes: Uint8Array) {
  check(bytes.length === 40);
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  check(view.getUint16(0, true) === 32 && view.getUint16(2, true) === 1);
  check(view.getUint16(4, true) === 71 && view.getUint16(6, true) === 0);
  const eventTime = view.getBigInt64(32, true);
  check(eventTime !== -(1n << 63n));
  return {
    symbol: ascii(unpad(bytes.subarray(8, 16))),
    bid: scaled(view.getBigInt64(16, true), 6),
    ask: scaled(view.getBigInt64(24, true), 6),
    eventTime,
  };
}
