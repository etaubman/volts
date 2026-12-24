/** Independent `flux.bin.v1` frame decoder (40-byte big-endian header). */

export const HEADER_LEN = 40;
export const MAJOR_VERSION = 1;

export type DecodeResult =
  | { kind: "complete"; header: FrameHeader; payload: Uint8Array; consumed: number }
  | { kind: "need"; bytes: number }
  | { kind: "error"; code: string };

export interface FrameHeader {
  totalLen: number;
  major: number;
  command: number;
  flags: number;
  topicHandle: number;
  subHandle: number;
  sourceOffset: bigint;
  ingestNs: bigint;
  correlation: bigint;
}

function readU32(be: DataView, offset: number): number {
  return be.getUint32(offset, false);
}

function readU64(be: DataView, offset: number): bigint {
  return be.getBigUint64(offset, false);
}

/**
 * Decode the first frame from a possibly larger receive buffer. On success,
 * advance by consumed bytes. A need result reports the additional bytes
 * required for the current header or body. Keep the partial input for retry.
 */
export function decodeBinaryFrame(buffer: Uint8Array): DecodeResult {
  if (buffer.length < HEADER_LEN) {
    return { kind: "need", bytes: HEADER_LEN - buffer.length };
  }
  const view = new DataView(buffer.buffer, buffer.byteOffset, buffer.byteLength);
  const totalLen = readU32(view, 0);
  if (totalLen < HEADER_LEN) {
    return { kind: "error", code: "INVALID_LENGTH" };
  }
  if (buffer.length < totalLen) {
    return { kind: "need", bytes: totalLen - buffer.length };
  }
  const major = buffer[4];
  if (major !== MAJOR_VERSION) {
    return { kind: "error", code: "UNSUPPORTED_VERSION" };
  }
  const header: FrameHeader = {
    totalLen,
    major,
    command: buffer[5],
    flags: view.getUint16(6, false),
    topicHandle: readU32(view, 8),
    subHandle: readU32(view, 12),
    sourceOffset: readU64(view, 16),
    ingestNs: readU64(view, 24),
    correlation: readU64(view, 32),
  };
  let pos = HEADER_LEN;
  if (pos + 4 > totalLen) {
    return { kind: "error", code: "TOO_SHORT" };
  }
  const extTotal = readU32(view, pos);
  pos += 4;
  // Limit extensions to this frame even when the buffer contains the next one.
  if (pos + extTotal > totalLen) {
    return { kind: "error", code: "INVALID_LENGTH" };
  }
  pos += extTotal;
  const payload = buffer.slice(pos, totalLen);
  return { kind: "complete", header, payload, consumed: totalLen };
}

export function decodeGoldenWelcomePayload(payload: Uint8Array): Record<string, unknown> {
  const text = new TextDecoder().decode(payload);
  return JSON.parse(text) as Record<string, unknown>;
}