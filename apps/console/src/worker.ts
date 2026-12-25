import { AuthoritativeStore, type WireMessage } from "@volts/client";

// One reducer per worker. It tracks epochs per subscription and counts
// distinct offset-bearing deliveries across sessions. Its revision is local
// to this worker and cannot serve as a broker offset or a resume bookmark.
let store = new AuthoritativeStore();

function publishStats(batchId: number): void {
  const stats = store.getStats();
  self.postMessage({
    type: "stats",
    batchId,
    revision: stats.committedRevision.toString(),
    applied: stats.sdkApplied.toString(),
    duplicates: stats.duplicateFrames,
  });
}

function ingestWire(payload: WireMessage): void {
  store.ingest(payload);
}

self.onmessage = (ev: MessageEvent) => {
  const msg = ev.data as {
    type: string;
    payload?: unknown;
    payloads?: WireMessage[];
    batchId?: number;
  };
  if (msg.type === "reset") {
    store = new AuthoritativeStore();
    if (typeof msg.batchId === "number") {
      publishStats(msg.batchId);
    }
    return;
  }
  if (msg.type === "wire_batch" && msg.payloads?.length) {
    const batchId = msg.batchId ?? 0;
    for (const frame of msg.payloads) {
      ingestWire(frame);
    }
    publishStats(batchId);
    return;
  }
  if (msg.type === "wire" && msg.payload) {
    ingestWire(msg.payload as WireMessage);
    publishStats(msg.batchId ?? 0);
    return;
  }
  if (msg.type === "snapshot" && typeof msg.payload === "object") {
    self.postMessage({ type: "snapshot", payload: msg.payload });
  }
};