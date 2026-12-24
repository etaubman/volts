import { AuthoritativeStore } from "@volts/client";

// One reducer per worker. It tracks epochs per subscription and counts
// distinct offset-bearing deliveries across sessions. Its revision is local
// to this worker and cannot serve as a broker offset or a resume bookmark.
const store = new AuthoritativeStore();

self.onmessage = (ev: MessageEvent) => {
  const msg = ev.data as { type: string; payload?: unknown };
  if (msg.type === "wire" && msg.payload) {
    store.ingest(msg.payload as Parameters<AuthoritativeStore["ingest"]>[0]);
    const stats = store.getStats();
    // Return the counters without transferring the keyed store. Decimal
    // strings preserve the SDK's bigint precision in the status display.
    self.postMessage({
      type: "stats",
      revision: stats.committedRevision.toString(),
      applied: stats.sdkApplied.toString(),
      duplicates: stats.duplicateFrames,
    });
  }
  // This message echoes a caller-supplied snapshot. Broker snapshot frames
  // take the wire path above and participate in normal epoch handling.
  if (msg.type === "snapshot" && typeof msg.payload === "object") {
    self.postMessage({ type: "snapshot", payload: msg.payload });
  }
};