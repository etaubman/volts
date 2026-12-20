import { AuthoritativeStore } from "@volts/client";

const store = new AuthoritativeStore();

self.onmessage = (ev: MessageEvent) => {
  const msg = ev.data as { type: string; payload?: unknown };
  if (msg.type === "wire" && msg.payload) {
    store.ingest(msg.payload as Parameters<AuthoritativeStore["ingest"]>[0]);
    const stats = store.getStats();
    self.postMessage({
      type: "stats",
      revision: stats.committedRevision.toString(),
      applied: stats.sdkApplied.toString(),
      duplicates: stats.duplicateFrames,
    });
  }
  if (msg.type === "snapshot" && typeof msg.payload === "object") {
    self.postMessage({ type: "snapshot", payload: msg.payload });
  }
};