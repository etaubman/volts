import type { VoltsSession } from "@volts/client";

/** Access the underlying WebSocket for lifecycle hooks (console-only). */
export function onSessionClose(session: VoltsSession, handler: () => void): void {
  const ws = (session as unknown as { ws: WebSocket }).ws;
  ws.addEventListener("close", handler);
}