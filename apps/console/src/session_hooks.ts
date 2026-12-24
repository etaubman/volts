import type { VoltsSession } from "@volts/client";

/**
 * Keep the console's dependency on the SDK's internal socket in one place.
 * Register after open. A close can arrive after a replacement session takes
 * over, so the handler must check which session still owns the connection.
 */
export function onSessionClose(session: VoltsSession, handler: () => void): void {
  const ws = (session as unknown as { ws: WebSocket }).ws;
  ws.addEventListener("close", handler);
}