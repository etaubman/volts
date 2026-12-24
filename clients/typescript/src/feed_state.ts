export type FeedState =
  | "opening"
  | "snapshot"
  | "catching_up"
  | "live"
  | "stale"
  | "gap"
  | "denied"
  | "closed";

export interface LinkHealth {
  feedState: FeedState;
  lastHeartbeatMs: number;
  lastProgressMs: number;
  generation: string;
}

const FEED_STALE_MS = 3_500;
const LINK_SUSPECT_MS = 6_500;

/**
 * Evaluate elapsed time using a common millisecond clock. Missing progress
 * marks the feed stale. A missing heartbeat takes priority and signals a gap.
 * Recovery requires an explicit state transition from the caller.
 */
export function evaluateHealth(
  nowMs: number,
  health: LinkHealth,
): LinkHealth {
  let feedState = health.feedState;
  if (feedState === "closed" || feedState === "denied" || feedState === "gap") {
    return { ...health };
  }
  if (nowMs - health.lastProgressMs >= FEED_STALE_MS) {
    feedState = "stale";
  }
  if (nowMs - health.lastHeartbeatMs >= LINK_SUSPECT_MS) {
    feedState = "gap";
  }
  return { ...health, feedState };
}
