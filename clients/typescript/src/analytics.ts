export interface TradeEvent {
  sourceSeq: bigint;
  symbol: string;
  eventType: "TRADE" | "QUOTE";
  relSecs: number;
  price: bigint;
  quantity: bigint;
}

export interface WindowStats {
  volume: bigint;
  high?: bigint;
  low?: bigint;
  vwapMilli?: bigint;
}

/**
 * Aggregate positive trades for one symbol in the interval (-windowSecs, 0].
 * The first eligible trade per source sequence wins. The weighted price uses
 * integer division after multiplying by 10,000 and is absent for zero volume.
 */
export function windowStats(
  events: readonly TradeEvent[],
  symbol: string,
  windowSecs: number,
): WindowStats {
  const seen = new Set<string>();
  let volume = 0n;
  let high: bigint | undefined;
  let low: bigint | undefined;
  let num = 0n;
  let den = 0n;

  for (const ev of events) {
    if (ev.symbol !== symbol || ev.eventType !== "TRADE") {
      continue;
    }
    if (ev.relSecs <= -windowSecs || ev.relSecs > 0) {
      continue;
    }
    if (ev.quantity <= 0n) {
      continue;
    }
    const key = ev.sourceSeq.toString();
    if (seen.has(key)) {
      continue;
    }
    seen.add(key);
    volume += ev.quantity;
    high = high === undefined ? ev.price : (ev.price > high ? ev.price : high);
    low = low === undefined ? ev.price : (ev.price < low ? ev.price : low);
    num += ev.price * ev.quantity;
    den += ev.quantity;
  }

  let vwapMilli: bigint | undefined;
  if (den > 0n) {
    vwapMilli = (num * 10_000n) / den;
  }

  return { volume, high, low, vwapMilli };
}