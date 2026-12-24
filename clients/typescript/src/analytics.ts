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

type SymbolAccumulator = {
  seen: Set<string>;
  volume: bigint;
  high?: bigint;
  low?: bigint;
  num: bigint;
  den: bigint;
};

function finishAccumulator(acc: SymbolAccumulator): WindowStats {
  let vwapMilli: bigint | undefined;
  if (acc.den > 0n) {
    vwapMilli = (acc.num * 10_000n) / acc.den;
  }
  return { volume: acc.volume, high: acc.high, low: acc.low, vwapMilli };
}

function tradeEligible(ev: TradeEvent, windowSecs: number): boolean {
  return (
    ev.eventType === "TRADE" &&
    ev.relSecs > -windowSecs &&
    ev.relSecs <= 0 &&
    ev.quantity > 0n
  );
}

/**
 * Aggregate every symbol in one pass over `events`. Map iteration order matches
 * the first time each symbol appears in the retained trade list.
 */
export function allWindowStats(
  events: readonly TradeEvent[],
  windowSecs: number,
): Map<string, WindowStats> {
  const accumulators = new Map<string, SymbolAccumulator>();
  for (const ev of events) {
    if (!tradeEligible(ev, windowSecs)) {
      continue;
    }
    const key = ev.sourceSeq.toString();
    let acc = accumulators.get(ev.symbol);
    if (!acc) {
      acc = { seen: new Set(), volume: 0n, num: 0n, den: 0n };
      accumulators.set(ev.symbol, acc);
    }
    if (acc.seen.has(key)) {
      continue;
    }
    acc.seen.add(key);
    acc.volume += ev.quantity;
    acc.high = acc.high === undefined ? ev.price : ev.price > acc.high ? ev.price : acc.high;
    acc.low = acc.low === undefined ? ev.price : ev.price < acc.low ? ev.price : acc.low;
    acc.num += ev.price * ev.quantity;
    acc.den += ev.quantity;
  }
  const out = new Map<string, WindowStats>();
  for (const [symbol, acc] of accumulators) {
    out.set(symbol, finishAccumulator(acc));
  }
  return out;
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
  const all = allWindowStats(events, windowSecs);
  return (
    all.get(symbol) ?? {
      volume: 0n,
      high: undefined,
      low: undefined,
      vwapMilli: undefined,
    }
  );
}