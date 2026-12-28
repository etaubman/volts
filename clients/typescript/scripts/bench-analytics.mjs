#!/usr/bin/env node
/**
 * Paired C18 analytics benchmark: repeated per-symbol scans vs one-pass aggregation.
 * DOM and formatting excluded; prints JSON for PR evidence.
 */
import { performance } from "node:perf_hooks";
import { allWindowStats, windowStats } from "../dist/analytics.js";

const EVENT_COUNT = 5_000;
const SYMBOL_COUNTS = [1, 50, 500, 5_000];
const WINDOW_SECS = 3600;
const WARMUP = 3;
const ITERS = 8;

function buildEvents(distinctSymbols) {
  const events = [];
  for (let i = 0; i < EVENT_COUNT; i++) {
    const symbol = `S${i % distinctSymbols}`;
    events.push({
      sourceSeq: BigInt(i + 1),
      symbol,
      eventType: "TRADE",
      relSecs: -((i % 120) + 1),
      price: BigInt(10_000 + (i % 50)),
      quantity: BigInt((i % 7) + 1),
    });
  }
  return events;
}

function timeMs(fn) {
  const t0 = performance.now();
  fn();
  return performance.now() - t0;
}

function median(samples) {
  const sorted = [...samples].sort((a, b) => a - b);
  return sorted[Math.floor(sorted.length / 2)];
}

const rows = [];
for (const symbols of SYMBOL_COUNTS) {
  const events = buildEvents(symbols);
  const symbolList = [...new Set(events.map((e) => e.symbol))];

  for (let i = 0; i < WARMUP; i++) {
    for (const sym of symbolList) {
      windowStats(events, sym, WINDOW_SECS);
    }
    allWindowStats(events, WINDOW_SECS);
  }

  const repeatedSamples = [];
  const onePassSamples = [];
  for (let i = 0; i < ITERS; i++) {
    repeatedSamples.push(
      timeMs(() => {
        for (const sym of symbolList) {
          windowStats(events, sym, WINDOW_SECS);
        }
      }),
    );
    onePassSamples.push(timeMs(() => allWindowStats(events, WINDOW_SECS)));
  }

  const repeatedMs = median(repeatedSamples);
  const onePassMs = median(onePassSamples);
  rows.push({
    symbols,
    events: EVENT_COUNT,
    repeatedMs: Number(repeatedMs.toFixed(2)),
    onePassMs: Number(onePassMs.toFixed(2)),
    speedup: Number((repeatedMs / onePassMs).toFixed(2)),
  });
}

console.log(JSON.stringify({ windowSecs: WINDOW_SECS, iters: ITERS, rows }, null, 2));