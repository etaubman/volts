/** Oldest sample first. Throughput counts browser frames per tick. Latencies use microseconds. */
export type ChartSeries = {
  throughput: number[];
  latencyP50: number[];
  latencyP99: number[];
};

export type ChartHover = {
  index: number;
  throughput: number;
  p50: number;
  p99: number;
} | null;

export function chartStats(samples: number[]): { current: number; avg: number; max: number } {
  if (!samples.length) {
    return { current: 0, avg: 0, max: 0 };
  }
  const slice = samples.slice(-80);
  const current = slice[slice.length - 1] ?? 0;
  const max = Math.max(...slice, 0);
  const avg = slice.reduce((a, b) => a + b, 0) / slice.length;
  return { current, avg, max };
}

/**
 * Map a pointer coordinate to an index in the visible window. Both the
 * pointer and plot insets use CSS pixels, even on a high-density canvas.
 * Keep the insets in sync with drawMetricsChart.
 */
export function pickHoverIndex(
  clientX: number,
  rect: DOMRect,
  sampleCount: number,
): number | null {
  if (sampleCount < 2 || rect.width <= 0) {
    return null;
  }
  const pad = 36;
  const plotW = rect.width - pad - 8;
  const x = clientX - rect.left - pad;
  if (plotW <= 0 || x < 0 || x > plotW) {
    return null;
  }
  const idx = Math.round((x / plotW) * (sampleCount - 1));
  return Math.max(0, Math.min(sampleCount - 1, idx));
}

/**
 * Look up an index in the shared tail of all three histories. A browser
 * sample and a broker poll can arrive independently, so align by recency.
 * The returned index addresses the full throughput history.
 */
export function hoverAt(series: ChartSeries, index: number): ChartHover {
  if (index < 0) {
    return null;
  }
  const tp = series.throughput;
  const len = Math.min(tp.length, series.latencyP50.length, series.latencyP99.length);
  if (index >= len) {
    return null;
  }
  const base = tp.length - len;
  const i = base + index;
  return {
    index: i,
    throughput: tp[i] ?? 0,
    p50: series.latencyP50[series.latencyP50.length - len + index] ?? 0,
    p99: series.latencyP99[series.latencyP99.length - len + index] ?? 0,
  };
}

export function drawMetricsChart(
  canvas: HTMLCanvasElement,
  series: ChartSeries,
  hover: ChartHover,
): void {
  const ctx = canvas.getContext("2d");
  if (!ctx) {
    return;
  }
  const dpr = window.devicePixelRatio || 1;
  const w = canvas.clientWidth || 400;
  const h = canvas.clientHeight || 120;
  if (canvas.width !== w * dpr || canvas.height !== h * dpr) {
    canvas.width = w * dpr;
    canvas.height = h * dpr;
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  }

  const style = getComputedStyle(canvas);
  const accent = style.getPropertyValue("--accent").trim() || "#22d3ee";
  const warn = style.getPropertyValue("--warn").trim() || "#f59e0b";
  const grid = style.getPropertyValue("--border").trim() || "#1e293b";
  const muted = style.getPropertyValue("--muted").trim() || "#94a3b8";
  const fill = style.getPropertyValue("--spark-fill").trim() || "rgba(34,211,238,0.08)";

  const padL = 36;
  const padR = 8;
  const padT = 8;
  const padB = 18;
  const plotW = w - padL - padR;
  const plotH = h - padT - padB;

  ctx.clearRect(0, 0, w, h);

  const tp = series.throughput.slice(-80);
  const p50 = series.latencyP50.slice(-80);
  const p99 = series.latencyP99.slice(-80);
  const n = Math.min(tp.length, p50.length, p99.length);
  if (n < 2) {
    ctx.fillStyle = muted;
    ctx.font = "11px system-ui";
    ctx.fillText("awaiting samples…", padL, padT + 12);
    return;
  }

  // Each axis uses the same visible sample range. Scale the two latency
  // percentiles together so their vertical separation remains meaningful.
  const maxTp = Math.max(...tp.slice(-n), 1);
  const maxLat = Math.max(...p99.slice(-n), ...p50.slice(-n), 1);

  ctx.strokeStyle = grid;
  ctx.lineWidth = 1;
  ctx.font = "9px ui-monospace";
  ctx.fillStyle = muted;
  for (let g = 0; g <= 3; g++) {
    const y = padT + (plotH * g) / 3;
    ctx.beginPath();
    ctx.moveTo(padL, y);
    ctx.lineTo(w - padR, y);
    ctx.stroke();
    const tpVal = maxTp * (1 - g / 3);
    ctx.fillText(`${tpVal.toFixed(0)}`, 2, y + 3);
    const latVal = maxLat * (1 - g / 3);
    ctx.textAlign = "right";
    ctx.fillText(`${(latVal / 1000).toFixed(1)}ms`, w - 2, y + 3);
    ctx.textAlign = "left";
  }

  const xAt = (i: number) => padL + (i / Math.max(n - 1, 1)) * plotW;
  const yTp = (v: number) => padT + plotH - (v / maxTp) * plotH;
  const yLat = (v: number) => padT + plotH - (v / maxLat) * plotH;

  ctx.beginPath();
  for (let i = 0; i < n; i++) {
    const x = xAt(i);
    const y = yTp(tp[tp.length - n + i]!);
    if (i === 0) {
      ctx.moveTo(x, y);
    } else {
      ctx.lineTo(x, y);
    }
  }
  ctx.lineTo(xAt(n - 1), padT + plotH);
  ctx.lineTo(xAt(0), padT + plotH);
  ctx.closePath();
  ctx.fillStyle = fill;
  ctx.fill();

  ctx.beginPath();
  for (let i = 0; i < n; i++) {
    const x = xAt(i);
    const y = yTp(tp[tp.length - n + i]!);
    if (i === 0) {
      ctx.moveTo(x, y);
    } else {
      ctx.lineTo(x, y);
    }
  }
  ctx.strokeStyle = accent;
  ctx.lineWidth = 1.5;
  ctx.stroke();

  ctx.beginPath();
  for (let i = 0; i < n; i++) {
    const x = xAt(i);
    const y = yLat(p50[p50.length - n + i]!);
    if (i === 0) {
      ctx.moveTo(x, y);
    } else {
      ctx.lineTo(x, y);
    }
  }
  ctx.strokeStyle = warn;
  ctx.globalAlpha = 0.55;
  ctx.lineWidth = 1;
  ctx.setLineDash([3, 2]);
  ctx.stroke();
  ctx.setLineDash([]);
  ctx.globalAlpha = 1;

  ctx.beginPath();
  for (let i = 0; i < n; i++) {
    const x = xAt(i);
    const y = yLat(p99[p99.length - n + i]!);
    if (i === 0) {
      ctx.moveTo(x, y);
    } else {
      ctx.lineTo(x, y);
    }
  }
  ctx.strokeStyle = warn;
  ctx.lineWidth = 1.25;
  ctx.stroke();

  const first = series.throughput.length - n;
  if (hover && hover.index >= first && hover.index < first + n) {
    const rel = hover.index - first;
    const hx = xAt(rel);
    ctx.strokeStyle = muted;
    ctx.lineWidth = 1;
    ctx.setLineDash([2, 2]);
    ctx.beginPath();
    ctx.moveTo(hx, padT);
    ctx.lineTo(hx, padT + plotH);
    ctx.stroke();
    ctx.setLineDash([]);
  }
}

export function chartCalloutsHtml(
  tpStats: { current: number; avg: number; max: number },
  latStats: { current: number; avg: number; max: number },
): string {
  const fmtLat = (us: number) => (us >= 1000 ? `${(us / 1000).toFixed(2)} ms` : `${Math.round(us)} µs`);
  return `
<div class="chart-callout"><span class="muted">Throughput</span> <strong>${tpStats.current.toFixed(0)}</strong> msg/s · avg ${tpStats.avg.toFixed(0)} · max ${tpStats.max.toFixed(0)}</div>
<div class="chart-callout"><span class="muted">p99</span> <strong>${fmtLat(latStats.current)}</strong> · avg ${fmtLat(latStats.avg)} · max ${fmtLat(latStats.max)}</div>`;
}