/** Compact inline SVG sparkline for dense table cells (theme via currentColor). */
export function inlineSparkSvg(samples: number[], width = 56, height = 18): string {
  if (samples.length < 2) {
    return `<svg class="inline-spark inline-spark--empty" width="${width}" height="${height}" aria-hidden="true"></svg>`;
  }
  const slice = samples.slice(-24);
  const max = Math.max(...slice, 1);
  const min = Math.min(...slice, 0);
  const span = max - min || 1;
  const pts = slice.map((v, i) => {
    const x = (i / Math.max(slice.length - 1, 1)) * (width - 2) + 1;
    const y = height - 2 - ((v - min) / span) * (height - 4);
    return `${x.toFixed(1)},${y.toFixed(1)}`;
  });
  return `<svg class="inline-spark" width="${width}" height="${height}" viewBox="0 0 ${width} ${height}" aria-hidden="true"><polyline fill="none" stroke="currentColor" stroke-width="1.25" points="${pts.join(" ")}"/></svg>`;
}

/** CSS-bar indicator; width driven by --bar-pct on .inline-bar-fill parent chain. */
export function inlineBarHtml(value: number, max: number, title?: string): string {
  const cap = Math.max(max, 1);
  const pct = Math.min(100, (value / cap) * 100);
  const tip = title ?? `${value}`;
  return `<span class="inline-bar" title="${escapeAttr(tip)}"><span class="inline-bar-fill" style="width:${pct.toFixed(1)}%"></span></span>`;
}

export type TopicStatusKind = "ok" | "warn" | "idle";

export function topicStatusKind(drops: number, msgps: number): TopicStatusKind {
  if (drops > 0) {
    return "warn";
  }
  if (msgps > 0) {
    return "ok";
  }
  return "idle";
}

export function statusDotHtml(kind: TopicStatusKind): string {
  return `<span class="status-dot status-dot--${kind}" aria-hidden="true"></span>`;
}

function escapeAttr(s: string): string {
  return s.replaceAll("&", "&amp;").replaceAll('"', "&quot;").replaceAll("<", "&lt;");
}