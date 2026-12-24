/** Draw a polyline sparkline on a canvas using CSS theme tokens. */
export function drawSparkline(
  canvas: HTMLCanvasElement,
  samples: number[],
  strokeVar = "--spark-stroke",
): void {
  const ctx = canvas.getContext("2d");
  if (!ctx || samples.length < 2) {
    if (ctx) {
      ctx.clearRect(0, 0, canvas.width, canvas.height);
    }
    return;
  }
  const dpr = window.devicePixelRatio || 1;
  const w = canvas.clientWidth || 200;
  const h = canvas.clientHeight || 36;
  if (canvas.width !== w * dpr || canvas.height !== h * dpr) {
    canvas.width = w * dpr;
    canvas.height = h * dpr;
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  }
  const style = getComputedStyle(canvas);
  const stroke =
    style.getPropertyValue(strokeVar).trim() ||
    (strokeVar === "--warn"
      ? style.getPropertyValue("--warn-stroke").trim()
      : style.getPropertyValue("--accent").trim()) ||
    "#22d3ee";
  const fill = style.getPropertyValue("--spark-fill").trim() || "rgba(34,211,238,0.08)";
  const grid = style.getPropertyValue("--border").trim() || "#1e293b";

  ctx.clearRect(0, 0, w, h);
  ctx.strokeStyle = grid;
  ctx.lineWidth = 1;
  ctx.beginPath();
  ctx.moveTo(0, h - 0.5);
  ctx.lineTo(w, h - 0.5);
  ctx.stroke();

  const slice = samples.slice(-80);
  const max = Math.max(...slice, 1);
  const min = Math.min(...slice, 0);
  const span = max - min || 1;

  ctx.beginPath();
  for (let i = 0; i < slice.length; i++) {
    const x = (i / Math.max(slice.length - 1, 1)) * (w - 2) + 1;
    const y = h - 2 - ((slice[i]! - min) / span) * (h - 6);
    if (i === 0) {
      ctx.moveTo(x, y);
    } else {
      ctx.lineTo(x, y);
    }
  }
  ctx.lineTo(w - 1, h - 1);
  ctx.lineTo(1, h - 1);
  ctx.closePath();
  ctx.fillStyle = fill;
  ctx.fill();

  ctx.beginPath();
  for (let i = 0; i < slice.length; i++) {
    const x = (i / Math.max(slice.length - 1, 1)) * (w - 2) + 1;
    const y = h - 2 - ((slice[i]! - min) / span) * (h - 6);
    if (i === 0) {
      ctx.moveTo(x, y);
    } else {
      ctx.lineTo(x, y);
    }
  }
  ctx.strokeStyle = stroke;
  ctx.lineWidth = 1.5;
  ctx.stroke();
}