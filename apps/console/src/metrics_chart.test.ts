import { drawSparkline } from "./sparkline.js";
import { expect, it, vi } from "vitest";
import { chartCalloutsHtml, chartStats, drawMetricsChart, hoverAt, pickHoverIndex } from "./metrics_chart.js";

const series = {
  throughput: [...Array(80).fill(5000), 10, 20],
  latencyP50: [20, 40],
  latencyP99: [9999, 1000, 2000],
};

it("computes statistics over the visible window and formats latency units", () => {
  expect(chartStats([])).toEqual({ current: 0, max: 0, avg: 0 });
  expect(chartStats([999, ...Array(80).fill(2)])).toEqual({ current: 2, avg: 2, max: 2 });
  const html = chartCalloutsHtml(chartStats([1, 3]), chartStats([1200, 400]));
  expect(html).toContain("400 µs");
  expect(html).toContain("1.20 ms");
});

it("handles tiny plots and maps pointer positions to the aligned series", () => {
  const rect = new DOMRect(10, 0, 144, 100);
  expect(pickHoverIndex(46, rect, 1)).toBeNull();
  expect(pickHoverIndex(46, new DOMRect(10, 0, 44, 100), 2)).toBeNull();
  expect(pickHoverIndex(45, rect, 3)).toBeNull();
  expect(pickHoverIndex(96, rect, 3)).toBe(1);
  expect(pickHoverIndex(146, rect, 3)).toBe(2);
  expect(pickHoverIndex(147, rect, 3)).toBeNull();
  expect(hoverAt(series, -1)).toBeNull();
  expect(hoverAt(series, 2)).toBeNull();
  expect(hoverAt(series, 1)).toEqual({ index: 81, throughput: 20, p50: 40, p99: 2000 });
});

it("draws the selected point inside the plot even after older samples scroll off", () => {
  const canvas = document.createElement("canvas");
  const ctx = {
    setTransform: vi.fn(), clearRect: vi.fn(), fillText: vi.fn(), beginPath: vi.fn(),
    moveTo: vi.fn(), lineTo: vi.fn(), closePath: vi.fn(), fill: vi.fn(),
    stroke: vi.fn(), setLineDash: vi.fn(),
  };
  vi.spyOn(canvas, "getContext").mockReturnValueOnce(null).mockReturnValue(ctx as unknown as CanvasRenderingContext2D);
  drawMetricsChart(canvas, series, null);
  expect(ctx.clearRect).not.toHaveBeenCalled();
  drawMetricsChart(canvas, { ...series, throughput: [] }, null);
  expect(ctx.fillText).toHaveBeenCalledWith("awaiting samples…", 36, 20);
  drawMetricsChart(canvas, series, hoverAt(series, 1));
  expect(ctx.moveTo).toHaveBeenLastCalledWith(392, 8);
  expect(ctx.lineTo).toHaveBeenLastCalledWith(392, 102);
  expect(ctx.fillText).toHaveBeenCalledWith("2.0ms", 398, 11);
  expect(ctx.fillText).toHaveBeenCalledWith("20", 2, 11);
  expect(ctx.setLineDash).toHaveBeenLastCalledWith([]);
});

it("clears empty sparklines and draws negative and positive values to the canvas bounds", () => {
  const canvas = document.createElement("canvas");
  const ctx = {
    clearRect: vi.fn(), setTransform: vi.fn(), beginPath: vi.fn(), moveTo: vi.fn(),
    lineTo: vi.fn(), stroke: vi.fn(), fill: vi.fn(), closePath: vi.fn(), strokeStyle: "",
  };
  vi.spyOn(canvas, "getContext").mockReturnValue(ctx as unknown as CanvasRenderingContext2D);
  drawSparkline(canvas, []);
  expect(ctx.clearRect).toHaveBeenCalledOnce();
  expect(ctx.stroke).not.toHaveBeenCalled();
  document.body.appendChild(canvas);
  canvas.style.setProperty("--warn-stroke", "orange");
  drawSparkline(canvas, [-2, 0, 2], "--warn");
  expect(ctx.moveTo).toHaveBeenLastCalledWith(1, 34);
  expect(ctx.lineTo).toHaveBeenLastCalledWith(199, 4);
  expect(ctx.strokeStyle).toBe("orange");
  expect(ctx.fill).toHaveBeenCalledOnce();
  drawSparkline(canvas, [0, 0]);
  expect(ctx.setTransform).toHaveBeenCalledOnce();
  expect(ctx.lineTo).toHaveBeenLastCalledWith(199, 34);
  canvas.remove();
});
