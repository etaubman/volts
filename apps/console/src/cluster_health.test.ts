import { describe, expect, it } from "vitest";
import {
  clusterTopologyFromInputs,
  renderClusterTopologyHtml,
} from "./cluster_health.js";

describe("cluster health view model", () => {
  it("maps disabled cluster to standalone mode", () => {
    const vm = clusterTopologyFromInputs({
      clusterRaw: { cluster: "disabled" },
      wsUrl: "ws://127.0.0.1:9000/v1/ws",
      metrics: { committed: 100, transmitted: 95 },
      monitor: null,
      uptimeSec: 125,
    });
    expect(vm.mode).toBe("standalone");
    expect(vm.delta).toBe(5);
    expect(vm.uptimeLabel).toMatch(/2m/);
    expect(vm.health).toBe("unknown");
  });

  it("marks degraded when admin/metrics paths fail", () => {
    const vm = clusterTopologyFromInputs({
      clusterRaw: { cluster: "disabled" },
      wsUrl: "ws://127.0.0.1:19855/v1/ws",
      metrics: null,
      monitor: null,
      uptimeSec: 12,
      paths: {
        ws: "connected",
        admin: false,
        metrics: false,
        lastAdminOkAt: null,
        lastMetricsOkAt: null,
      },
    });
    expect(vm.health).toBe("degraded");
    expect(vm.healthDetail).toContain("admin unreachable");
  });

  it("renders HTML without raw JSON and escapes endpoint", () => {
    const vm = clusterTopologyFromInputs({
      clusterRaw: { cluster: "disabled" },
      wsUrl: 'ws://host/"test"',
      metrics: null,
      monitor: null,
    });
    const html = renderClusterTopologyHtml(vm);
    expect(html).toContain("Standalone");
    expect(html).not.toContain('{"cluster"');
    expect(html).toContain("&quot;test&quot;");
    expect(html).not.toContain('<script');
  });
});