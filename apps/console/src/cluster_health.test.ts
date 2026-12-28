import { describe, expect, it } from "vitest";
import {
  clusterTopologyFromInputs,
  parseClusterLeader,
  renderClusterTopologyHtml,
} from "./cluster_health.js";

const healthyPaths = {
  ws: "connected" as const,
  admin: true,
  metrics: true,
  lastAdminOkAt: Date.now(),
  lastMetricsOkAt: Date.now(),
};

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
    expect(html).not.toContain("<script");
  });

  it("parses leader node_id and ws_bind explicitly (never [object Object])", () => {
    const parsed = parseClusterLeader({
      leader: { node_id: "node-1", ws_bind: "10.0.0.1:9000" },
    });
    expect(parsed.leader).toBe("node-1");
    expect(parsed.leaderWsBind).toBe("10.0.0.1:9000");

    const vm = clusterTopologyFromInputs({
      clusterRaw: { leader: { node_id: "node-1", ws_bind: "10.0.0.1:9000" } },
      wsUrl: "ws://127.0.0.1:9000/v1/ws",
      metrics: null,
      monitor: null,
      paths: healthyPaths,
    });
    expect(vm.mode).toBe("clustered");
    expect(vm.leader).toBe("node-1");
    expect(vm.leaderWsBind).toBe("10.0.0.1:9000");
    expect(vm.health).toBe("ok");
    const html = renderClusterTopologyHtml(vm);
    expect(html).toContain("node-1");
    expect(html).toContain("10.0.0.1:9000");
    expect(html).not.toContain("[object Object]");
  });

  it("supports camelCase leader fields", () => {
    const parsed = parseClusterLeader({
      leader: { nodeId: "2", wsBind: "127.0.0.1:1" },
    });
    expect(parsed.leader).toBe("2");
    expect(parsed.leaderWsBind).toBe("127.0.0.1:1");
  });

  it("reports degraded when clustered with healthy paths but no leader", () => {
    const vmNull = clusterTopologyFromInputs({
      clusterRaw: { nodeId: "follower-a", leader: null },
      wsUrl: "ws://127.0.0.1:9000/v1/ws",
      metrics: null,
      monitor: null,
      paths: healthyPaths,
    });
    expect(vmNull.health).toBe("degraded");
    expect(vmNull.healthDetail).toContain("no cluster leader");

    const vmEmpty = clusterTopologyFromInputs({
      clusterRaw: { leader: { node_id: "", ws_bind: "10.0.0.1:9000" } },
      wsUrl: "ws://127.0.0.1:9000/v1/ws",
      metrics: null,
      monitor: null,
      paths: healthyPaths,
    });
    expect(vmEmpty.health).toBe("degraded");
    expect(vmEmpty.healthDetail).toContain("no cluster leader");
    expect(vmEmpty.health).not.toBe("ok");
  });

  it("reports degraded when cluster poll failed but live paths are healthy", () => {
    const vm = clusterTopologyFromInputs({
      clusterRaw: { leader: { node_id: "node-1", ws_bind: "10.0.0.1:9000" } },
      wsUrl: "ws://127.0.0.1:9000/v1/ws",
      metrics: null,
      monitor: null,
      paths: healthyPaths,
      clusterPollOk: false,
    });
    expect(vm.health).toBe("degraded");
    expect(vm.healthDetail).toContain("cluster poll failed");
    expect(vm.health).not.toBe("ok");
  });

  it("keeps standalone healthy when paths are ok (negative control)", () => {
    const vm = clusterTopologyFromInputs({
      clusterRaw: { cluster: "disabled" },
      wsUrl: "ws://127.0.0.1:9000/v1/ws",
      metrics: null,
      monitor: null,
      paths: healthyPaths,
      clusterPollOk: false,
    });
    expect(vm.mode).toBe("standalone");
    expect(vm.health).toBe("ok");
    expect(vm.healthDetail).toContain("HEALTH OK");
  });
});