import { defineConfig } from "vitest/config";

import { archive } from "../../scripts/starter.mjs";

const brokerAdmin = "http://127.0.0.1:9100";
const brokerWs = "ws://127.0.0.1:9000";

export default defineConfig({
  plugins: [{
    name: "local-starter-archives",
    resolveId(id) {
      if (id === "virtual:volts-starters") return "\0" + id;
    },
    load(id) {
      if (id !== "\0virtual:volts-starters") return;
      const projects = { python: archive("python"), typescript: archive("typescript") };
      return "export default " + JSON.stringify(projects);
    },
  }],
  worker: {
    format: "es",
  },
  server: {
    host: "127.0.0.1",
    port: 8080,
    proxy: {
      "/v1/ws": { target: brokerWs, ws: true, changeOrigin: true },
      "/admin": { target: brokerAdmin, changeOrigin: true },
      "/metrics": { target: brokerAdmin, changeOrigin: true },
      "/healthz": { target: brokerAdmin, changeOrigin: true },
      "/readyz": { target: brokerAdmin, changeOrigin: true },
      "/stats": { target: brokerAdmin, changeOrigin: true },
    },
  },
  preview: {
    host: "127.0.0.1",
    port: 8080,
  },
  test: {
    environment: "happy-dom",
    coverage: {
      provider: "v8",
      include: ["src/**/*.ts"],
      exclude: ["src/**/*.test.ts"],
      reporter: ["text", "json-summary", "html"],
      thresholds: { lines: 90, statements: 90, branches: 75, functions: 85 },
    },
  },
});