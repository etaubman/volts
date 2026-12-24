import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";

const dockerRoot = join(dirname(fileURLToPath(import.meta.url)), "..", "..", "docker");
const nginxConf = readFileSync(join(dockerRoot, "nginx.conf"), "utf8");

describe("volts console docker nginx proxy", () => {
  it("proxies websocket and admin paths to the Compose broker service", () => {
    expect(nginxConf).toContain("server broker:9000;");
    expect(nginxConf).toContain("server broker:9100;");
    expect(nginxConf).toContain("location /v1/ws");
    expect(nginxConf).toContain("proxy_pass http://volts_broker_ws");
    expect(nginxConf).toContain("location /admin");
    expect(nginxConf).toContain("proxy_pass http://volts_broker_admin");
    expect(nginxConf).toContain("location = /metrics");
    expect(nginxConf).toContain("/metrics");
    expect(nginxConf).toContain("location = /healthz");
    expect(nginxConf).toContain("try_files $uri $uri/ /index.html");
  });

  it("keeps SPA fallback separate from proxied admin routes", () => {
    const adminStart = nginxConf.indexOf("location /admin");
    const spaStart = nginxConf.indexOf("location / {");
    expect(adminStart).toBeGreaterThan(-1);
    expect(spaStart).toBeGreaterThan(adminStart);
    const betweenAdminAndSpa = nginxConf.slice(adminStart, spaStart);
    expect(betweenAdminAndSpa).not.toContain("try_files");
    expect(nginxConf.slice(spaStart)).toContain("try_files");
  });
});
