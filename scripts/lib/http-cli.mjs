// HTTP and CLI example contracts used by generation and verification.

export const HTTP = {
  "GET /healthz": { effect: "read", auth: false, query: "", demo: false },
  "GET /livez": { effect: "read", auth: false, query: "", demo: false },
  "GET /readyz": { effect: "sample", auth: false, query: "", demo: false },
  "GET /startupz": { effect: "read", auth: false, query: "", demo: false },
  "GET /metrics": { effect: "read", auth: false, query: "", demo: false },
  "GET /stats": { effect: "read", auth: false, query: "", demo: false },
  "POST /admin/v1/generation/bump": { effect: "mutate", auth: true, body: {}, lab: true, demo: false },
  "GET /admin/v1/policy": { effect: "read", auth: true, query: "", demo: false },
  "GET /admin/v1/audit": { effect: "read", auth: true, query: "", demo: false },
  "GET /admin/v1/queues": { effect: "read", auth: true, query: "", demo: false },
  "GET /admin/v1/diagnostics": { effect: "read", auth: true, query: "", demo: false },
  "GET /admin/v1/multi-agent/monitor": { effect: "read", auth: true, query: "", demo: false },
  "GET /admin/v1/copilot/snapshot": { effect: "read", auth: true, query: "", demo: false },
  "GET /admin/v1/cluster": { effect: "read", auth: true, query: "", demo: false },
  "GET /admin/v1/topics": { effect: "read", auth: true, query: "", demo: false },
  "GET /admin/v1/stats": { effect: "read", auth: true, query: "?topic=sensors", demo: false },
  "GET /admin/v1/monitor": { effect: "read", auth: true, query: "", demo: false },
  "GET /admin/v1/bookmarks": { effect: "read", auth: true, query: "", demo: false },
  "GET /admin/v1/auth": { effect: "read", auth: true, query: "", demo: false },
  "POST /admin/v1/auth/principals": {
    effect: "mutate", auth: true, lab: true, demo: false,
    body: { id: "reader", tenant: "desk-a", roles: ["read"], topics: ["sensors"], tokens: ["replace-me"] },
  },
  "POST /admin/v1/auth/revoke": { effect: "mutate", auth: true, lab: true, demo: false, body: { id: "reader" } },
  "POST /admin/v1/auth/reload": { effect: "mutate", auth: true, lab: true, demo: false, body: {} },
  "GET /admin/v1/tls": { effect: "read", auth: true, query: "", demo: false },
  "POST /admin/v1/tls/reload": { effect: "mutate", auth: true, lab: true, demo: false, body: {} },
  "GET /admin/v1/replication": { effect: "read", auth: true, query: "", demo: false },
  "POST /admin/v1/replication/promote": { effect: "mutate", auth: true, lab: true, demo: false, body: {} },
  "POST /admin/v1/replication/fence": { effect: "mutate", auth: true, lab: true, demo: false, body: {} },
  "GET /replication/v1/stream": { effect: "websocket", auth: true, demo: false, websocket: true },
  "GET /admin/v1/sow": { effect: "may-open", auth: true, query: "?topic=sensors&limit=25", demo: false },
  "GET /admin/v1/views/status": { effect: "read", auth: true, query: "", demo: false },
  "GET /admin/v1/views": { effect: "may-open", auth: true, query: "?topic=sensors", demo: false },
  "POST /admin/v1/sql": {
    effect: "query", auth: true, demo: false,
    body: { topic: "sensors", sql: "SELECT order_key, region, status FROM sensors WHERE /status = 'ONLINE' LIMIT 25", explain: false },
  },
  "POST /admin/v1/disk-pressure": { effect: "mutate", auth: true, lab: true, demo: false, body: { level: "ok" } },
  "GET /admin/v1/safety": { effect: "read", auth: true, query: "", demo: false },
  "POST /admin/v1/demo/reset": { effect: "mutate", auth: true, lab: true, demo: true, body: {} },
  "POST /admin/v1/demo/reset_demo": { effect: "mutate", auth: true, lab: true, demo: true, body: {} },
  "POST /admin/v1/demo/chaos_drill": { effect: "mutate", auth: true, lab: true, demo: true, body: {} },
  "GET /admin/v1/demo/telemetry": { effect: "read", auth: true, query: "", demo: true },
};

export function httpSnippet(item) {
  const meta = HTTP[item.name];
  if (!meta) throw new Error(`HTTP contract missing for ${item.name}`);
  if (meta.websocket) {
    return "Replica setup opens this admin WebSocket. See the clustering chapter. Do not curl it as a JSON GET.";
  }
  const url = `http://127.0.0.1:9100${item.path}${meta.query ?? ""}`;
  if (item.method === "POST") {
    const body = JSON.stringify(meta.body ?? {}).replaceAll("'", "'\\''");
    const lab = meta.lab ? "# Disposable lab only. Confirm the target process before sending this mutation.\n" : "";
    return `${lab}curl -fsS -X POST -H 'Content-Type: application/json' --data-binary '${body}' ${url}`;
  }
  return `curl -fsS ${url}`;
}

export const CLI_FLAGS = {
  "--ws-bind": "--ws-bind 127.0.0.1:9000",
  "--admin-bind": "--admin-bind 127.0.0.1:9100",
  "--profile": "--profile dev",
  "--data-dir": "--data-dir ./volts-data",
  "--cluster-dir": "--cluster-dir ./volts-cluster",
  "--cluster-node-id": "--cluster-node-id 1",
  "--checkpoint-interval-secs": "--checkpoint-interval-secs 30",
  "--checkpoint-every-commits": "--checkpoint-every-commits 5000",
  "--checkpoint-retain": "--checkpoint-retain 2",
  "--memory-profile": "--memory-profile desktop-8g",
  "--replicate-from": "--replicate-from ws://127.0.0.1:9100",
  "--promote-after-ms": "--promote-after-ms 5000",
  "--replication-sync-ack": "--replication-sync-ack --data-dir ./volts-data",
  "--replication-sync-timeout-ms": "--replication-sync-timeout-ms 1000",
  "--replica-stall-after-ms": "--replica-stall-after-ms 5000",
  "--auth-file": "--auth-file ./auth.json",
  "--query-indexes": "--query-indexes ./indexes.json",
  "--read-fields": "--read-fields ./fields.json --auth-file ./auth.json",
  "--exact-history": "--exact-history --data-dir ./volts-data",
  "--transactions": "--transactions --data-dir ./volts-data",
  "--multi-topic-publish": "--multi-topic-publish",
  "--dx-commit-wake": "--dx-commit-wake",
  "--dx-view-batches": "--dx-commit-wake --dx-view-batches",
  "--dx-replaceable-topic": "--dx-commit-wake --dx-view-batches --dx-replaceable-topic orders",
  "--dx-share-plans": "--dx-commit-wake --dx-share-plans",
  "--dx-plan-shadow": "--dx-commit-wake --dx-share-plans --dx-plan-shadow",
  "--work-queues": "--work-queues ./queues.json --auth-file ./auth.json --data-dir ./volts-data",
  "--topic-manifest": "--topic-manifest ./topic.json",
  "--codec-registry": "--codec-registry --topic-manifest spec/sbe/v1/quote.yaml --codec-layout spec/sbe/v1/quote.layout.json",
  "--codec-layout": "--codec-registry --topic-manifest spec/sbe/v1/quote.yaml --codec-layout spec/sbe/v1/quote.layout.json",
  "--enable-protobuf": "--codec-registry --topic-manifest spec/sbe/v1/quote.yaml --codec-layout spec/sbe/v1/quote.layout.json --enable-protobuf",
  "--native-mixed": "--codec-registry --topic-manifest spec/sbe/v1/quote.yaml --codec-layout spec/sbe/v1/quote.layout.json --native-mixed",
  "--native-data-dir": "--codec-registry --topic-manifest spec/sbe/v1/quote-durable.yaml --codec-layout spec/sbe/v1/quote-durable.layout.json --native-data-dir ./volts-native --create-native-root",
  "--create-native-root": "--codec-registry --topic-manifest spec/sbe/v1/quote-durable.yaml --codec-layout spec/sbe/v1/quote-durable.layout.json --native-data-dir ./volts-native --create-native-root",
  "--native-read-only": "--codec-registry --topic-manifest spec/sbe/v1/quote-durable.yaml --codec-layout spec/sbe/v1/quote-durable.layout.json --native-data-dir ./volts-native --native-read-only",
  "--native-no-bind": "--codec-registry --topic-manifest spec/sbe/v1/quote-durable.yaml --codec-layout spec/sbe/v1/quote-durable.layout.json --native-data-dir ./volts-native --native-read-only --native-no-bind",
  "--tls-cert": "--tls-cert ./cert.pem --tls-key ./key.pem",
  "--tls-key": "--tls-cert ./cert.pem --tls-key ./key.pem",
  "--demo": "--demo",
  "--demo-seed": "--demo --demo-seed 42",
};

export function cliFlagSnippet(item) {
  const args = CLI_FLAGS[item.name];
  if (!args) throw new Error(`No CLI example for ${item.name}`);
  return `cargo run --locked -p volts-broker --bin volts-broker -- ${args}`;
}

export function cliCommandName(name) {
  return name.replace(/[A-Z]/g, (ch, i) => (i ? "-" : "") + ch.toLowerCase());
}

const GROUPED = "SELECT desk, currency, SUM(quantity) FROM orders GROUP BY desk, currency";

export function cliCommandSnippet(name) {
  const command = cliCommandName(name);
  const extra = {
    data: ` '{"op":"GET","topic":"sensors","key":"S-1048"}'`,
    explain: ` --demo "${GROUPED}"`,
    query: ` --demo "${GROUPED}"`,
    export: " --demo --format arrow --out /tmp/volts-export.arrow 1",
    "policy-check": " --demo --tenant tenant-a",
  };
  return `cargo run --locked -p volts-cli --bin volts-cli -- ${command}${extra[command] ?? ""}`;
}
