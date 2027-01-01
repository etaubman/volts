import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

// Keep the real SDK, DOM, reducers and event wiring. Only replace the transport
// and the background worker so tests control the order of deliveries and closes.
import shell from "../index.html?raw";
const posted = vi.fn();
vi.mock("./worker?worker", () => ({
  default: class {
    postMessage = posted;
  },
}));

type Frame = Record<string, unknown>;
const sockets: Peer[] = [];
class Peer extends EventTarget {
  static OPEN = 1;
  readyState = 1;
  sent: Frame[] = [];
  constructor(readonly url: string) {
    super();
    sockets.push(this);
    queueMicrotask(() => this.dispatchEvent(new Event("open")));
  }
  send(text: string) {
    const frame = JSON.parse(text);
    this.sent.push(frame);
    if (frame.op === "DESCRIBE_TOPIC") return;
    if (frame.client === "console-schema") {
      this.receive({ op: "WELCOME", rid: frame.rid, version: 1, extensions: { dx_read_v1: { version: 1 } } });
      return;
    }
    const op = { HELLO: "WELCOME", PUBLISH: "ACK", UNSUBSCRIBE: "ACK", SUBSCRIBE: "ACCEPTED" }[String(frame.op)];
    this.receive({ rid: frame.rid, sid: frame.sid, op, version: 1, epoch: 1 });
  }
  receive(frame: Frame) {
    this.dispatchEvent(new MessageEvent("message", { data: JSON.stringify(frame) }));
  }
  close() {
    this.readyState = 3;
    // The old connection can finish closing after a replacement has subscribed.
    setTimeout(() => this.dispatchEvent(new Event("close")), 10);
  }
}

function el<T extends HTMLElement = HTMLElement>(selector: string): T {
  const node = document.querySelector<T>(selector);
  if (!node) throw new Error("Missing " + selector);
  return node;
}
function input(selector: string, value: string, type = "input") {
  const node = el<HTMLInputElement>(selector);
  node.value = value;
  node.dispatchEvent(new Event(type, { bubbles: true }));
}
const text = (selector: string) => el(selector).textContent ?? "";
const tick = (ms = 150) => vi.advanceTimersByTimeAsync(ms);
const sql = vi.fn<(body: Frame, signal: AbortSignal) => Promise<Response>>();
const fixtures: Record<string, unknown> = {
  topics: { topics: ["orders", "td.orders"] },
  metrics: { published: 42, queueDepth: 12 },
  cluster: { cluster: "disabled" },
  diagnostics: { mode: "test" },
  queues: { dlqLen: 3, stats: { jobs: { depth: 5, leased: 2 } } },
  monitor: {
    sowTopics: [{ topic: "orders", sowRecords: 1, subscriptions: 1 }],
    activeSubscribers: 1,
    latencyUs: { deliveryP50: 200, deliveryP99: 2400 },
  },
  stats: { topics: [{ topic: "orders", subscriptions: [{ sid: "reader", queueDepth: 3 }] }] },
  views: {
    grouped: [{ desk: "Rates", currency: "USD", count: 2, sumQty: 5 }],
    joined: [{ orderKey: "row-A", desk: "Rates", securitySymbol: "ABC", quantity: 1 }],
    joinLineage: { orders: 21 },
    generation: "gen-test",
    joinedRows: 1,
    joinedLimit: 200,
  },
  "views/status": {
    passive: true,
    maintenance: "inactive",
    generation: "gen-test",
    committedOffset: 0,
    joinedRows: 0,
    joinLineage: null,
  },
  policy: { profile: "test" },
};

async function start(unavailable = false) {
  vi.stubGlobal("fetch", vi.fn(async (url: string, init?: RequestInit) => {
    const parts = url.split("?")[0].split("/");
    const path = parts.at(-1)!;
    const prev = parts.at(-2);
    const key = prev === "views" && path === "status" ? "views/status" : path;
    if (unavailable) return new Response("unavailable", { status: 503 });
    if (path === "sql") return sql(JSON.parse(String(init?.body)), init!.signal!);
    return Response.json(fixtures[key] ?? { status: "PASS" });
  }));
  await import("./main.js");
  await tick();
  return sockets[0];
}

beforeEach(() => {
  vi.useFakeTimers();
  vi.resetModules();
  sockets.length = 0;
  posted.mockClear();
  sql.mockReset();
  localStorage.clear();
  vi.stubGlobal("WebSocket", Peer);
  // Give each boot its own event targets, including document-level shortcuts.
  vi.stubGlobal("document", new DOMParser().parseFromString(shell.replace(/<link\b[^>]*>|<script\b[^>]*>[\s\S]*?<\/script>/gi, ""), "text/html"));
});
afterEach(() => {
  vi.clearAllTimers();
  vi.useRealTimers();
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

describe("Operations Console", () => {
  it("subscribes to the seeded topic, swaps a snapshot atomically and follows changes", async () => {
    const peer = await start();
    expect(peer.sent).toMatchObject([{ op: "HELLO" }, { op: "SUBSCRIBE", topic: "td.orders" }]);
    peer.receive({ sid: "console-1", op: "SNAPSHOT_BEGIN", epoch: 1, cut: { 0: "4" } });
    peer.receive({ sid: "console-1", op: "ROWS", epoch: 1, rows: [{ key: "abc", version: "1", data: { region: "EMEA" } }] });
    await tick();
    expect(text("#sow-grid")).not.toContain("abc");
    peer.receive({ sid: "console-1", op: "SNAPSHOT_END", epoch: 1 });
    await tick();
    expect(text("#sow-grid")).toContain("EMEA");
    const update = { sid: "console-1", op: "UPSERT", epoch: 1, key: "abc", version: "2", offset: "5",
      data: { region: "APAC", price: "17", quantity: 10, desk: "<b>demo</b>" } };
    peer.receive(update);
    await tick();
    expect(posted).toHaveBeenCalledWith(
      expect.objectContaining({
        type: "wire_batch",
        payloads: expect.arrayContaining([update]),
      }),
    );
    expect(text("#sow-grid")).toContain("<b>demo</b>");
    expect(el("#sow-grid").querySelector("b")).toBeNull();
    el("#sow-grid tbody td").click();
    expect(text("#inspector-body")).toContain("APAC");
    input("#sow-grid-search", "EMEA");
    expect(text("#sow-grid")).not.toContain("abc");
    input("#sow-grid-search", "");
    expect(text("#sow-grid")).toContain("abc");
    peer.receive({ sid: "console-1", op: "REMOVE", epoch: 1, key: "abc", reason: "FILTER_EXIT" });
    await tick();
    expect(text("#sow-grid")).not.toContain("abc");
    expect(text("#tape")).toContain("REMOVE");
  });

  it("keeps the grid live until apply and discards cancelled or refused previews", async () => {
    const peer = await start();
    function snapshot(sid: string, key: string, cut: string) {
      peer.receive({ sid, op: "SNAPSHOT_BEGIN", epoch: 1, cut: { 0: cut } });
      peer.receive({ sid, op: "ROWS", epoch: 1, rows: [{ key, data: {} }] });
    }
    const end = (sid: string) => peer.receive({ sid, op: "SNAPSHOT_END", epoch: 1 });
    snapshot("console-1", "working", "100");
    end("console-1");
    input("#filter-expr", "/region = 'EMEA'");
    el("#filter-preview").click();
    snapshot("console-2", "cancelled", "101");
    el("#filter-cancel").click();
    end("console-2");
    expect(peer.sent.at(-1)).toMatchObject({ op: "UNSUBSCRIBE", sid: "console-2" });
    el("#filter-preview").click();
    peer.receive({ op: "ERROR", rid: "console-3", code: "PERMISSION_DENIED" });
    expect(text("#subscription-notice")).toContain("PERMISSION_DENIED");
    expect(el<HTMLButtonElement>("#filter-apply").disabled).toBe(true);
    input("#filter-expr", "/region = 'APAC'");
    el("#filter-preview").click();
    snapshot("console-4", "chosen", "9007199254740993");
    peer.receive({ op: "UPSERT", sid: "console-1", epoch: 1, key: "during", offset: "102", data: {} });
    end("console-4");
    await tick();
    expect(text("#sow-grid")).toContain("during");
    expect(text("#sow-grid")).not.toContain("chosen");
    expect(text("#subscription-notice")).toContain("102 / candidate 9007199254740993");
    expect(text("#subscription-notice")).toContain("Sample out · working, during");
    peer.receive({ op: "UPSERT", sid: "console-4", epoch: 1, key: "after", data: {} });
    el("#filter-apply").click();
    expect(text("#sow-grid")).toContain("after");
    expect(text("#sow-grid")).not.toContain("working");
    expect(peer.sent.at(-1)).toMatchObject({ op: "UNSUBSCRIBE", sid: "console-1" });
    peer.close();
    await tick();
    expect(text("#live-indicator")).toBe("STALE");
    expect(text("#sow-live-badge")).toBe("STALE");
  });

  it("selects same-millisecond versions, survives eviction and clears pins on denial", async () => {
    const peer = await start();
    const send = (op: string, extra = {}) => peer.receive({ op, sid: "console-1", epoch: 1, ...extra });
    send("SNAPSHOT_BEGIN");
    send("SNAPSHOT_END");
    for (const filled of ["101", "102", "103"]) {
      send("UPSERT", { key: "order", offset: filled, data: { filled, desk: "unchanged" } });
    }
    await tick();
    const rows = Array.from(document.querySelectorAll<HTMLTableRowElement>("#tape tr")).filter(row => row.textContent?.includes("UPSERT"));
    expect(new Set(rows.map(row => row.dataset.key)).size).toBe(3);
    for (const row of rows) {
      row.click();
      expect(text("#inspector-body")).toContain(row.textContent!.match(/10[123]/)![0]);
    }
    rows.find(row => row.textContent?.includes("101"))!.click();
    el("#order-pin").click();
    el("#live-pause-toggle").click();
    for (let i = 0; i < 405; i++) send("UPSERT", { key: "other", offset: String(i+104), data: {} });
    el("#order-compare").click();
    expect(text("#inspector-body")).toContain("Position 101");
    expect(text("#inspector-body")).toContain("Position 508");
    expect(text("#inspector-body")).toContain("103");
    const writeText = vi.fn().mockResolvedValue(undefined);
    vi.stubGlobal("navigator", { clipboard: { writeText } });
    el("#order-copy").click();
    expect(writeText.mock.calls[0][0]).not.toContain("unchanged");
    send("REMOVE", { key: "order", offset: "509", reason: "FILTER_EXIT" });
    el("#order-compare").click();
    expect(text("#inspector-body")).toContain("Filter exit");
    el("#live-pause-toggle").click();
    el("#filter-preview").click();
    peer.receive({ op: "ERROR", code: "NOT_ENTITLED", rid: "console-2" });
    expect(el("#order-tools").hidden).toBe(false);
    peer.receive({ op: "ERROR", code: "POLICY_CHANGED" });
    await tick();
    expect(el("#order-tools").hidden).toBe(true);
    expect(text("#inspector-body")).not.toContain("101");
    expect(text("#sow-grid")).not.toContain("other");
  });

  it("pins the painted grid version by keyboard, follows again and clears on reconnect", async () => {
    const peer = await start();
    const send = (op: string, extra = {}) => peer.receive({ op, sid: "console-1", epoch: 1, ...extra });
    send("SNAPSHOT_BEGIN", { cut: { 0: "51" } });
    send("ROWS", { rows: [{ key: "order", data: { filled: "4" } }] });
    send("SNAPSHOT_END");
    await tick();
    send("UPSERT", { key: "order", offset: "52", data: { filled: "5" } });
    key("#sow-grid tbody", "Home");
    key("#sow-grid tbody", "Enter");
    el("#order-pin").click();
    el("#order-compare").click();
    expect(text("#inspector-body")).toContain("Position 51");
    expect(text("#inspector-body")).toContain("Position 52");
    el("#order-follow").click();
    send("UPSERT", { key: "next", offset: "53", data: {} });
    await tick();
    expect(text("#inspector-body")).toContain("next");
    el("#sow-grid tbody tr").click();
    el("#order-pin").click();
    peer.close();
    await tick();
    expect(el("#order-tools").hidden).toBe(true);
    expect(text("#inspector-body")).toBe("");
  });

  it("copies a local check and clears the report on recipe changes", async () => {
    const peer = await start();
    const writeText = vi.fn().mockResolvedValue(undefined);
    vi.stubGlobal("navigator", { clipboard: { writeText } });
    input("#recipe-language", "java", "change");
    input("#recipe-task", "snapshot", "change");
    el("#recipe-copy").click();
    expect(writeText).toHaveBeenCalledWith("./examples/run --check --json java snapshot");
    input("#recipe-report", "<bad>");
    expect(text("#recipe-result")).toContain("complete");
    input("#recipe-task", "publish", "change");
    expect(text("#recipe-result")).toContain("Waiting");
    expect(peer.sent).toHaveLength(2);
  });

  it("builds shell commands only from the complete working subscription", async () => {
    const peer = await start();
    const command = el<HTMLTextAreaElement>("#watch-command");
    expect(command.value).toBe("");
    peer.receive({ op: "SNAPSHOT_BEGIN", sid: "console-1", epoch: 1 });
    peer.receive({ op: "SNAPSHOT_END", sid: "console-1", epoch: 1 });
    input("#filter-expr", "draft");
    input("#watch-mode", "follow", "change");
    expect(command.value).toContain("td.orders");
    expect(command.value).toContain("WORKING");
    expect(command.value).not.toContain("draft");
    const writeText = vi.fn().mockResolvedValue(undefined);
    vi.stubGlobal("navigator", { clipboard: { writeText } });
    el("#watch-copy").click();
    expect(writeText).toHaveBeenCalledWith(command.value);
    peer.close();
    await tick();
    expect(command.value).toBe("");
  });

  it("revokes generated files when schema inputs change or fail validation", async () => {
    await start();
    el("#schema-review").click();
    await vi.waitFor(() => expect(el("#schema-output").hidden).toBe(false));
    expect(text("#schema-current")).toContain("$.fields.venue");
    expect(text("#schema-proposed")).toContain("Compatible");
    expect(el("#schema-rust").hasAttribute("href")).toBe(true);
    input("#schema-target", "{}");
    expect(el("#schema-output").hidden).toBe(true);
    expect(el("#schema-ts").hasAttribute("href")).toBe(false);
    el("#schema-review").click();
    expect(text("#schema-status")).toContain("$.manifestVersion");
  });

  it("previews symbol changes without nesting old watchlists or publishing partial rows", async () => {
    const peer = await start();
    const complete = (sid: string) => {
      peer.receive({ op: "SNAPSHOT_BEGIN", sid, epoch: 1 });
      peer.receive({ op: "SNAPSHOT_END", sid, epoch: 1 });
    };
    complete("console-1");
    input("#watch-symbols", "A, B");
    el("#filter-preview").click();
    expect(peer.sent.at(-1)?.where).toBe("(/status = 'WORKING') AND /symbol IN ('A', 'B')");
    complete("console-2");
    el("#filter-apply").click();
    input("#watch-symbols", "B, C");
    el("#filter-preview").click();
    expect(peer.sent.at(-1)?.where).toBe("(/status = 'WORKING') AND /symbol IN ('B', 'C')");
    el("#filter-cancel").click();
    expect(el<HTMLInputElement>("#watch-symbols").value).toBe("A, B");
    const count = peer.sent.length;
    input("#watch-symbols", "A,A");
    el("#filter-preview").click();
    expect(peer.sent).toHaveLength(count);
    expect(text("#subscription-notice")).toContain("Duplicate");
  });

  it("uses an opt-in read session and fences obsolete topic descriptions", async () => {
    const peer = await start();
    peer.receive({ op: "SNAPSHOT_BEGIN", sid: "console-1", epoch: 1 });
    peer.receive({ op: "SNAPSHOT_END", sid: "console-1", epoch: 1 });
    expect(sockets).toHaveLength(1);
    el("#schema-inspect").click();
    await tick();
    const reader = sockets[1];
    expect(reader.sent.at(-1)).toMatchObject({ op: "DESCRIBE_TOPIC", topic: "td.orders" });
    reader.receive({ op: "TOPIC_DESCRIPTION", topic: "td.orders", rid: "schema-read", cut: { offset: "88" } });
    await tick();
    expect(text("#schema-observed")).toContain("88");
    expect(reader.readyState).toBe(3);
    el("#schema-inspect").click();
    await tick();
    input("#topic-select", "orders", "change");
    sockets[2].receive({ op: "TOPIC_DESCRIPTION", topic: "td.orders", rid: "schema-read", cut: { offset: "99" } });
    await tick();
    expect(text("#schema-observed")).toBe("No live topic");
  });

  it("ignores messages and delayed closes from replaced sessions and reconnects on a real close", async () => {
    const old = await start();
    input("#topic-select", "orders", "change");
    await tick();
    old.receive({ op: "UPSERT", key: "stale" });
    await tick(1100);
    expect(sockets).toHaveLength(2);
    expect(sockets[1].sent.at(-1)).toMatchObject({ op: "SUBSCRIBE", topic: "orders" });
    expect(text("#tape")).not.toContain("stale");
    sockets[1].close();
    await tick(50);
    expect(text("#status")).toContain("1s");
    await tick(1000);
    expect(sockets).toHaveLength(3);
    expect(sockets[2].sent.at(-1)).toMatchObject({ topic: "orders" });
  });

  it("keeps the data connection usable when the admin listener is unavailable", async () => {
    const peer = await start(true);
    await tick(1000);
    expect(peer.sent.at(-1)).toMatchObject({ topic: "events" });
    expect(text("#policy-view")).toContain("unavailable");
    expect(text("#metrics-table-body")).toContain("unavailable");
    expect(text("#subscribers-table-body")).toContain("unavailable");
    expect(text("#join-lineage")).toContain("status unavailable");
    expect(text("#parity-view")).toContain("missing");
    el("#wb-publish").click();
    expect(peer.sent.at(-1)).toMatchObject({ op: "PUBLISH", topic: "events" });
  });

  it("renders admin data, live telemetry and the verification manifests", async () => {
    await start();
    await tick(2100);
    expect(text("#queues-table-body")).toContain("jobs");
    expect(text("#queue-dlq-depth")).toContain("3");
    expect(text("#subscribers-table-body")).toContain("reader");
    expect(text("#join-lineage")).toContain("passive");
    expect(text("#joined-rows")).not.toContain("ABC");
    el('.nav-item[data-panel="panel-joins"]').click();
    await tick();
    expect(text("#joined-rows")).toContain("ABC");
    expect(text("#joins-view")).toContain("USD");
    expect(text("#parity-view")).toContain("C01: PASS");
    expect(text("#tel-p50")).toContain("200");
    expect(text("#tel-p99")).toContain("2.40");
    el("#joined-rows td").click();
    expect(text("#inspector-body")).toContain("row-A");
    el("#inspector-close").click();
    expect(el("#inspector").classList.contains("closed")).toBe(true);
  });
  it("shows plans, inspects escaped rows, reruns history and handles rejected queries", async () => {
    await start();
    const row = { desk: "<em>FX</em>", quantity: 3 };
    sql.mockResolvedValueOnce(Response.json({ rows: [row], timingMs: 2, plan: { scan: "orders" } }))
      .mockResolvedValueOnce(Response.json({ rows: [] }))
      .mockResolvedValueOnce(Response.json({ error: "unknown field" }))
      .mockRejectedValueOnce(new Error("network offline"));
    input("#sql-input", "SELECT * FROM orders");
    el("#sql-explain").click();
    await tick();
    expect(sql.mock.calls[0][0]).toEqual({ explain: true, sql: "SELECT * FROM orders", topic: "td.orders" });
    expect(text("#sql-plan")).toContain("scan");
    expect(text("#sql-elapsed")).toContain("2.00 ms");
    expect(text("#sql-row-count")).toContain("1");
    expect(text("#sql-result-body")).toContain(row.desk);
    expect(document.querySelector("#sql-result-body em")).toBeNull();
    el("#sql-result-body td").click();
    expect(text("#inspector-body")).toContain("FX");
    const blobs: Blob[] = [];
    vi.spyOn(URL, "createObjectURL").mockImplementation((blob) => {
      blobs.push(blob as Blob);
      return "blob:result";
    });
    vi.spyOn(HTMLAnchorElement.prototype, "click").mockImplementation(() => {});
    el("#sql-export-csv").click();
    el("#sql-export-json").click();
    expect(await blobs[0].text()).toBe('desk,quantity\n"<em>FX</em>",3');
    expect(JSON.parse(await blobs[1].text())).toEqual([row]);
    el("#sql-history .history-pill").click();
    await tick();
    expect(sql.mock.calls[1][0].explain).toBe(false);
    expect(el("#sql-plan").hidden).toBe(true);
    expect(text("#sql-result-body")).toBe("");
    el("#sql-preset-chips .sql-preset").click();
    await tick();
    expect(sql.mock.calls[2][0].sql).toContain("td.orders");
    expect(text("#sql-output")).toContain("unknown field");
    key("#sql-input", "Enter", { ctrlKey: true });
    await tick();
    expect(text("#sql-output")).toContain("network offline");
  });

  it("ignores late SQL responses and leaves the newer request cancellable", async () => {
    await start();
    const pending: ((res: Response) => void)[] = [];
    sql.mockImplementation(() => new Promise((resolve) => pending.push(resolve)));
    const cancel = el<HTMLButtonElement>("#sql-cancel");
    el("#sql-run").click();
    el("#sql-explain").click();
    expect(sql.mock.calls[0][1].aborted).toBe(true);
    pending[0](Response.json({ rows: [{ key: "stale" }] }));
    await tick();
    expect(cancel.disabled).toBe(false);
    expect(text("#sql-result-body")).not.toContain("stale");
    cancel.click();
    expect(sql.mock.calls[1][1].aborted).toBe(true);
    pending[1](Response.json({ rows: [{ key: "cancelled" }] }));
    await tick();
    expect(cancel.disabled).toBe(true);
    expect(text("#sql-history")).toBe("");
  });

  it("navigates via keyboard and keeps typing separate from global shortcuts", async () => {
    await start();
    el("#sidebar-collapse").click();
    expect(el("#sidebar-collapse").getAttribute("aria-expanded")).toBe("false");
    const initial = text("#theme-toggle-label");
    key("#sql-input", "t");
    expect(text("#theme-toggle-label")).toBe(initial);
    key("#app", "t");
    expect(text("#theme-toggle-label")).not.toBe(initial);
    key("#app", "k", { ctrlKey: true });
    expect(el("#cmd-palette").hidden).toBe(false);
    input("#cmd-palette-input", "SQL Studio");
    key("#cmd-palette-input", "ArrowDown");
    key("#cmd-palette-input", "ArrowUp");
    key("#cmd-palette-input", "Enter");
    expect(el("#cmd-palette").hidden).toBe(true);
    expect(el("#panel-sql").classList.contains("active")).toBe(true);
    el('.nav-item[data-panel="panel-live"]').click();
    expect(el("#panel-live").classList.contains("active")).toBe(true);
    el("#cmd-palette-open").click();
    key("#app", "Escape");
    expect(el("#cmd-palette").hidden).toBe(true);
  });

  it("freezes the tape independently of ingestion and filters buffered rows", async () => {
    const peer = await start();
    peer.receive({ sid: "console-1", op: "SNAPSHOT_BEGIN", epoch: 1 });
    peer.receive({ sid: "console-1", op: "SNAPSHOT_END", epoch: 1 });
    const deliver = (id: string) => peer.receive({ sid: "console-1", epoch: 1, op: "UPSERT", key: id, version: "1", data: { symbol: id } });
    deliver("ACME");
    await tick();
    el("#tape-pause").click();
    deliver("WHEAT");
    await tick();
    expect(text("#tape")).toContain("ACME");
    expect(text("#tape")).not.toContain("WHEAT");
    el("#tape-resume").click();
    expect(text("#tape")).toContain("WHEAT");
    input("#stream-filter", "ACME");
    await tick();
    expect(text("#tape")).not.toContain("WHEAT");
    el("#tape td").click();
    expect(text("#inspector-body")).toContain("ACME");
    input("#stream-filter", "");
    key("#app", " ");
    expect(text("#live-indicator")).toBe("PAUSED");
    deliver("PAUSED-ROW");
    await tick();
    expect(text("#tape")).not.toContain("PAUSED-ROW");
    el("#live-pause-toggle").click();
    expect(text("#tape")).toContain("PAUSED-ROW");
    for (const action of ["Home", "ArrowDown", "End", "ArrowUp", "Enter"]) key("#overview-tape-body", action);
    expect(text("#inspector-body")).toContain("UPSERT");
  });

  it("filters telemetry and opens subscriber, queue and metric details", async () => {
    await start();
    await tick(1100);
    input("#subscribers-filter", "nobody");
    expect(text("#subscribers-table-body")).not.toContain("reader");
    input("#subscribers-filter", "reader");
    el("#subscribers-table-body td").click();
    expect(text("#inspector-body")).toContain("reader");
    el("#queues-table-body td").click();
    expect(text("#inspector-body")).toContain("jobs");
    el(".metrics-cat").click();
    el(".metrics-cat").click();
    input("#metrics-filter", "published");
    el("#metrics-table-body td").click();
    expect(text("#inspector-body")).toContain("published");
    el("#overview-topics-table th[data-sort]").click();
    el("#overview-topics-table th[data-sort]").click();
    key("#overview-topics-body", "Home");
    key("#overview-topics-body", "Enter", { shiftKey: true });
    expect(el("#panel-sow").classList.contains("active")).toBe(true);
  });

  it("changes topic from the palette and resets filters through the empty state", async () => {
    await start();
    el("#cmd-palette-open").click();
    input("#cmd-palette-input", "Topic: orders");
    el("#cmd-palette-list button").click();
    await tick();
    const peer = sockets.at(-1)!;
    expect(peer.sent.at(-1)).toMatchObject({ topic: "orders" });
    el("[data-filter]").click();
    expect(peer.sent.at(-1)).toMatchObject({ where: "/status = 'WORKING'" });
    input("#filter-expr", "/status = 'NEW'");
    el("#filter-preview").click();
    expect(peer.sent.at(-1)).toMatchObject({ where: "/status = 'NEW'" });
    input("#sow-grid-search", "nonexistent");
    el('[data-console-action="reset-sow-filter"]').click();
    expect(peer.sent.at(-1)).toMatchObject({ op: "SUBSCRIBE" });
    expect(peer.sent.at(-1)).not.toHaveProperty("where");
    expect(el<HTMLInputElement>("#sow-grid-search").value).toBe("");
  });

  it("keeps snapshot boundaries during overlapping pauses and accepts regex filters", async () => {
    const peer = await start();
    el("#live-pause-toggle").click();
    el("#tape-pause").click();
    peer.receive({ sid: "console-1", op: "SNAPSHOT_BEGIN", epoch: 1 });
    peer.receive({ sid: "console-1", op: "ROWS", epoch: 1, rows: [{ key: "saved", data: { desk: "FX" } }] });
    peer.receive({ sid: "console-1", op: "SNAPSHOT_END", epoch: 1 });
    peer.receive({ sid: "console-1", op: "UPSERT", epoch: 1, key: "newer", data: { price: "5.25", qty: 2 } });
    await tick(1100);
    expect(text("#sow-grid")).not.toContain("saved");
    el("#live-pause-toggle").click();
    expect(text("#sow-grid")).toContain("saved");
    expect(text("#sow-grid")).toContain("newer");
    expect(text("#tape")).not.toContain("newer");
    el("#tape-resume").click();
    input("#stream-filter", "/new(er)?/");
    await tick();
    expect(text("#tape")).toContain("newer");
    expect(text("#tape")).not.toContain("SNAPSHOT");
    input("#stream-filter", "/[/");
    await tick();
    expect(text("#tape")).not.toContain("newer");
  });

  it("sorts topics, copies the selected record and downloads diagnostics", async () => {
    await start();
    await tick(1100);
    el("#inspector-toggle").click();
    expect(el("#inspector").classList.contains("closed")).toBe(false);
    el("#inspector-toggle").click();
    expect(el("#inspector").classList.contains("closed")).toBe(true);
    el("#topics-table th[data-sort]").click();
    el("#topics-table th[data-sort]").click();
    el("#topics-table-body td").click();
    const writeText = vi.fn().mockResolvedValue(undefined);
    vi.stubGlobal("navigator", { clipboard: { writeText } });
    el("#inspector-copy-json").click();
    await tick();
    expect(JSON.parse(writeText.mock.calls[0][0]).key).toBe("topic:orders");
    expect(text("#inspector-copy-json")).toBe("Copied");
    await tick(1200);
    expect(el<HTMLButtonElement>("#inspector-copy-json").disabled).toBe(false);
    const createUrl = vi.spyOn(URL, "createObjectURL").mockReturnValue("blob:diagnostics");
    vi.spyOn(HTMLAnchorElement.prototype, "click").mockImplementation(() => {});
    el("#diag-bundle").click();
    const download = createUrl.mock.calls[0][0] as Blob;
    expect(JSON.parse(await download.text()).metrics).toMatchObject({ published: 42 });
  });

  it("tracks the cursor with a tooltip and hides it outside the plot", async () => {
    await start();
    await tick(3100);
    const chart = el("#overview-metrics-chart");
    const tooltip = el("#overview-chart-tooltip");
    vi.spyOn(chart, "getBoundingClientRect").mockReturnValue(new DOMRect(0, 0, 400, 120));
    chart.dispatchEvent(new MouseEvent("mousemove", { clientX: 392 }));
    expect(tooltip.classList.contains("hidden")).toBe(false);
    expect(tooltip.textContent).toContain("2.40 ms");
    expect(tooltip.style.left).toBe("392px");
    chart.dispatchEvent(new MouseEvent("mousemove", { clientX: 0 }));
    expect(tooltip.classList.contains("hidden")).toBe(true);
    chart.dispatchEvent(new MouseEvent("mouseleave"));
    expect(tooltip.classList.contains("hidden")).toBe(true);
  });

  it("publishes a complete demo burst to the chosen topic and switches endpoints", async () => {
    const peer = await start();
    el("#demo-burst").click();
    await tick();
    const published = peer.sent.filter((msg) => msg.op === "PUBLISH");
    expect(published).toHaveLength(40);
    expect(published.every((msg) => msg.topic === "td.orders")).toBe(true);
    const endpoint = "ws://localhost:4001/v1/ws";
    const option = document.createElement("option");
    option.value = endpoint;
    el("#endpoint-select").append(option);
    input("#endpoint-select", endpoint, "change");
    await tick();
    expect(sockets.at(-1)!.url).toBe(endpoint);
    expect(peer.readyState).toBe(3);
    expect(sockets.at(-1)!.sent.at(-1)?.op).toBe("SUBSCRIBE");
  });
});

function key(selector: string, key: string, options: KeyboardEventInit = {}) {
  el(selector).dispatchEvent(new KeyboardEvent("keydown", { key, bubbles: true, ...options }));
}

it("Q21-03 keeps the book current and discloses lost arrivals on final resume", async () => {
  const peer = await start();
  const send = (op: string, fields = {}) => peer.receive({ sid: "console-1", epoch: 1, op, ...fields });
  send("SNAPSHOT_BEGIN");
  send("SNAPSHOT_END");
  input("#stream-filter", "FROZEN-KEY");
  send("UPSERT", { key: "FROZEN-KEY", data: {} });
  await tick();
  el("#tape-pause").click();
  for (let i = 1; i <= 403; i++) {
    send("UPSERT", { key: "book", offset: String(i), version: String(i), data: { filled: i } });
  }
  await tick();
  expect(text("#live-tape-badge")).toBe("PAUSED");
  expect(text("#tape")).toContain("FROZEN-KEY");
  expect(text("#sow-grid")).toContain("403");
  el("#live-pause-toggle").click();
  el("#tape-resume").click();
  expect(text("#live-tape-badge")).toBe("PAUSED");
  el("#live-pause-toggle").click();
  expect(text("#panel-live")).toContain("Tape truncated · 3 missed");
  expect(document.querySelector("#tape tr[data-key]")).toBeNull();
});
