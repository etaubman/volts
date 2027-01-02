interface Route {
  id: string;
  direction: "I" | "O";
  topic: string;
  adapter: string;
  profile: string;
  signature: string;
}

export function parseInspection(text: string): Route[] {
  const report = JSON.parse(text);
  const rows = report.routes;
  if (report.inspection !== 1 || Object.keys(report).length !== 2 ||
      !Array.isArray(rows) || !rows.length || rows.length > 500) throw Error("Invalid report");
  const ids = new Set<string>();
  for (const row of rows) {
    const names = [row.id, row.topic, row.adapter, row.profile];
    if (Object.keys(row).length !== 6 || ids.has(row.id) ||
        !names.every(value => typeof value === "string" && /^[a-zA-Z0-9._-]{1,128}$/.test(value)) ||
        !["I", "O"].includes(row.direction) || typeof row.signature !== "string" ||
        !/^[a-f0-9]{64}$/.test(row.signature)) throw Error("Invalid route");
    ids.add(row.id);
  }
  return rows;
}

export function wireConnections(query: string) {
  const nav = document.querySelector('[data-panel="panel-connections"]')!;
  if (new URLSearchParams(query).get("connections") !== "offline") {
    nav.remove();
    document.getElementById("panel-connections")!.remove();
    return;
  }
  const input = document.querySelector<HTMLInputElement>("#route-report")!;
  const list = document.querySelector<HTMLSelectElement>("#route-list")!;
  const summary = document.getElementById("route-summary")!;
  const detail = document.getElementById("route-detail")!;
  let routes: Route[] = [];
  let version = 0;
  function select() {
    const r = routes[list.selectedIndex];
    if (!r) return;
    const topic = "VOLTS · " + r.topic;
    const path = r.direction === "I" ? r.adapter + " → " + topic : topic + " → " + r.adapter;
    detail.textContent = [r.id, path, "Profile · " + r.profile, "Plan signature", r.signature].join("\n");
  }
  function clear() {
    version++;
    routes = [];
    input.value = "";
    list.replaceChildren();
    detail.textContent = "";
    summary.textContent = "No report loaded";
  }
  document.getElementById("route-clear")!.addEventListener("click", clear);
  list.addEventListener("change", select);
  input.addEventListener("change", async () => {
    const file = input.files?.[0];
    clear();
    if (!file) return;
    const token = version;
    summary.textContent = "Reading report…";
    try {
      if (file.size > 512 * 1024) throw Error("Report too large");
      const text = await file.text();
      if (version !== token) return;
      routes = parseInspection(text);
      const incoming = routes.filter(r => r.direction === "I").length;
      list.replaceChildren(...routes.map(r => {
        const option = document.createElement("option");
        option.textContent = (r.direction === "I" ? "In · " : "Out · ") + r.id;
        return option;
      }));
      list.selectedIndex = 0;
      summary.textContent = incoming + " inbound · " + (routes.length - incoming) + " outbound";
      select();
    } catch {
      if (version === token) summary.textContent = "Report refused · use inspect output up to 512 KiB";
    }
  });
}
