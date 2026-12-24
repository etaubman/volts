import { describe, expect, it } from "vitest";
import { patchTableBody, sortRows } from "./table_patch.js";

describe("patchTableBody", () => {
  it("reuses rows and patches cells", () => {
    const table = document.createElement("table");
    const tbody = document.createElement("tbody");
    table.appendChild(tbody);

    patchTableBody(tbody, [
      { key: "a", cellsHtml: ["1", "2"] },
      { key: "b", cellsHtml: ["3", "4"] },
    ]);
    const firstA = tbody.querySelector('tr[data-key="a"]');
    expect(tbody.children.length).toBe(2);

    patchTableBody(tbody, [
      { key: "a", cellsHtml: ["1", "updated"] },
      { key: "b", cellsHtml: ["3", "4"] },
    ]);
    const secondA = tbody.querySelector('tr[data-key="a"]');
    expect(secondA).toBe(firstA);
    expect(secondA?.children[1]?.textContent).toBe("updated");
  });

  it("replaces the disconnected placeholder when the first live row arrives", () => {
    const tbody = document.createElement("tbody");
    tbody.innerHTML = '<tr class="empty-row"><td>Stream unavailable</td></tr>';
    patchTableBody(tbody, [{ key: "order-1", cellsHtml: ["UPSERT"] }]);
    expect(tbody.textContent).toBe("UPSERT");
    expect(tbody.children.length).toBe(1);
  });

  it("removes stale rows", () => {
    const tbody = document.createElement("tbody");
    patchTableBody(tbody, [{ key: "x", cellsHtml: ["only"] }]);
    expect(tbody.children.length).toBe(1);
    patchTableBody(tbody, []);
    expect(tbody.children.length).toBe(0);
  });
});

describe("sortRows", () => {
  it("sorts numeric desc", () => {
    const rows = [{ n: 3 }, { n: 1 }, { n: 2 }];
    const sorted = sortRows(rows, (r) => r.n, "desc");
    expect(sorted.map((r) => r.n)).toEqual([3, 2, 1]);
  });
});
