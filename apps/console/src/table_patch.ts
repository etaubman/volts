export type PatchedRow = {
  key: string;
  cellsHtml: string[];
  className?: string;
};

/**
 * Incrementally update a tbody: reuse rows by data-key, patch cell HTML only when changed,
 * preserve order, trim excess rows. Use event delegation on tbody for row clicks.
 */
export function patchTableBody(tbody: HTMLTableSectionElement, rows: PatchedRow[]): void {
  const byKey = new Map<string, HTMLTableRowElement>();
  for (const tr of Array.from(tbody.querySelectorAll<HTMLTableRowElement>("tr"))) {
    const key = tr.dataset.key;
    if (key) {
      byKey.set(key, tr);
    } else {
      // Initial loading and empty-state rows have no data key.
      tr.remove();
    }
  }

  const used = new Set<string>();
  let ref: ChildNode | null = tbody.firstChild;

  for (const row of rows) {
    used.add(row.key);
    let tr = byKey.get(row.key);
    if (!tr) {
      tr = document.createElement("tr");
      tr.dataset.key = row.key;
      for (let i = 0; i < row.cellsHtml.length; i++) {
        tr.appendChild(document.createElement("td"));
      }
      byKey.set(row.key, tr);
    }

    if (row.className !== undefined) {
      tr.className = row.className;
    }

    const tds = tr.children;
    for (let i = 0; i < row.cellsHtml.length; i++) {
      const td = tds[i] as HTMLTableCellElement;
      const html = row.cellsHtml[i] ?? "";
      if (td.innerHTML !== html) {
        td.innerHTML = html;
      }
    }
    while (tds.length > row.cellsHtml.length) {
      tr.lastChild?.remove();
    }
    while (tds.length < row.cellsHtml.length) {
      tr.appendChild(document.createElement("td"));
    }

    if (tr !== ref) {
      tbody.insertBefore(tr, ref);
    }
    ref = tr.nextSibling;
  }

  for (const [key, tr] of byKey) {
    if (!used.has(key)) {
      tr.remove();
    }
  }
}

export type SortDir = "asc" | "desc";

export function sortRows<T>(
  rows: T[],
  accessor: (row: T) => string | number,
  dir: SortDir,
): T[] {
  const mult = dir === "asc" ? 1 : -1;
  return [...rows].sort((a, b) => {
    const av = accessor(a);
    const bv = accessor(b);
    if (typeof av === "number" && typeof bv === "number") {
      return (av - bv) * mult;
    }
    return String(av).localeCompare(String(bv)) * mult;
  });
}
