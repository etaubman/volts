import type { Plan, QueryStore, QueryView, Row } from "./dx.js";

export interface VisibleRange {
  offset: number;
  limit: number;
  overscan?: number;
}

export function viewport({ offset, limit, overscan = 0 }: VisibleRange) {
  if (![offset, limit, overscan].every(Number.isSafeInteger) ||
      offset < 0 || limit < 1 || overscan < 0 || offset + limit > 2147483647 ||
      limit + overscan * 2 > 256) throw new RangeError("Invalid viewport");
  const start = Math.max(0, offset - overscan);
  return { offset: start, limit: offset + limit + overscan - start };
}

/** Serialize broker revisions. A newer desired range supersedes queued scrolls. */
export function viewportController<T>(store: Pick<QueryStore<T>, "move" | "listen" | "read">,
    onError: (error: unknown) => void, delayMs = 40) {
  let desired: ReturnType<typeof viewport> | undefined;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let active = false;
  let closed = false;
  function schedule() {
    if (closed || active || !desired || store.read().state !== "live" || timer) return;
    timer = setTimeout(async () => {
      timer = undefined;
      if (!desired || closed || store.read().state !== "live") return;
      const range = desired;
      desired = undefined;
      active = true;
      try { await store.move(range.offset, range.limit); }
      catch (error) { if (!closed) onError(error); }
      finally { active = false; schedule(); }
    }, delayMs);
  }
  const detach = store.listen(schedule);
  return {
    move(range: VisibleRange) {
      if (closed) throw new Error("Viewport closed");
      desired = viewport(range);
      schedule();
    },
    close() {
      closed = true;
      desired = undefined;
      clearTimeout(timer);
      detach();
    },
  };
}

export function sortPlan(plan: Plan, columns: Readonly<Record<string, string>>,
    order: readonly { id: string; desc: boolean }[]): Plan {
  const sort = order.map(({ id, desc }) => {
    if (!Object.hasOwn(columns, id) || !/^\/[^/]+$/.test(columns[id]) || typeof desc !== "boolean") {
      throw new Error("Unsupported sort column");
    }
    return { field: columns[id], dir: desc ? "desc" as const : "asc" as const };
  });
  return { ...plan, sort };
}

/** TanStack Table options. The broker owns the order across the entire topic. */
export function tableOptions<T>(view: QueryView<T>) {
  return {
    data: view.state === "live" ? [...view.rows] : [],
    getRowId: (row: Row<T>) => row.key,
    manualSorting: true,
    manualPagination: true,
    manualFiltering: true,
  };
}

export interface GridApi<T> {
  setGridOption(option: "rowData", rows: Row<T>[]): void;
  applyTransactionAsync(changes: {add: Row<T>[]; update: Row<T>[]; remove: Row<T>[]}): void;
  flushAsyncTransactions(): void;
}

export function rowId<T>(params: { data: Row<T> }) { return params.data.key; }

/** AG Grid client-side row model. Set getRowId to rowId when creating the grid. */
export function connectGrid<T>(store: Pick<QueryStore<T>, "listen" | "read">, api: GridApi<T>) {
  let prior: readonly Row<T>[] = [];
  let disposed = false;
  function refresh() {
    if (disposed) return;
    const next = store.read();
    const rows = next.state === "live" ? next.rows : [];
    if (prior === rows) return;
    const indexed = new Map(prior.map(row => [row.key, row]));
    const keys = new Set(rows.map(row => row.key));
    const remaining = prior.filter(row => keys.has(row.key));
    // Row transactions cannot reorder arbitrary server ranks. Restore order
    // with a keyed replacement when appending new rows would change the result.
    const add = rows.filter(row => !indexed.has(row.key));
    const order = remaining.concat(add);
    if (next.state !== "live" || !prior.length || order.some((row, i) => row.key !== rows[i].key)) {
      api.flushAsyncTransactions();
      api.setGridOption("rowData", [...rows]);
    } else {
      const remove = prior.filter(row => !keys.has(row.key));
      const update = rows.filter(row => indexed.has(row.key) && indexed.get(row.key)?.data !== row.data);
      if (add.length || update.length || remove.length) api.applyTransactionAsync({ add, update, remove });
    }
    prior = rows;
  }
  const detach = store.listen(refresh);
  refresh();
  return () => {
    disposed = true;
    detach();
    api.flushAsyncTransactions();
    api.setGridOption("rowData", []);
    prior = [];
  };
}
