export const SQL_RESULT_PAGE_SIZE = 100;

export function sqlPageCount(rowCount: number): number {
  if (rowCount <= 0) {
    return 0;
  }
  return Math.ceil(rowCount / SQL_RESULT_PAGE_SIZE);
}

export function sqlPageSlice<T>(rows: T[], page: number): { start: number; slice: T[] } {
  const pages = sqlPageCount(rows.length);
  const clamped = pages === 0 ? 0 : Math.min(Math.max(page, 0), pages - 1);
  const start = clamped * SQL_RESULT_PAGE_SIZE;
  return { start, slice: rows.slice(start, start + SQL_RESULT_PAGE_SIZE) };
}

export function formatSqlPageLabel(page: number, rowCount: number): string {
  if (rowCount <= 0) {
    return "rows 0";
  }
  const pages = sqlPageCount(rowCount);
  const clamped = Math.min(Math.max(page, 0), pages - 1);
  const start = clamped * SQL_RESULT_PAGE_SIZE + 1;
  const end = Math.min(rowCount, (clamped + 1) * SQL_RESULT_PAGE_SIZE);
  return `rows ${start}–${end} of ${rowCount}`;
}