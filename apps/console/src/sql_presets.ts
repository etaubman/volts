export type SqlPreset = {
  id: string;
  label: string;
  sql: string;
};

/** Read-only templates for SQL Studio quick chips. */
export const SQL_PRESETS: SqlPreset[] = [
  {
    id: "active-orders",
    label: "Active Orders",
    sql: "SELECT order_key, region, status FROM events WHERE /status = 'WORKING' LIMIT 25",
  },
  {
    id: "recent-emea",
    label: "Recent EMEA",
    sql: "SELECT order_key, region, status, filled FROM events WHERE /region = 'EMEA' LIMIT 20",
  },
  {
    id: "filled-orders",
    label: "Filled Orders",
    sql: "SELECT order_key, region, status, filled FROM events WHERE /status = 'FILLED' LIMIT 15",
  },
  {
    id: "sample-orders",
    label: "Sample Orders",
    sql: "SELECT order_key, region, status, filled FROM events LIMIT 30",
  },
];