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
    sql: "SELECT order_key, region, status FROM orders WHERE /status = 'WORKING' LIMIT 25",
  },
  {
    id: "recent-emea",
    label: "Recent EMEA",
    sql: "SELECT order_key, region, status, filled FROM orders WHERE /region = 'EMEA' LIMIT 20",
  },
  {
    id: "filled-orders",
    label: "Filled Orders",
    sql: "SELECT order_key, region, status, filled FROM orders WHERE /status = 'FILLED' LIMIT 15",
  },
  {
    id: "sample-orders",
    label: "Sample Orders",
    sql: "SELECT order_key, region, status, filled FROM orders LIMIT 30",
  },
];