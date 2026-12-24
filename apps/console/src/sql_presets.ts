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
    sql: "SELECT order_key, region, status FROM td.orders WHERE /status = 'WORKING' LIMIT 25",
  },
  {
    id: "recent-emea",
    label: "Recent EMEA",
    sql: "SELECT order_key, region, status, filled FROM td.orders WHERE /region = 'EMEA' LIMIT 20",
  },
  {
    id: "top-desks",
    label: "Top Topics by SOW",
    sql: "SELECT region, COUNT(*) AS order_count FROM td.orders GROUP BY region LIMIT 15",
  },
  {
    id: "slow-queue-hint",
    label: "Slow Subscribers",
    sql: "SELECT order_key, region, status, filled FROM td.orders ORDER BY filled DESC LIMIT 30",
  },
];