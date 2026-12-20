function wsDefault(): string {
  if (import.meta.env.VITE_BROKER_WS) {
    return import.meta.env.VITE_BROKER_WS as string;
  }
  const proto = window.location.protocol === "https:" ? "wss:" : "ws:";
  return `${proto}//${window.location.host}/v1/ws`;
}

export const brokerConfig = {
  wsUrl: wsDefault(),
  metricsUrl:
    (import.meta.env.VITE_BROKER_METRICS as string | undefined) ?? "/metrics",
  adminBase:
    (import.meta.env.VITE_BROKER_ADMIN as string | undefined) ?? "",
  healthUrl: "/healthz",
};