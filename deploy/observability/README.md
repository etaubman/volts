# Volts metrics on loopback

Use these files to inspect one broker with Prometheus, directly or through the OpenTelemetry Collector. Both routes read the existing JSON admin snapshot. The broker needs no configuration change or dependency. The exporter makes one admin request per scrape. It exposes aggregate counts and ages, with generation as the only broker label. Topic names, client identifiers, replica names and documents are excluded.

## Start the local stack

Run the commands from this directory in separate terminals. The example assumes the broker is already listening on 127.0.0.1 port 9100 for admin traffic. Use Python 3.11 or later, Prometheus with promtool, the OpenTelemetry Collector contrib distribution and Grafana. Keep the listeners on loopback. Use the collector on the same host for a remote monitoring deployment.

```bash
python3 -B -m unittest -v
python3 -B exporter.py --admin-port 9100 --port 9186
```

```bash
curl -fsS http://127.0.0.1:9186/metrics | promtool check metrics
otelcol-contrib validate --config otel-collector.yml
otelcol-contrib --config otel-collector.yml
```

```bash
promtool check config prometheus.yml
prometheus --config.file=prometheus.yml --web.listen-address=127.0.0.1:9090 --storage.tsdb.path="$(mktemp -d)"
```

For a persistent deployment, configure an operator-owned data directory and retention policy. The sample runs both paths for comparison. Choose a single route in production to avoid double counting. For direct-only use, drop the `volts-collector` job and skip the collector. For collector-only use, drop the `volts-direct` job. The collector's receiver scrapes the exporter and sends OpenTelemetry metrics through its Prometheus exporter on 9187. Keep `honor_labels` on the collector job to preserve the original target identity. Neither configuration publishes application traces.

## Display and check

1. Add the Prometheus server to Grafana as a data source. For a local installation use `http://127.0.0.1:9090` and a 10-second scrape interval.
2. Import `volts-flow.json` and `volts-ha.json` as classic Grafana dashboards. Select the configured data source during import.
3. Choose `volts-direct` or `volts-otel` from **Collection path**. Verify that both paths agree on the number of commits after two scrape intervals. Use `volts_committed_total` in Prometheus to inspect labels. Query `up` to see failed scrapes.
4. Watch commit and transmit rates during a controlled publish. A rising backlog with stable drops indicates queue pressure. Rising discards or disconnects call for subscriber investigation. For journaled topics compare oldest unsynced age with sync failures, retries, checkpoint activity and disk growth. Zero replica lag alone does not establish quorum health.

The exporter returns HTTP 503 on an unavailable or malformed snapshot and does not serve cached values. It omits the oldest unsynced series when the admin API reports null. Missing data and zero are distinct. Old generations may briefly remain in the collector until its 30-second expiry. Dashboards use per-series rates, keep collection paths separate and leave gaps visible. Counter rates are approximate over the selected window. End-to-end latency requires the paced client with its schedule and delivery ledger.

## References

See the [Volts metric definitions](../../docs/operations/metrics.md), [Prometheus exposition format](https://prometheus.io/docs/instrumenting/exposition_formats/), the Collector [Prometheus receiver](https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/main/receiver/prometheusreceiver) and [exporter](https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/main/exporter/prometheusexporter), and the [Grafana dashboard JSON model](https://grafana.com/docs/grafana/latest/visualizations/dashboards/build-dashboards/view-dashboard-json-model/).
