"""Run with python3 -m unittest in deploy/observability."""
from contextlib import ExitStack
import json
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
import re
from threading import Thread
import unittest

import exporter


def fixture():
    data = {"generation": "g1"}
    for _, path, _ in exporter.GAUGES + exporter.COUNTERS + exporter.AGE_GAUGES:
        obj = data
        keys = path.split(".")
        for k in keys[:-1]:
            obj = obj.setdefault(k, {})
        obj[keys[-1]] = 1456
    return data


class Metrics(unittest.TestCase):
    def test_labels_units_and_nulls(self):
        data = fixture()
        data["generation"] = 'g\\a"b\nc'
        data["gauges"]["walOldestUnsyncedMsMax"] = None
        data["gauges"]["replicas"] = [{"node": "private-name"}]
        text = exporter.render(data).decode()
        self.assertIn(r'volts_committed_total{generation="g\\a\"b\nc"} 1456', text)
        self.assertIn('volts_replica_last_ack_age_seconds{', text)
        self.assertIn('} 1.456\n', text)
        self.assertNotIn("unsynced", text)
        self.assertNotIn("private-name", text)
        self.assertIn("# TYPE volts_wal_fenced_lanes gauge\n", text)
        self.assertIn("# TYPE volts_quorum_fences_total counter\n", text)

    def test_never_emit_a_partial_or_invalid_snapshot(self):
        for value in [None, True, 1.3, -1, 2**64, "0", "NaN"]:
            with self.assertRaises(ValueError):
                exporter.render(dict(fixture(), committed=value))
        with self.assertRaises(KeyError):
            exporter.render({"generation": "g"})

    def test_dashboard_contract(self):
        text = exporter.render(fixture()).decode()
        types = re.findall(r"^# TYPE (\w+) (\w+)$", text, re.M)
        self.assertEqual(len(types), len(dict(types)))
        self.assertEqual(len(types), len(exporter.COUNTERS + exporter.GAUGES + exporter.AGE_GAUGES))
        for name in ("volts-flow", "volts-ha"):
            board = json.loads(Path(__file__).with_name(name + ".json").read_bytes())
            self.assertEqual(board["uid"], name)
            self.assertEqual(board["templating"]["list"][0]["query"], "volts-direct,volts-otel")
            for panel in board["panels"]:
                for target in panel["targets"]:
                    expr = target["expr"]
                    metric, = re.findall(r'(volts_\w+)\{job="\$route"\}', expr)
                    self.assertEqual(dict(types)[metric] == "counter", expr.startswith("rate("))

    def test_upstream_error_and_recovery(self):
        class Stub(BaseHTTPRequestHandler):
            def do_GET(self):
                if not self.server.healthy:
                    self.send_error(500)
                    return
                self.send_response(200)
                self.end_headers()
                self.wfile.write(json.dumps(fixture()).encode())

            def log_message(self, *args):
                pass

        with HTTPServer(("127.0.0.1", 0), Stub) as admin, exporter.server(0, admin.server_port) as api, ExitStack() as cleanup:
            for server in (admin, api):
                thread = Thread(target=server.serve_forever, args=(0.02,), daemon=True)
                thread.start()
                cleanup.callback(thread.join, 1)
                cleanup.callback(server.shutdown)
            for healthy, status in [(True, 200), (False, 503), (True, 200)]:
                admin.healthy = healthy
                conn = HTTPConnection("127.0.0.1", api.server_port, timeout=2)
                try:
                    conn.request("GET", "/metrics")
                    result = conn.getresponse()
                    self.assertEqual(result.status, status)
                    self.assertEqual(b"volts_committed_total" in result.read(), healthy)
                finally:
                    conn.close()
