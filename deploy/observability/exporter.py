"""Read Volts' loopback admin counters once per scrape. No third-party packages."""

import argparse
import json
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, HTTPServer

# Name, source path, meaning. Never turn individual streams, nodes or keys into labels.
COUNTERS = (
    ("received", "received", "WebSocket frames received"),
    ("rejected", "rejected", "Rejected frames"),
    ("committed", "committed", "Logical commits"),
    ("enqueued", "enqueued", "Delivery frames queued"),
    ("transmitted", "transmitted", "WebSocket frames transmitted"),
    ("backlogged", "slow_clients.backlogged", "Changes parked in subscription backlogs"),
    ("dropped_newest", "slow_clients.dropped_newest", "Newest changes discarded"),
    ("dropped_oldest", "slow_clients.dropped_oldest", "Oldest changes discarded"),
    ("coalesced", "slow_clients.coalesced", "Held changes replaced"),
    ("disconnects", "slow_clients.disconnects", "Slow client disconnects"),
    ("snapshot_overruns", "snapshot_overruns", "Snapshot overruns"),
    ("checkpoints", "checkpoints", "Completed checkpoints"),
    ("checkpoint_failures", "checkpoint_failures", "Failed checkpoints"),
    ("wal_sync_failures", "wal.syncFailures", "Failed journal syncs"),
    ("wal_sync_retries", "wal.syncRetries", "Journal sync retries"),
    ("quorum_fences", "gauges.replicaQuorumFenced", "Replica quorum fences"),
)
GAUGES = (
    ("rss_bytes", "gauges.processRssBytes", "Broker resident memory"),
    ("active_subscribers", "gauges.activeSubscribers", "Active subscribers"),
    ("sow_rows", "gauges.sowRowCount", "State of the world rows"),
    ("wal_bytes", "gauges.walBytes", "Journal disk footprint"),
    ("wal_fenced_lanes", "wal.fencedLanes", "Journal lanes refusing writes"),
    ("replica_lag_entries", "gauges.replicationLagEntriesMax", "Maximum replication lag in entries"),
    ("replica_lag_bytes", "gauges.replicaLagBytes", "Maximum unacknowledged replica bytes"),
    ("replicas_stalled", "gauges.replicasStalled", "Stalled replica streams"),
    ("replication_epoch", "gauges.replicationEpoch", "Current replication epoch"),
)
AGE_GAUGES = (
    ("wal_oldest_unsynced_seconds", "gauges.walOldestUnsyncedMsMax", "Oldest pending sync age"),
    ("replica_last_ack_age_seconds", "gauges.replicaLastAckAgeMs", "Maximum replica ACK age"),
    ("disk_sample_age_seconds", "gauges.diskStatsSampleAgeMs", "Age of the disk usage sample"),
)
MAX_BODY = 8 << 20


def render(snapshot):
    generation = snapshot["generation"]
    if not isinstance(generation, str) or not generation or len(generation) > 256:
        raise ValueError("invalid generation")
    label = generation.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")
    if any(ord(c) < 32 for c in label):
        raise ValueError("control character in generation")
    lines = []
    for fields, kind, suffix in ((COUNTERS, "counter", "_total"), (GAUGES, "gauge", ""),
                                  (AGE_GAUGES, "gauge", "")):
        for metric, path, help_text in fields:
            value = snapshot
            for field in path.split("."):
                value = value[field]
            if value is None and metric == "wal_oldest_unsynced_seconds":
                continue
            if type(value) is not int or not 0 <= value < 2**64:
                raise ValueError("invalid counter or gauge")
            if fields is AGE_GAUGES:
                value = value / 1000
            name = "volts_" + metric + suffix
            lines.extend((f"# HELP {name} {help_text}.", f"# TYPE {name} {kind}",
                          f'{name}{{generation="{label}"}} {value}'))
    return ("\n".join(lines) + "\n").encode("utf-8")


def scrape(port):
    # No redirects, URLs from the request, proxy handling or authentication tokens.
    client = HTTPConnection("127.0.0.1", port, timeout=2)
    try:
        client.request("GET", "/metrics", headers={"Accept": "application/json"})
        response = client.getresponse()
        if response.status != 200:
            raise ValueError("admin probe failed")
        data = response.read(MAX_BODY + 1)
        if len(data) > MAX_BODY:
            raise ValueError("snapshot too large")
        return render(json.loads(data))
    finally:
        client.close()


class Handler(BaseHTTPRequestHandler):
    timeout = 5

    def do_GET(self):
        if self.path != "/metrics":
            self.send_error(404)
            return
        try:
            body = scrape(self.server.admin_port)
        except (HTTPException, OSError, KeyError, TypeError, ValueError, RecursionError):
            self.send_error(503, "Volts snapshot unavailable")
            return
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_request(self, code="-", size="-"):
        if code != 200:
            self.log_message("probe failed (%s)", code)


def server(port, admin_port):
    result = HTTPServer(("127.0.0.1", port), Handler)
    result.admin_port = admin_port
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--admin-port", type=int, default=9100)
    parser.add_argument("--port", type=int, default=9186)
    opts = parser.parse_args()
    if not (0 < opts.admin_port < 65536 and 0 < opts.port < 65536 and opts.admin_port != opts.port):
        parser.error("choose two distinct ports in 1..65535")
    with server(opts.port, opts.admin_port) as httpd:
        httpd.serve_forever()
